//! Allocation queue backend that submits Slurm allocations through a (remote) FirecREST API
//! (<https://eth-cscs.github.io/firecrest-v2/>).
//!
//! Unlike the PBS/Slurm backends, this backend does not assume that the server runs on the
//! target cluster: submission, status queries and cancellation are performed via HTTPS
//! requests, authenticated with an OAuth2 client-credentials token. The spawned workers then
//! connect back to the server over TCP, exactly like manually started workers.
//!
//! Because the server is not on the cluster, the queue carries cluster-side paths
//! (`hq` binary, worker access file directory, working directory) in
//! [`FirecrestQueueParams`]; see its documentation for details.
//!
//! Unless the user provides the worker access file directory explicitly, the server uploads
//! the worker access file itself through the FirecREST filesystem API, into
//! `<home>/.hq-server/firecrest/<server-uid>` on the cluster (see [`ensure_remote_server_dir`]).

use std::cell::RefCell;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::rc::Rc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tokio::sync::{Mutex, OnceCell};

use anyhow::Context;
use serde::Deserialize;

use crate::common::manager::info::ManagerType;
use crate::common::serverdir::{ServerDir, load_access_record};
use crate::common::utils::time::AbsoluteTime;
use crate::server::autoalloc::queue::common::{
    add_start_stop_worker_commands, build_worker_args, create_allocation_dir,
    format_allocation_name,
};
use crate::server::autoalloc::queue::slurm::{
    SlurmJobState, build_slurm_submit_script, parse_slurm_job_state,
};
use crate::server::autoalloc::queue::{
    AllocationExternalStatus, AllocationStatusMap, AllocationSubmissionResult,
    CredentialsUnavailable, QueueHandler, SubmitMode,
};
use crate::server::autoalloc::{
    Allocation, AutoAllocResult, FirecrestAuth, FirecrestQueueParams, QueueId, QueueInfo,
};
use tako::Map;

/// How long before its expiration do we consider a cached token unusable.
/// CSCS tokens are valid for ~5 minutes; a request started just before the expiration
/// could otherwise be rejected mid-flight.
const TOKEN_EXPIRATION_SLACK: Duration = Duration::from_secs(30);

/// How long before the expiration of a token from a file the user is warned to replace it.
/// Personal tokens are typically valid for a day.
const TOKEN_FILE_EXPIRATION_WARNING: Duration = Duration::from_secs(60 * 60);

/// The largest accepted `exp` claim of a token (the end of the year 9999). Larger values
/// cannot be converted to a time and printed without panicking.
const MAX_TOKEN_EXPIRATION_SECS: f64 = 253_402_300_799.0;

/// How long a token from a file that the API has rejected is not sent again, unless the user
/// replaces it. It is retried eventually, because the rejection may have been temporary.
const REJECTED_TOKEN_RETRY_DELAY: Duration = Duration::from_secs(5 * 60);

const HTTP_TIMEOUT: Duration = Duration::from_secs(30);

/// Directory (relative to the home directory on the cluster) where the server uploads
/// the worker access file. Each server uses its own subdirectory named after its UID.
/// It is deliberately not the root of `~/.hq-server`: a `hq-current` symlink left there by
/// a server running on the cluster would take precedence over the uploaded file.
const REMOTE_ACCESS_DIR: &str = ".hq-server/firecrest";
const ACCESS_FILE_NAME: &str = "access.json";

#[derive(Clone)]
struct CachedToken {
    token: String,
    /// `None` if the token endpoint did not report a lifetime; such a token is used
    /// until the API rejects it.
    expires_at: Option<Instant>,
}

/// Where the bearer tokens come from; built from [`FirecrestAuth`] when the handler is
/// created, so that it can hold the secret that the queue parameters must not contain.
enum TokenSource {
    ClientCredentials {
        token_url: String,
        client_id: String,
        client_secret: String,
        /// Where the secret came from, to point the user to it when it is rejected
        client_secret_env: String,
    },
    AccessTokenFile {
        path: PathBuf,
        last_read: RefCell<TokenFileState>,
    },
}

impl TokenSource {
    fn new(auth: &FirecrestAuth) -> anyhow::Result<Self> {
        match auth {
            FirecrestAuth::ClientCredentials {
                token_url,
                client_id,
                client_secret_env,
            } => {
                let client_secret = std::env::var(client_secret_env).map_err(|_| {
                    anyhow::anyhow!(
                        "The environment variable `{client_secret_env}` with the FirecREST \
client secret is not set in the environment of the server"
                    )
                })?;
                Ok(Self::ClientCredentials {
                    token_url: token_url.clone(),
                    client_id: client_id.clone(),
                    client_secret,
                    client_secret_env: client_secret_env.clone(),
                })
            }
            // The file is not read here: a missing or expired token must not prevent
            // the queue from being restored from the journal, the user can fix it later.
            FirecrestAuth::AccessTokenFile { path } => Ok(Self::AccessTokenFile {
                path: path.clone(),
                last_read: RefCell::new(TokenFileState::default()),
            }),
        }
    }
}

/// What is known about the token that was read from a token file last time. It is reset
/// when the token in the file changes.
#[derive(Default)]
struct TokenFileState {
    token: Option<String>,
    expiration_warned: bool,
    /// When the API has rejected the token the last time
    rejected_at: Option<Instant>,
}

/// Reads the access token from the file, logs when the user has replaced it, and warns
/// when it is about to expire. The user can fix all errors by writing a valid token into
/// the file, so they are reported as [`CredentialsUnavailable`].
fn read_new_token_file(
    path: &Path,
    last_read: &RefCell<TokenFileState>,
) -> AutoAllocResult<String> {
    let (token, expires_at) =
        read_token_file(path).map_err(|error| CredentialsUnavailable(format!("{error:#}")))?;
    let mut last_read = last_read.borrow_mut();
    if last_read.token.as_deref() != Some(token.as_str()) {
        match expires_at {
            Some(expires_at) => log::info!(
                "Using a new FirecREST access token from {path:?}, it expires at {}",
                format_local_time(expires_at)
            ),
            None => log::info!(
                "Using a new FirecREST access token from {path:?}, its expiration is unknown"
            ),
        }
        warn_if_readable_by_others(path);
        *last_read = TokenFileState {
            token: Some(token.clone()),
            expiration_warned: false,
            rejected_at: None,
        };
    }
    // Without this, the queue would keep submitting with a token that cannot work
    if let Some(rejected_at) = last_read.rejected_at
        && rejected_at.elapsed() < REJECTED_TOKEN_RETRY_DELAY
    {
        return Err(CredentialsUnavailable(format!(
            "FirecREST has rejected the access token from {path:?}; replace it with a new one"
        ))
        .into());
    }
    if !last_read.expiration_warned
        && let Some(expires_at) = expires_at
        && expires_at <= SystemTime::now() + TOKEN_FILE_EXPIRATION_WARNING
    {
        log::warn!(
            "The FirecREST access token in {path:?} expires at {}; replace it with a new one \
to keep submitting allocations",
            format_local_time(expires_at)
        );
        last_read.expiration_warned = true;
    }
    Ok(token)
}

fn format_local_time(time: SystemTime) -> String {
    chrono::DateTime::<chrono::Local>::from(time)
        .format("%Y-%m-%d %H:%M:%S")
        .to_string()
}

/// Reads an access token provided by the user in a file, together with its expiration
/// (if it is known).
fn read_token_file(path: &Path) -> AutoAllocResult<(String, Option<SystemTime>)> {
    let content = std::fs::read_to_string(path)
        .with_context(|| format!("Cannot read the FirecREST access token file {path:?}"))?;
    let token = content.trim();
    if token.is_empty() {
        anyhow::bail!("The FirecREST access token file {path:?} is empty");
    }

    let expires_at = jwt_expiration(token);
    if let Some(expires_at) = expires_at
        && expires_at <= SystemTime::now() + TOKEN_EXPIRATION_SLACK
    {
        anyhow::bail!(
            "The FirecREST access token in {path:?} expired at {}; replace it with a new one",
            format_local_time(expires_at)
        );
    }
    Ok((token.to_string(), expires_at))
}

/// The token grants the same access as the user's login, so warn (like SSH does for
/// private keys) when other users can read it.
fn warn_if_readable_by_others(path: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if let Ok(metadata) = std::fs::metadata(path)
            && metadata.permissions().mode() & 0o077 != 0
        {
            log::warn!(
                "The FirecREST access token file {path:?} is accessible by other users; \
restrict its permissions, e.g. with `chmod 600`"
            );
        }
    }
}

/// Returns the expiration time (the `exp` claim) of a JWT, or `None` if the token is not a
/// JWT or has no expiration. The signature is not verified, that is the job of the API.
fn jwt_expiration(token: &str) -> Option<SystemTime> {
    use base64::Engine;

    #[derive(Deserialize)]
    struct Claims {
        /// Seconds since the epoch; RFC 7519 allows a fractional value
        exp: Option<f64>,
    }

    let payload = token.split('.').nth(1)?;
    let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload.trim_end_matches('='))
        .ok()?;
    let exp = serde_json::from_slice::<Claims>(&payload).ok()?.exp?;
    (0.0..=MAX_TOKEN_EXPIRATION_SECS)
        .contains(&exp)
        .then(|| UNIX_EPOCH + Duration::from_secs_f64(exp))
}

/// Shared context for performing authenticated FirecREST requests.
/// It is cheaply cloneable so that it can be moved into the `'static` futures returned
/// by the [`QueueHandler`] methods.
///
/// The token cache is guarded by an async mutex that is held across the token fetch,
/// so that concurrent requests do not each fetch their own token; they wait for the
/// first fetch and then reuse the cached result.
#[derive(Clone)]
struct FirecrestContext {
    client: reqwest::Client,
    config: Rc<FirecrestQueueParams>,
    token_source: Rc<TokenSource>,
    token: Rc<Mutex<Option<CachedToken>>>,
}

#[derive(Deserialize)]
struct TokenResponse {
    access_token: String,
    /// Only recommended by the OAuth2 specification (RFC 6749, section 5.1).
    expires_in: Option<u64>,
}

#[derive(Deserialize)]
struct SubmitResponse {
    #[serde(rename = "jobId")]
    job_id: Option<serde_json::Value>,
}

#[derive(Deserialize)]
struct JobStatus {
    /// FirecREST reports `null` when Slurm does not report any state of the job. It must
    /// not fail the parsing of the whole job list, which covers all allocations of a queue.
    #[serde(default)]
    state: Option<String>,
}

#[derive(Deserialize)]
struct JobTime {
    start: Option<i64>,
    end: Option<i64>,
}

#[derive(Deserialize)]
struct JobModel {
    #[serde(rename = "jobId", default)]
    job_id: Option<serde_json::Value>,
    status: JobStatus,
    time: Option<JobTime>,
}

impl JobModel {
    fn job_id_string(&self) -> Option<String> {
        self.job_id.as_ref().map(json_value_to_string)
    }
}

/// The job id is documented as a string, but be lenient if it arrives as a number.
fn json_value_to_string(value: &serde_json::Value) -> String {
    match value {
        serde_json::Value::String(id) => id.clone(),
        other => other.to_string(),
    }
}

#[derive(Deserialize)]
struct GetJobResponse {
    jobs: Option<Vec<JobModel>>,
}

#[derive(Deserialize)]
struct SystemsResponse {
    systems: Vec<SystemModel>,
}

#[derive(Deserialize)]
struct SystemModel {
    name: String,
    #[serde(rename = "fileSystems", default)]
    file_systems: Option<Vec<FileSystemModel>>,
}

#[derive(Deserialize)]
struct FileSystemModel {
    path: String,
    #[serde(rename = "dataType")]
    data_type: String,
}

#[derive(Deserialize)]
struct UserInfoResponse {
    user: UserModel,
}

#[derive(Deserialize)]
struct UserModel {
    id: serde_json::Value,
    name: String,
}

#[derive(Deserialize)]
struct StatResponse {
    output: StatModel,
}

#[derive(Deserialize)]
struct StatModel {
    uid: serde_json::Value,
}

#[derive(Deserialize)]
struct ChecksumResponse {
    output: ChecksumModel,
}

#[derive(Deserialize)]
struct ChecksumModel {
    checksum: String,
}

impl FirecrestContext {
    /// Returns a valid bearer token. A token from a file is read again every time;
    /// otherwise a fresh one is fetched if the cached one is missing or about to expire.
    /// A token without a known lifetime is kept until a request is rejected with 401
    /// (see [`Self::request_with_auth_retry`]).
    async fn bearer_token(&self) -> AutoAllocResult<String> {
        let (token_url, client_id, client_secret, client_secret_env) =
            match self.token_source.as_ref() {
                // Read on every use, so that a replaced token is picked up right away
                TokenSource::AccessTokenFile { path, last_read } => {
                    return read_new_token_file(path, last_read);
                }
                TokenSource::ClientCredentials {
                    token_url,
                    client_id,
                    client_secret,
                    client_secret_env,
                } => (token_url, client_id, client_secret, client_secret_env),
            };

        let mut cached = self.token.lock().await;
        if let Some(token) = cached.as_ref()
            && token
                .expires_at
                .is_none_or(|expires_at| expires_at > Instant::now() + TOKEN_EXPIRATION_SLACK)
        {
            return Ok(token.token.clone());
        }

        let fresh = self
            .client_credentials_token(token_url, client_id, client_secret, client_secret_env)
            .await?;
        *cached = Some(fresh.clone());
        Ok(fresh.token)
    }

    /// Fetches a token through the OAuth2 client-credentials grant.
    async fn client_credentials_token(
        &self,
        token_url: &str,
        client_id: &str,
        client_secret: &str,
        client_secret_env: &str,
    ) -> AutoAllocResult<CachedToken> {
        log::debug!("Fetching FirecREST auth token from {token_url}");
        // RFC 6749 §2.3.1: every authorization server must support HTTP Basic client
        // authentication (body credentials are optional, and Keycloak clients can be set
        // to reject them). The id and secret are form-urlencoded before being encoded.
        let response = self
            .client
            .post(token_url)
            .basic_auth(
                form_urlencode(client_id),
                Some(form_urlencode(client_secret)),
            )
            .form(&[("grant_type", "client_credentials")])
            .send()
            .await
            .with_context(|| format!("Cannot reach the OAuth2 token endpoint `{token_url}`"))?;
        let status = response.status();
        if !status.is_success() {
            let body = response.text().await.unwrap_or_default();
            // Keycloak answers invalid client credentials with 401, other servers with 400
            // and the `invalid_client` error (RFC 6749 §5.2). Other 400 errors (e.g.
            // `unsupported_grant_type`) are not caused by the credentials.
            let rejected = status == reqwest::StatusCode::UNAUTHORIZED
                || (status == reqwest::StatusCode::BAD_REQUEST
                    && (body.contains("invalid_client") || body.contains("unauthorized_client")));
            let message = if rejected {
                format!(
                    "The OAuth2 token endpoint `{}` rejected the FirecREST client credentials; \
check `--client-id` and the client secret in the environment variable `{}` of the server",
                    token_url, client_secret_env
                )
            } else {
                format!("OAuth2 token request to `{token_url}` failed")
            };
            return Err(response_error(status, &body).context(message));
        }
        let token: TokenResponse = response
            .json()
            .await
            .context("Cannot parse OAuth2 token response")?;

        Ok(CachedToken {
            token: token.access_token,
            expires_at: token
                .expires_in
                .map(|secs| Instant::now() + Duration::from_secs(secs)),
        })
    }

    /// Drops the cached token, but only if it is still the one that was just rejected;
    /// a concurrent request may have already fetched a fresh one.
    async fn invalidate_token(&self, rejected: &str) {
        let mut cached = self.token.lock().await;
        if cached.as_ref().is_some_and(|token| token.token == rejected) {
            *cached = None;
        }
    }

    /// Sends an authenticated request. If the API rejects the token (HTTP 401) even
    /// though it has not expired yet (e.g. it was revoked, or the API and the token
    /// endpoint disagree about clocks), the request is retried once with a fresh token.
    async fn request_with_auth_retry(
        &self,
        build: impl Fn(String) -> reqwest::RequestBuilder,
    ) -> AutoAllocResult<reqwest::Response> {
        let token = self.bearer_token().await?;
        let response = build(token.clone())
            .send()
            .await
            .context("Cannot reach the FirecREST API")?;
        if response.status() != reqwest::StatusCode::UNAUTHORIZED {
            return Ok(response);
        }

        self.invalidate_token(&token).await;
        let fresh = self.bearer_token().await?;
        // A token provided by the user stays the same until the user replaces it
        if let TokenSource::AccessTokenFile { path, last_read } = self.token_source.as_ref()
            && fresh == token
        {
            last_read.borrow_mut().rejected_at = Some(Instant::now());
            let body = response.text().await.unwrap_or_default();
            return Err(CredentialsUnavailable(format!(
                "FirecREST rejected the access token from {path:?} (HTTP status 401: {}); \
replace it with a new one",
                body.trim()
            ))
            .into());
        }
        log::debug!("FirecREST rejected the auth token, retrying with a fresh one");
        build(fresh)
            .send()
            .await
            .context("Cannot reach the FirecREST API")
    }

    fn status_url(&self, endpoint: &str) -> String {
        format!(
            "{}/status/{endpoint}",
            self.config.api_url.trim_end_matches('/')
        )
    }

    fn filesystem_url(&self, operation: &str) -> String {
        format!(
            "{}/filesystem/{}/ops/{operation}",
            self.config.api_url.trim_end_matches('/'),
            self.config.system
        )
    }

    /// Sends a GET request and parses its JSON response.
    async fn get_json<T: serde::de::DeserializeOwned>(
        &self,
        url: &str,
        query: &[(&str, &str)],
        description: &str,
    ) -> AutoAllocResult<T> {
        let response = self
            .request_with_auth_retry(|token| self.client.get(url).query(query).bearer_auth(token))
            .await?;
        let response = check_response(response)
            .await
            .with_context(|| format!("FirecREST {description} failed"))?;
        response
            .json()
            .await
            .with_context(|| format!("Cannot parse FirecREST {description} response"))
    }

    /// Finds the home directory of the user on the target system.
    ///
    /// FirecREST only accepts absolute paths and does not report the home directory, so it is
    /// derived from the filesystem marked as `users` and the user name, and then verified by
    /// checking that the directory is owned by the user.
    ///
    /// Only the errors caused by the derivation itself suggest `--remote-server-dir`; a failed
    /// API request (e.g. a rejected token) would fail the job submission in the same way.
    async fn home_directory(&self) -> AutoAllocResult<String> {
        let systems: SystemsResponse = self
            .get_json(&self.status_url("systems"), &[], "system list query")
            .await?;
        let users_fs = systems
            .systems
            .into_iter()
            .find(|system| system.name == self.config.system)
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "FirecREST does not know the system `{}`; {REMOTE_SERVER_DIR_HINT}",
                    self.config.system
                )
            })?
            .file_systems
            .unwrap_or_default()
            .into_iter()
            .find(|fs| fs.data_type == "users")
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "FirecREST does not report a `users` filesystem for the system `{}`; \
{REMOTE_SERVER_DIR_HINT}",
                    self.config.system
                )
            })?;

        let user_info: UserInfoResponse = self
            .get_json(
                &self.status_url(&format!("{}/userinfo", self.config.system)),
                &[],
                "user info query",
            )
            .await?;
        let home = format!(
            "{}/{}",
            users_fs.path.trim_end_matches('/'),
            user_info.user.name
        );

        let url = self.filesystem_url("stat");
        let response = self
            .request_with_auth_retry(|token| {
                self.client
                    .get(&url)
                    .query(&[("path", &home)])
                    .bearer_auth(token)
            })
            .await?;
        if response.status() == reqwest::StatusCode::NOT_FOUND {
            anyhow::bail!(
                "The expected home directory `{home}` does not exist; {REMOTE_SERVER_DIR_HINT}"
            );
        }
        let response = check_response(response)
            .await
            .context("FirecREST stat of the home directory failed")?;
        let stat: StatResponse = response
            .json()
            .await
            .context("Cannot parse FirecREST stat response")?;
        let uid = json_value_to_string(&user_info.user.id);
        if json_value_to_string(&stat.output.uid) != uid {
            anyhow::bail!(
                "The directory `{home}` is not owned by the user `{}` (uid {uid}), so it is \
probably not their home directory; {REMOTE_SERVER_DIR_HINT}",
                user_info.user.name
            );
        }
        Ok(home)
    }

    async fn post_or_put_json(
        &self,
        method: reqwest::Method,
        operation: &str,
        body: serde_json::Value,
    ) -> AutoAllocResult<()> {
        let url = self.filesystem_url(operation);
        let response = self
            .request_with_auth_retry(|token| {
                self.client
                    .request(method.clone(), &url)
                    .bearer_auth(token)
                    .json(&body)
            })
            .await?;
        check_response(response)
            .await
            .with_context(|| format!("FirecREST `{operation}` operation failed"))?;
        Ok(())
    }

    /// Returns the SHA256 checksum of a remote file, or `None` if it does not exist.
    async fn remote_checksum(&self, path: &str) -> AutoAllocResult<Option<String>> {
        let url = self.filesystem_url("checksum");
        let response = self
            .request_with_auth_retry(|token| {
                self.client
                    .get(&url)
                    .query(&[("path", path)])
                    .bearer_auth(token)
            })
            .await?;
        if response.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        let response = check_response(response)
            .await
            .context("FirecREST checksum query failed")?;
        let checksum: ChecksumResponse = response
            .json()
            .await
            .context("Cannot parse FirecREST checksum response")?;
        Ok(Some(checksum.output.checksum.to_lowercase()))
    }

    /// Makes sure that `directory/file_name` on the cluster contains exactly `content`.
    /// The directory is created if needed and made accessible only to the user, because
    /// FirecREST creates files with the default permissions of the user.
    /// The file is only rewritten if its content differs, because the upload is not atomic
    /// and a worker could be reading the file at the same time.
    async fn upload_private_file(
        &self,
        directory: &str,
        file_name: &str,
        content: Vec<u8>,
    ) -> AutoAllocResult<()> {
        self.post_or_put_json(
            reqwest::Method::POST,
            "mkdir",
            serde_json::json!({"path": directory, "parent": true}),
        )
        .await?;
        self.post_or_put_json(
            reqwest::Method::PUT,
            "chmod",
            serde_json::json!({"path": directory, "mode": "700"}),
        )
        .await?;

        let path = format!("{directory}/{file_name}");
        let checksum = orion::hazardous::hash::sha2::sha256::Sha256::digest(&content)
            .map_err(|_| anyhow::anyhow!("Cannot compute the checksum of `{file_name}`"))?;
        if self.remote_checksum(&path).await?.as_deref() == Some(&hex::encode(checksum)) {
            log::debug!("File `{path}` on the cluster is up to date");
            return Ok(());
        }

        let url = self.filesystem_url("upload");
        let response = self
            .request_with_auth_retry(|token| {
                let part = reqwest::multipart::Part::bytes(content.clone())
                    .file_name(file_name.to_string());
                self.client
                    .post(&url)
                    .query(&[("path", directory)])
                    .bearer_auth(token)
                    .multipart(reqwest::multipart::Form::new().part("file", part))
            })
            .await?;
        check_response(response)
            .await
            .with_context(|| format!("FirecREST upload of `{path}` failed"))?;
        log::info!("Uploaded `{path}` to the system `{}`", self.config.system);
        Ok(())
    }

    fn jobs_url(&self) -> String {
        format!(
            "{}/compute/{}/jobs",
            self.config.api_url.trim_end_matches('/'),
            self.config.system
        )
    }

    /// Submits the given submit script and returns the created Slurm job id.
    async fn submit_job(&self, name: &str, script: &str) -> AutoAllocResult<String> {
        let url = self.jobs_url();
        let body = serde_json::json!({
            "job": {
                "name": name,
                "workingDirectory": self.config.remote_workdir,
                "script": script,
            }
        });
        let response = self
            .request_with_auth_retry(|token| self.client.post(&url).bearer_auth(token).json(&body))
            .await?;
        let response = check_response(response)
            .await
            .context("FirecREST job submission failed")?;
        let response: SubmitResponse = response
            .json()
            .await
            .context("Cannot parse FirecREST submit response")?;

        let job_id = response
            .job_id
            .ok_or_else(|| anyhow::anyhow!("FirecREST submit response is missing the job id"))?;
        Ok(json_value_to_string(&job_id))
    }

    /// Fetches all jobs currently visible to the user in one request and returns them
    /// keyed by job id. Used to refresh the status of all allocations at once, which
    /// keeps the number of API requests (and thus rate-limit pressure) independent of
    /// the number of active allocations.
    async fn list_jobs(&self) -> AutoAllocResult<Map<String, JobModel>> {
        let url = self.jobs_url();
        let response = self
            .request_with_auth_retry(|token| self.client.get(&url).bearer_auth(token))
            .await?;
        let response = check_response(response)
            .await
            .context("FirecREST job list query failed")?;
        let response: GetJobResponse = response
            .json()
            .await
            .context("Cannot parse FirecREST job list response")?;

        Ok(response
            .jobs
            .unwrap_or_default()
            .into_iter()
            .filter_map(|job| job.job_id_string().map(|id| (id, job)))
            .collect())
    }

    async fn job_status(&self, allocation_id: &str) -> AutoAllocResult<AllocationExternalStatus> {
        let url = format!("{}/{allocation_id}", self.jobs_url());
        let response = self
            .request_with_auth_retry(|token| self.client.get(&url).bearer_auth(token))
            .await?;
        let response = check_response(response)
            .await
            .with_context(|| format!("FirecREST status query for job {allocation_id} failed"))?;
        let response: GetJobResponse = response
            .json()
            .await
            .context("Cannot parse FirecREST job status response")?;

        let job = response
            .jobs
            .unwrap_or_default()
            .into_iter()
            .next()
            .ok_or_else(|| anyhow::anyhow!("FirecREST returned no record for the job"))?;
        parse_job_status(&job)
    }

    async fn cancel_job(&self, allocation_id: &str) -> AutoAllocResult<()> {
        let url = format!("{}/{allocation_id}", self.jobs_url());
        let response = self
            .request_with_auth_retry(|token| self.client.delete(&url).bearer_auth(token))
            .await?;
        // A job that has already finished or was removed from the scheduler's memory
        // cannot be canceled, which is fine for our purposes.
        let status = response.status();
        if status == reqwest::StatusCode::NOT_FOUND {
            return Ok(());
        }
        if !status.is_success() {
            let body = response.text().await.unwrap_or_default();
            if SLURM_JOB_ALREADY_ENDED_MESSAGES
                .iter()
                .any(|message| body.contains(message))
            {
                log::debug!(
                    "FirecREST job {allocation_id} has already ended: {}",
                    body.trim()
                );
                return Ok(());
            }
            return Err(response_error(status, &body).context(format!(
                "FirecREST cancellation of job {allocation_id} failed"
            )));
        }
        Ok(())
    }
}

async fn check_response(response: reqwest::Response) -> AutoAllocResult<reqwest::Response> {
    let status = response.status();
    if status.is_success() {
        Ok(response)
    } else {
        let body = response.text().await.unwrap_or_default();
        Err(response_error(status, &body))
    }
}

/// Errors of `scancel` for a job that has already ended or is ending. FirecREST reports them
/// as a failed cancellation (even though `scancel` exits successfully for the first one), but
/// there is nothing left to cancel. This happens e.g. when the server stops: its workers exit,
/// so their jobs are completing by the time they are canceled.
const SLURM_JOB_ALREADY_ENDED_MESSAGES: &[&str] = &[
    "Job/step already completing or completed",
    "Invalid job id specified",
];

/// Maximum number of characters of an error response body that are put into an error
/// message (a gateway can answer with a whole HTML page).
const MAX_ERROR_BODY_CHARS: usize = 1000;

/// WSO2 API Manager (used e.g. by the CSCS API gateway) error code for a request whose
/// OAuth2 client application is not subscribed to the API.
const API_SUBSCRIPTION_ERROR_CODE: &str = "900908";

/// Creates an error describing an unsuccessful HTTP response.
fn response_error(status: reqwest::StatusCode, body: &str) -> anyhow::Error {
    let body = body.trim();
    let error = match body.char_indices().nth(MAX_ERROR_BODY_CHARS) {
        Some((end, _)) => anyhow::anyhow!("HTTP status {status}: {}... (truncated)", &body[..end]),
        None => anyhow::anyhow!("HTTP status {status}: {body}"),
    };
    if status == reqwest::StatusCode::FORBIDDEN && body.contains(API_SUBSCRIPTION_ERROR_CODE) {
        error.context(
            "The API gateway rejected the request because the OAuth2 client application is not \
subscribed to the FirecREST API; subscribe it to the API",
        )
    } else {
        error
    }
}

fn parse_job_status(job: &JobModel) -> AutoAllocResult<AllocationExternalStatus> {
    // Slurm reports 0 for a time that is not known, e.g. the start of a job that was
    // cancelled while still pending. Such times are treated as missing.
    let epoch_to_time = |secs: i64| -> Option<AbsoluteTime> {
        (secs > 0).then(|| AbsoluteTime::from(UNIX_EPOCH + Duration::from_secs(secs as u64)))
    };
    let started_at = job
        .time
        .as_ref()
        .and_then(|time| time.start)
        .and_then(epoch_to_time);
    let finished_at = job
        .time
        .as_ref()
        .and_then(|time| time.end)
        .and_then(epoch_to_time)
        .unwrap_or_else(|| AbsoluteTime::from(SystemTime::now()));

    // FirecREST reports the states of the underlying Slurm jobs.
    let Some(state) = job.status.state.as_deref() else {
        anyhow::bail!("FirecREST did not report a Slurm job status");
    };
    let status = match parse_slurm_job_state(state) {
        Some(SlurmJobState::Queued) => AllocationExternalStatus::Queued,
        Some(SlurmJobState::Running) => AllocationExternalStatus::Running,
        Some(SlurmJobState::Finished) => AllocationExternalStatus::Finished {
            started_at,
            finished_at,
        },
        Some(SlurmJobState::Failed) => AllocationExternalStatus::Failed {
            started_at,
            finished_at,
        },
        None => anyhow::bail!("Unknown Slurm job status {state}"),
    };
    Ok(status)
}

/// Encodes a value with the `application/x-www-form-urlencoded` algorithm, as required for
/// the client id and secret of HTTP Basic client authentication (RFC 6749 §2.3.1).
fn form_urlencode(value: &str) -> String {
    form_urlencoded::byte_serialize(value.as_bytes()).collect()
}

/// Advice for the errors that prevent the server from choosing where to upload the worker
/// access file on the cluster.
const REMOTE_SERVER_DIR_HINT: &str = "use `--remote-server-dir` and copy the access file manually";

/// Returns the directory on the cluster that contains the worker access file.
///
/// If the user has not provided it, the worker part of the access file of this server is
/// uploaded to `<home>/.hq-server/firecrest/<server-uid>` first. Using the server UID
/// keeps several servers of the same user apart, while all queues of one server share
/// the same file.
async fn ensure_remote_server_dir(
    ctx: &FirecrestContext,
    server_directory: &Path,
) -> AutoAllocResult<String> {
    if let Some(directory) = &ctx.config.remote_server_dir {
        return Ok(directory.clone());
    }

    let server_dir = ServerDir::open(server_directory)?;
    let record = load_access_record(&server_dir.access_filename()).with_context(|| {
        format!(
            "Cannot load the access file {:?}",
            server_dir.access_filename()
        )
    })?;
    let server_uid = record.server_uid().to_string();
    if server_uid.is_empty()
        || !server_uid
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
    {
        anyhow::bail!(
            "The server UID `{server_uid}` cannot be used to name the directory with the \
access file on the cluster; {REMOTE_SERVER_DIR_HINT}"
        );
    }
    let (_, worker_record) = record.split();
    let content = serde_json::to_vec_pretty(&worker_record)?;

    let home = ctx.home_directory().await?;
    let directory = format!("{home}/{REMOTE_ACCESS_DIR}/{server_uid}");
    ctx.upload_private_file(&directory, ACCESS_FILE_NAME, content)
        .await
        .context("Cannot upload the worker access file to the cluster")?;
    Ok(directory)
}

pub struct FirecrestHandler {
    ctx: FirecrestContext,
    server_directory: PathBuf,
    name: Option<String>,
    allocation_counter: u64,
    /// Directory with the worker access file on the cluster.
    /// Resolved (and the access file uploaded) once, by the first successful attempt.
    remote_server_dir: Rc<OnceCell<String>>,
}

impl FirecrestHandler {
    pub fn new(
        server_directory: PathBuf,
        name: Option<String>,
        config: FirecrestQueueParams,
    ) -> anyhow::Result<Self> {
        config.validate()?;
        let token_source = TokenSource::new(&config.auth)?;
        let client = reqwest::Client::builder()
            .timeout(HTTP_TIMEOUT)
            .build()
            .context("Cannot create HTTP client")?;

        Ok(Self {
            ctx: FirecrestContext {
                client,
                config: Rc::new(config),
                token_source: Rc::new(token_source),
                token: Rc::new(Mutex::new(None)),
            },
            server_directory,
            name,
            allocation_counter: 0,
            remote_server_dir: Rc::new(OnceCell::new()),
        })
    }

    fn create_allocation_id(&mut self) -> u64 {
        self.allocation_counter += 1;
        self.allocation_counter
    }
}

impl QueueHandler for FirecrestHandler {
    fn submit_allocation(
        &mut self,
        queue_id: QueueId,
        queue_info: &QueueInfo,
        worker_count: u64,
        mode: SubmitMode,
    ) -> Pin<Box<dyn Future<Output = AutoAllocResult<AllocationSubmissionResult>>>> {
        let params = queue_info.params().clone();
        let ctx = self.ctx.clone();
        let name = self.name.clone();
        let server_directory = self.server_directory.clone();
        let allocation_num = self.create_allocation_id();
        let remote_server_dir = self.remote_server_dir.clone();

        Box::pin(async move {
            // Do not create an allocation directory if the credentials are not available
            ctx.bearer_token().await?;

            let remote_server_dir = match (mode, &ctx.config.remote_server_dir) {
                // A dry run does not have access to the server directory, so it does not
                // upload anything. It only checks that the upload location can be found;
                // the test allocation is canceled right away anyway.
                (SubmitMode::DryRun, None) => {
                    let home = ctx.home_directory().await?;
                    format!("{home}/{REMOTE_ACCESS_DIR}/dry-run")
                }
                _ => remote_server_dir
                    .get_or_try_init(|| ensure_remote_server_dir(&ctx, &server_directory))
                    .await?
                    .clone(),
            };

            // Local directory holding a debug copy of the submitted script
            let working_dir = create_allocation_dir(
                server_directory.clone(),
                queue_id,
                name.as_ref(),
                allocation_num,
            )?;

            let allocation_name = format_allocation_name(name, queue_id, allocation_num);

            let worker_args = build_worker_args(
                Path::new(&ctx.config.remote_hq_path),
                // The allocation is an ordinary Slurm job on the target cluster
                ManagerType::Slurm,
                Path::new(&remote_server_dir),
                queue_id,
                &params,
            );
            let worker_args = add_start_stop_worker_commands(
                worker_args,
                params.worker_start_cmd.as_deref(),
                params.worker_stop_cmd.as_deref(),
            );

            // stdout/stderr live directly in the remote working directory, which is
            // required to exist; Slurm does not create missing directories for them.
            // These are paths on the target cluster: compose them as strings.
            // The allocation name is not unique: the allocation counter starts from zero after
            // a server restart, and several servers can share the remote working directory.
            // Slurm replaces `%j` with the job id, which keeps the files of different
            // allocations apart.
            let remote_workdir = ctx.config.remote_workdir.trim_end_matches('/');
            let stdout = format!("{remote_workdir}/{allocation_name}.%j.stdout");
            let stderr = format!("{remote_workdir}/{allocation_name}.%j.stderr");

            let script = build_slurm_submit_script(
                worker_count,
                params.timelimit,
                &allocation_name,
                &stdout,
                &stderr,
                &params.additional_args.join(" "),
                params.worker_launch_cmd.as_deref(),
                &worker_args,
            );

            // Keep a debug copy of the script, consistent with the PBS/Slurm backends
            std::fs::write(working_dir.submit_script(), &script)
                .context("Cannot write a debug copy of the submit script")?;

            let id = ctx.submit_job(&allocation_name, &script).await;
            if let Ok(id) = &id {
                std::fs::write(working_dir.jobid_file(), id)?;
            }

            Ok(AllocationSubmissionResult::new(id, working_dir))
        })
    }

    fn get_status_of_allocations(
        &self,
        allocations: &[&Allocation],
    ) -> Pin<Box<dyn Future<Output = AutoAllocResult<AllocationStatusMap>>>> {
        let allocation_ids: Vec<String> =
            allocations.iter().map(|alloc| alloc.id.clone()).collect();
        let ctx = self.ctx.clone();

        Box::pin(async move {
            let mut result = Map::with_capacity(allocation_ids.len());
            if allocation_ids.is_empty() {
                return Ok(result);
            }

            // A single list request covers all allocations; only allocations that have
            // already dropped out of the list (the API merges squeue and recent sacct
            // history) are queried individually.
            let jobs = ctx.list_jobs().await?;
            for allocation_id in allocation_ids {
                let status = match jobs.get(&allocation_id) {
                    Some(job) => parse_job_status(job),
                    None => ctx.job_status(&allocation_id).await,
                };
                result.insert(allocation_id, status);
            }
            Ok(result)
        })
    }

    fn remove_allocation(
        &self,
        allocation: &Allocation,
    ) -> Pin<Box<dyn Future<Output = AutoAllocResult<()>>>> {
        let allocation_id = allocation.id.clone();
        let ctx = self.ctx.clone();

        Box::pin(async move { ctx.cancel_job(&allocation_id).await })
    }

    fn prepare(&mut self) -> Pin<Box<dyn Future<Output = AutoAllocResult<()>>>> {
        let ctx = self.ctx.clone();
        let server_directory = self.server_directory.clone();
        let remote_server_dir = self.remote_server_dir.clone();

        Box::pin(async move {
            // Unlike the client secret, the token file is not read when the handler is
            // created, so check it here to report a missing or expired token right away.
            if let TokenSource::AccessTokenFile { path, last_read } = ctx.token_source.as_ref() {
                read_new_token_file(path, last_read)?;
            }
            remote_server_dir
                .get_or_try_init(|| ensure_remote_server_dir(&ctx, &server_directory))
                .await?;
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn response_error_truncates_long_body() {
        let body = "é".repeat(MAX_ERROR_BODY_CHARS + 10);
        let message = response_error(reqwest::StatusCode::BAD_GATEWAY, &body).to_string();
        assert!(message.ends_with("... (truncated)"));
        assert_eq!(message.matches('é').count(), MAX_ERROR_BODY_CHARS);

        let message = response_error(reqwest::StatusCode::BAD_GATEWAY, " short \n").to_string();
        assert_eq!(message, "HTTP status 502 Bad Gateway: short");
    }

    #[test]
    fn response_error_explains_missing_api_subscription() {
        let body = r#"{"code":"900908","message":"Resource forbidden ","description":"User is NOT authorized to access the Resource. API Subscription validation failed."}"#;
        let error = response_error(reqwest::StatusCode::FORBIDDEN, body);
        assert!(
            error
                .to_string()
                .contains("not subscribed to the FirecREST API")
        );
        assert!(format!("{error:#}").contains("HTTP status 403 Forbidden"));

        let error = response_error(reqwest::StatusCode::FORBIDDEN, r#"{"message":"denied"}"#);
        assert!(!error.to_string().contains("subscribed"));
    }

    #[test]
    fn form_urlencode_client_credentials() {
        assert_eq!(form_urlencode("hq-client_1.x~"), "hq-client_1.x%7E");
        assert_eq!(form_urlencode("a:b/c+d e%"), "a%3Ab%2Fc%2Bd+e%25");
    }

    fn jwt(claims: &str) -> String {
        use base64::Engine;
        let encode =
            |value: &str| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(value.as_bytes());
        format!(
            "{}.{}.signature",
            encode(r#"{"alg":"RS256"}"#),
            encode(claims)
        )
    }

    #[test]
    fn jwt_expiration_is_read_from_claims() {
        assert_eq!(
            jwt_expiration(&jwt(r#"{"sub":"user","exp":1700000000}"#)),
            Some(UNIX_EPOCH + Duration::from_secs(1700000000))
        );
        assert_eq!(
            jwt_expiration(&jwt(r#"{"exp":1700000000.5}"#)),
            Some(UNIX_EPOCH + Duration::from_secs_f64(1700000000.5))
        );
    }

    #[test]
    fn jwt_expiration_is_unknown_for_other_tokens() {
        assert_eq!(jwt_expiration(&jwt(r#"{"sub":"user"}"#)), None);
        assert_eq!(jwt_expiration(&jwt(r#"{"exp":"tomorrow"}"#)), None);
        assert_eq!(jwt_expiration(&jwt(r#"{"exp":-1}"#)), None);
        assert_eq!(jwt_expiration(&jwt(r#"{"exp":1e13}"#)), None);
        assert_eq!(jwt_expiration(&jwt(r#"{"exp":1e30}"#)), None);
        assert_eq!(jwt_expiration(&jwt("not json")), None);
        assert_eq!(jwt_expiration("opaque-token"), None);
        assert_eq!(jwt_expiration("a.!!!.c"), None);
    }

    fn token_file(content: &str) -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("token");
        std::fs::write(&path, content).unwrap();
        (dir, path)
    }

    #[test]
    fn token_file_is_trimmed() {
        let token = jwt(&format!(
            r#"{{"exp":{}}}"#,
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_secs()
                + 3600
        ));
        let (_dir, path) = token_file(&format!("  {token}\n"));
        let (read, expires_at) = read_token_file(&path).unwrap();
        assert_eq!(read, token);
        assert!(expires_at.is_some());
    }

    #[test]
    fn rejected_token_is_not_used_until_replaced_or_delayed() {
        let (_dir, path) = token_file("first");
        let state = RefCell::new(TokenFileState::default());
        assert_eq!(read_new_token_file(&path, &state).unwrap(), "first");

        state.borrow_mut().rejected_at = Some(Instant::now());
        assert!(read_new_token_file(&path, &state).is_err());

        std::fs::write(&path, "second").unwrap();
        assert_eq!(read_new_token_file(&path, &state).unwrap(), "second");

        state.borrow_mut().rejected_at = Instant::now().checked_sub(REJECTED_TOKEN_RETRY_DELAY);
        assert_eq!(read_new_token_file(&path, &state).unwrap(), "second");
    }

    #[test]
    fn token_file_errors() {
        let (_dir, path) = token_file(" \n");
        assert!(
            read_token_file(&path)
                .unwrap_err()
                .to_string()
                .contains("is empty")
        );

        let (_dir, path) = token_file(&jwt(r#"{"exp":1700000000}"#));
        assert!(
            read_token_file(&path)
                .unwrap_err()
                .to_string()
                .contains("expired at")
        );

        let (dir, _) = token_file("");
        assert!(
            read_token_file(&dir.path().join("missing"))
                .unwrap_err()
                .to_string()
                .contains("Cannot read")
        );
    }

    fn job(state: &str, start: Option<i64>, end: Option<i64>) -> JobModel {
        JobModel {
            job_id: None,
            status: JobStatus {
                state: Some(state.to_string()),
            },
            time: Some(JobTime { start, end }),
        }
    }

    #[test]
    fn job_id_accepts_string_and_number() {
        let parse = |json: &str| -> Option<String> {
            serde_json::from_str::<JobModel>(json)
                .unwrap()
                .job_id_string()
        };
        assert_eq!(
            parse(r#"{"jobId": "123", "status": {"state": "PENDING"}}"#),
            Some("123".to_string())
        );
        assert_eq!(
            parse(r#"{"jobId": 123, "status": {"state": "PENDING"}}"#),
            Some("123".to_string())
        );
        assert_eq!(parse(r#"{"status": {"state": "PENDING"}}"#), None);
    }

    #[test]
    fn map_queued_and_running_states() {
        for state in ["PENDING", "CONFIGURING", "REQUEUED"] {
            assert!(matches!(
                parse_job_status(&job(state, None, None)).unwrap(),
                AllocationExternalStatus::Queued
            ));
        }
        for state in ["RUNNING", "COMPLETING", "SUSPENDED"] {
            assert!(matches!(
                parse_job_status(&job(state, Some(1), None)).unwrap(),
                AllocationExternalStatus::Running
            ));
        }
    }

    #[test]
    fn map_finished_states() {
        for state in ["COMPLETED", "TIMEOUT", "PREEMPTED"] {
            assert!(matches!(
                parse_job_status(&job(state, Some(1), Some(2))).unwrap(),
                AllocationExternalStatus::Finished { .. }
            ));
        }
    }

    #[test]
    fn map_failed_states() {
        for state in [
            "FAILED",
            "CANCELLED",
            "CANCELLED by 12345",
            "NODE_FAIL",
            "OUT_OF_MEMORY",
            "BOOT_FAIL",
            "DEADLINE",
        ] {
            assert!(matches!(
                parse_job_status(&job(state, Some(1), Some(2))).unwrap(),
                AllocationExternalStatus::Failed { .. }
            ));
        }
    }

    #[test]
    fn unknown_state_is_an_error() {
        assert!(parse_job_status(&job("FROBNICATING", None, None)).is_err());
    }

    #[test]
    fn finished_without_end_time_falls_back_to_now() {
        let before = SystemTime::now();
        let status = parse_job_status(&job("COMPLETED", None, None)).unwrap();
        let after = SystemTime::now();
        match status {
            AllocationExternalStatus::Finished { finished_at, .. } => {
                assert!(before <= finished_at.inner() && finished_at.inner() <= after);
            }
            _ => panic!("expected a finished allocation"),
        }
    }

    #[test]
    fn missing_state_fails_only_its_job() {
        let response: GetJobResponse = serde_json::from_str(
            r#"{"jobs": [
                {"jobId": "1", "status": {"state": null}},
                {"jobId": "2", "status": {}},
                {"jobId": "3", "status": {"state": "RUNNING"}}
            ]}"#,
        )
        .unwrap();
        let jobs = response.jobs.unwrap();
        assert!(parse_job_status(&jobs[0]).is_err());
        assert!(parse_job_status(&jobs[1]).is_err());
        assert!(matches!(
            parse_job_status(&jobs[2]).unwrap(),
            AllocationExternalStatus::Running
        ));
    }

    #[test]
    fn zero_times_are_treated_as_unknown() {
        let before = SystemTime::now();
        let status = parse_job_status(&job("CANCELLED", Some(0), Some(0))).unwrap();
        let after = SystemTime::now();
        match status {
            AllocationExternalStatus::Failed {
                started_at,
                finished_at,
            } => {
                assert!(started_at.is_none());
                assert!(before <= finished_at.inner() && finished_at.inner() <= after);
            }
            _ => panic!("expected a failed allocation"),
        }
    }
}
