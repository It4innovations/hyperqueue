mod common;
#[cfg(feature = "firecrest")]
pub mod firecrest;
pub mod pbs;
pub mod slurm;

use crate::common::manager::info::ManagerType;
use crate::common::utils::time::AbsoluteTime;
use crate::server::autoalloc::state::{AllocationId, AllocationWorkdir};
use crate::server::autoalloc::{Allocation, AutoAllocResult, QueueId};
use serde::{Deserialize, Serialize};
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::time::Duration;
use tako::Map;
use tako::resources::ResourceDescriptor;

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct QueueParameters {
    pub manager: ManagerType,
    pub max_workers_per_alloc: u32,
    pub backlog: u32,
    pub timelimit: Duration,
    pub name: Option<String>,
    pub max_worker_count: Option<u32>,
    pub min_utilization: f32,
    pub additional_args: Vec<String>,

    pub worker_start_cmd: Option<String>,
    pub worker_stop_cmd: Option<String>,
    pub worker_wrap_cmd: Option<String>,
    /// Replaces the default command (`srun`/`pbsdsh`) used to start workers on the allocated nodes
    pub worker_launch_cmd: Option<String>,

    /// Resources descriptor constructed from worker CLI options
    pub cli_resource_descriptor: Option<ResourceDescriptor>,

    // Black-box worker args that will be passed to `worker start`
    pub worker_args: Vec<String>,
    pub idle_timeout: Option<Duration>,

    /// Configuration of the FirecREST backend.
    /// Has to be filled when `manager` is [`ManagerType::Firecrest`].
    #[serde(default)]
    pub firecrest: Option<FirecrestQueueParams>,
}

/// Parameters for submitting allocations through a (remote) FirecREST API.
///
/// Note that the server submitting through FirecREST usually does NOT run on the target
/// cluster, therefore all paths in this struct are paths *on the target cluster*, and they
/// are intentionally stored as strings (they must not be interpreted in terms of the
/// filesystem of the machine where the server runs).
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct FirecrestQueueParams {
    /// Base URL of the FirecREST API, e.g. `https://api.cscs.ch/hpc/firecrest/v2`
    pub api_url: String,
    /// Name of the target system (cluster), e.g. `daint`
    pub system: String,
    /// How the server authenticates to the FirecREST API
    pub auth: FirecrestAuth,
    /// Path to the `hq` binary on the target cluster
    pub remote_hq_path: String,
    /// Directory on the target cluster that contains the worker access file (`access.json`).
    /// If it is `None`, the server uploads the access file itself through the FirecREST
    /// API into a directory derived from the user's home directory and the server UID.
    pub remote_server_dir: Option<String>,
    /// Existing directory on the target cluster where allocation stdout/stderr are written
    pub remote_workdir: String,
}

/// How the server obtains the bearer tokens for the FirecREST API.
///
/// No secret is ever stored here, because queue parameters are persisted into the journal.
#[derive(Serialize, Deserialize, Debug, Clone)]
pub enum FirecrestAuth {
    /// The OAuth2 client credentials grant
    ClientCredentials {
        /// OAuth2 token endpoint
        token_url: String,
        /// OAuth2 client ID
        client_id: String,
        /// Name of an environment variable (in the environment of the **server**) that
        /// holds the OAuth2 client secret
        client_secret_env: String,
    },
    /// A JWT access token that the user obtained by other means (e.g. a personal token
    /// from a web portal) and keeps up to date in a file
    AccessTokenFile {
        /// Absolute path to the file with the token, on the machine where the **server**
        /// runs. The file is read again whenever a token is needed, so that the user can
        /// replace an expiring token without touching the queue.
        path: PathBuf,
    },
}

impl FirecrestQueueParams {
    /// Checks the paths on the target cluster that the server cannot verify itself.
    ///
    /// It is called by the client when the queue is created, and again by the server, because
    /// queue parameters can also come from a journal.
    pub fn validate(&self) -> anyhow::Result<()> {
        validate_remote_workdir(&self.remote_workdir)?;
        if let Some(dir) = &self.remote_server_dir {
            validate_remote_server_dir(dir)?;
        }
        Ok(())
    }
}

/// The remote working directory is passed verbatim to FirecREST (as the job working directory)
/// and, unquoted, to `#SBATCH --output/--error`, where no shell expansion happens and `%`
/// starts a Slurm filename pattern.
fn validate_remote_workdir(path: &str) -> anyhow::Result<()> {
    if !path.starts_with('/') {
        anyhow::bail!(
            "`--remote-workdir` has to be an absolute path on the target cluster, got `{path}`"
        );
    }
    if path.contains('$') {
        anyhow::bail!(
            "`--remote-workdir` is not expanded by a shell on the target cluster, so it cannot \
contain environment variables; use an absolute path instead of `{path}`"
        );
    }
    if path.contains(|c: char| c.is_whitespace() || c == '%') {
        anyhow::bail!(
            "`--remote-workdir` is used in `#SBATCH` directives, so it cannot contain whitespace \
or `%`, got `{path}`"
        );
    }
    Ok(())
}

/// The remote server directory is put into double quotes in the worker start command, where
/// the shell expands environment variables, but not `~`.
fn validate_remote_server_dir(path: &str) -> anyhow::Result<()> {
    if path.starts_with('~') {
        anyhow::bail!(
            "`--remote-server-dir` cannot start with `~`, because it is not expanded inside the \
worker start command; use e.g. `$HOME` instead of `{path}`"
        );
    }
    if path.contains('"') {
        anyhow::bail!("`--remote-server-dir` cannot contain `\"`, got `{path}`");
    }
    Ok(())
}

// Wrapper that exposes some methods and doesn't allow pub access to the queue parameter
// fields.
#[derive(Debug, Clone)]
pub struct QueueInfo(QueueParameters);

impl QueueInfo {
    pub fn new(params: QueueParameters) -> Self {
        Self(params)
    }

    pub fn params(&self) -> &QueueParameters {
        &self.0
    }

    pub fn manager(&self) -> &ManagerType {
        &self.0.manager
    }

    pub fn backlog(&self) -> u32 {
        self.0.backlog
    }

    pub fn max_workers_per_alloc(&self) -> u32 {
        self.0.max_workers_per_alloc
    }

    pub fn timelimit(&self) -> Duration {
        self.0.timelimit
    }

    pub fn additional_args(&self) -> &[String] {
        &self.0.additional_args
    }

    pub fn max_worker_count(&self) -> Option<u32> {
        self.0.max_worker_count
    }

    pub fn worker_args(&self) -> &[String] {
        &self.0.worker_args
    }

    pub fn min_utilization(&self) -> f32 {
        self.0.min_utilization
    }

    pub fn cli_resource_descriptor(&self) -> Option<&ResourceDescriptor> {
        self.0.cli_resource_descriptor.as_ref()
    }
}

#[derive(Debug)]
pub struct AllocationSubmissionResult {
    /// Directory containing stdout/stderr of the allocation (if submission was successful)
    /// and with debug information.
    ///
    /// It is returned always because we need to delete regularly to avoid too many directories and
    /// files being created.
    working_dir: AllocationWorkdir,
    /// ID of the created allocation, if it was successfully submitted.
    id: AutoAllocResult<AllocationId>,
}

impl AllocationSubmissionResult {
    pub fn new(id: AutoAllocResult<AllocationId>, working_dir: AllocationWorkdir) -> Self {
        Self { id, working_dir }
    }

    pub fn into_id(self) -> AutoAllocResult<AllocationId> {
        self.id
    }

    pub fn working_dir(&self) -> &AllocationWorkdir {
        &self.working_dir
    }
}

pub enum SubmitMode {
    /// Submit an allocation in a normal way.
    Submit,
    /// Submit an allocation only to test queue parameters.
    DryRun,
}

#[derive(Clone, Debug)]
pub enum AllocationExternalStatus {
    Queued,
    Running,
    Finished {
        started_at: Option<AbsoluteTime>,
        finished_at: AbsoluteTime,
    },
    Failed {
        started_at: Option<AbsoluteTime>,
        finished_at: AbsoluteTime,
    },
}

pub type AllocationStatusMap = Map<AllocationId, AutoAllocResult<AllocationExternalStatus>>;

/// Error of a [`QueueHandler`] that cannot authenticate to its allocation manager until the
/// user provides new credentials, e.g. because an access token has expired.
///
/// Nothing is wrong with the queue or its allocations in that case, so such failures do not
/// count towards pausing the queue or towards considering its allocations finished.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct CredentialsUnavailable(pub String);

/// Returns true if the error was caused by [`CredentialsUnavailable`].
pub fn is_credentials_unavailable(error: &anyhow::Error) -> bool {
    error.downcast_ref::<CredentialsUnavailable>().is_some()
}

/// Handler that can communicate with some allocation queue (e.g. PBS/Slurm queue)
pub trait QueueHandler {
    /// Submit an allocation that will start the corresponding number of workers.
    ///
    /// If the method returns an error, no directory was created on disk.
    /// If it returns Ok, the directory was created and submission result can be read out of the
    /// `id` field of `AllocationSubmissionResult`.
    fn submit_allocation(
        &mut self,
        queue_id: QueueId,
        queue_info: &QueueInfo,
        worker_count: u64,
        mode: SubmitMode,
    ) -> Pin<Box<dyn Future<Output = AutoAllocResult<AllocationSubmissionResult>>>>;

    /// Get statuses of a set of existing allocations.
    /// This function takes multiple allocations at once to amortize the query cost.
    fn get_status_of_allocations(
        &self,
        allocations: &[&Allocation],
    ) -> Pin<Box<dyn Future<Output = AutoAllocResult<AllocationStatusMap>>>>;

    /// Remove allocation, if it still exists.
    fn remove_allocation(
        &self,
        allocation: &Allocation,
    ) -> Pin<Box<dyn Future<Output = AutoAllocResult<()>>>>;

    /// Prepare everything that the allocations of this queue need, before the first
    /// allocation is submitted (e.g. files on a remote cluster).
    /// Called when the queue is created or restored from the journal.
    ///
    /// It does not run in the autoalloc loop: a new queue is prepared before it is added to
    /// the loop, and a restored queue is prepared in the background, possibly concurrently with
    /// the first submission. The returned future therefore must not borrow the handler.
    fn prepare(&mut self) -> Pin<Box<dyn Future<Output = AutoAllocResult<()>>>> {
        Box::pin(async { Ok(()) })
    }
}

#[cfg(test)]
mod tests {
    use super::{validate_remote_server_dir, validate_remote_workdir};

    #[test]
    fn remote_workdir() {
        assert!(validate_remote_workdir("/users/me/hq-alloc").is_ok());
        for path in [
            "hq-alloc",
            "~/hq",
            "$HOME/hq",
            "/scratch/${USER}",
            "/a b",
            "/a\tb",
            "/x/%j",
        ] {
            assert!(validate_remote_workdir(path).is_err(), "{path}");
        }
    }

    #[test]
    fn remote_server_dir() {
        for path in ["/users/me/.hq-server", "$HOME/.hq-server", "relative/dir"] {
            assert!(validate_remote_server_dir(path).is_ok(), "{path}");
        }
        for path in ["~/.hq-server", "~", "/a\"b"] {
            assert!(validate_remote_server_dir(path).is_err(), "{path}");
        }
    }
}
