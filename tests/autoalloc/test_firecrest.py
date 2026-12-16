import base64
import json
import os
import threading
import time
from typing import List, Optional

import pytest

from ..conftest import HqEnv
from ..utils.wait import wait_until
from .mock.firecrest import MockFirecrest
from .utils import (
    extract_script_args,
    prepare_tasks,
    remove_queue,
    wait_for_alloc,
)

CLIENT_SECRET = "mock-client-secret-12345"
REMOTE_HQ_PATH = "/remote/bin/hq"
REMOTE_SERVER_DIR = "/remote/server-dir"
REMOTE_WORKDIR = "/remote/workdir"
DEFAULT_TIME_LIMIT = "3m"


def start_server(hq_env: HqEnv, secret: Optional[str] = CLIENT_SECRET, **kwargs):
    """
    Starts the HQ server with fast autoalloc refresh and (by default) the FirecREST
    client secret in its environment.
    """
    env = {
        "HQ_AUTOALLOC_REFRESH_INTERVAL_MS": "100",
        "HQ_AUTOALLOC_MAX_SCHEDULE_DELAY_MS": "100",
        "HQ_AUTOALLOC_SCHEDULE_TICK_INTERVAL_MS": "100",
    }
    if secret is not None:
        env["HQ_FIRECREST_CLIENT_SECRET"] = secret
    return hq_env.start_server(env=env, **kwargs)


def firecrest_queue_args(
    mock: MockFirecrest,
    time_limit: str = DEFAULT_TIME_LIMIT,
    additional_args: Optional[str] = None,
    remote_server_dir: Optional[str] = REMOTE_SERVER_DIR,
    access_token_file: Optional[str] = None,
) -> List[str]:
    if access_token_file is None:
        auth_args = ["--token-url", mock.token_url, "--client-id", "test-client"]
    else:
        auth_args = ["--access-token-file", access_token_file]
    args = [
        "--api-url",
        mock.api_url,
        "--system",
        "daint",
        *auth_args,
        "--remote-hq-path",
        REMOTE_HQ_PATH,
        "--remote-workdir",
        REMOTE_WORKDIR,
        "--time-limit",
        time_limit,
    ]
    if remote_server_dir is not None:
        args += ["--remote-server-dir", remote_server_dir]
    if additional_args is not None:
        args.append("--")
        args.extend(additional_args.split(" "))
    return args


def add_queue(
    hq_env: HqEnv,
    mock: MockFirecrest,
    dry_run=False,
    time_limit: str = DEFAULT_TIME_LIMIT,
    additional_args: Optional[str] = None,
    expect_fail: Optional[str] = None,
    remote_server_dir: Optional[str] = REMOTE_SERVER_DIR,
    access_token_file: Optional[str] = None,
    cwd: Optional[str] = None,
) -> str:
    args = ["alloc", "add", "firecrest"]
    if not dry_run:
        args.append("--no-dry-run")
    args += firecrest_queue_args(
        mock,
        time_limit=time_limit,
        additional_args=additional_args,
        remote_server_dir=remote_server_dir,
        access_token_file=access_token_file,
    )
    return hq_env.command(args, expect_fail=expect_fail, cwd=cwd)


def test_firecrest_submit_script(hq_env: HqEnv):
    with MockFirecrest() as mock:
        start_server(hq_env)
        prepare_tasks(hq_env)

        add_queue(hq_env, mock, time_limit="3m", additional_args="--account=foo --partition=bar")
        wait_until(lambda: len(mock.submitted) > 0)

        submission = mock.submitted[0]
        assert submission["name"] == "hq-1-1"
        assert submission["working_directory"] == REMOTE_WORKDIR

        script = submission["script"]
        assert extract_script_args(script, "#SBATCH") == [
            "--nodes=1",
            "--job-name=hq-1-1",
            f"--output={REMOTE_WORKDIR}/hq-1-1.%j.stdout",
            f"--error={REMOTE_WORKDIR}/hq-1-1.%j.stderr",
            "--time=00:03:00",
            "--account=foo --partition=bar",
        ]
        worker_command = script.splitlines()[-1]
        assert f"{REMOTE_HQ_PATH} worker start" in worker_command
        assert '--manager "slurm"' in worker_command
        assert f'--server-dir "{REMOTE_SERVER_DIR}"' in worker_command
        # The worker reports its queue, because job ids of different clusters can collide
        assert "--autoalloc-queue 1" in worker_command

        # With an explicit server directory, the access file is not uploaded
        assert mock.counter("POST /filesystem/ops/upload") == 0


def test_firecrest_dry_run_success(hq_env: HqEnv):
    with MockFirecrest() as mock:
        start_server(hq_env)
        hq_env.command(["alloc", "dry-run", "firecrest"] + firecrest_queue_args(mock))

        # The trial allocation should be submitted and immediately canceled
        assert mock.deleted_jobs == ["1"]
        assert mock.jobs["1"]["state"] == "CANCELLED"


def test_firecrest_dry_run_token_error(hq_env: HqEnv):
    with MockFirecrest() as mock:
        start_server(hq_env)
        mock.fail_next_token_request(401)
        hq_env.command(
            ["alloc", "dry-run", "firecrest"] + firecrest_queue_args(mock),
            expect_fail="rejected the FirecREST client credentials; check `--client-id` and the client secret in the environment variable `HQ_FIRECREST_CLIENT_SECRET` of the server",
        )


def test_firecrest_token_basic_auth(hq_env: HqEnv):
    secret = "s3cr:et/+ %&="
    with MockFirecrest() as mock:
        start_server(hq_env, secret=secret)
        hq_env.command(["alloc", "dry-run", "firecrest"] + firecrest_queue_args(mock))

        # The client credentials survive form-urlencoding into the Basic auth header
        assert mock.token_credentials == [("test-client", secret)]


@pytest.mark.parametrize("remote_server_dir", [REMOTE_SERVER_DIR, None])
def test_firecrest_token_error_message(hq_env: HqEnv, remote_server_dir: Optional[str]):
    with MockFirecrest() as mock:
        start_server(hq_env)
        mock.fail_next_token_request(401)
        # The error names the rejected credentials, whichever request needed the token first
        with pytest.raises(Exception) as error:
            hq_env.command(
                ["alloc", "dry-run", "firecrest"] + firecrest_queue_args(mock, remote_server_dir=remote_server_dir)
            )
        output = str(error.value)
        assert "rejected the FirecREST client credentials" in output
        assert "HTTP status 401" in output
        assert "home directory" not in output
        assert "--remote-server-dir" not in output


@pytest.mark.parametrize("error", ["invalid_client", "unauthorized_client"])
def test_firecrest_token_bad_request_invalid_client(hq_env: HqEnv, error: str):
    with MockFirecrest() as mock:
        start_server(hq_env)
        # RFC 6749 §5.2: servers other than Keycloak can reject client credentials with 400
        mock.fail_next_token_request(400, payload={"error": error})
        hq_env.command(
            ["alloc", "dry-run", "firecrest"] + firecrest_queue_args(mock),
            expect_fail="rejected the FirecREST client credentials",
        )


def test_firecrest_token_bad_request_other_error(hq_env: HqEnv):
    with MockFirecrest() as mock:
        start_server(hq_env)
        mock.fail_next_token_request(400, payload={"error": "unsupported_grant_type"})
        with pytest.raises(Exception) as error:
            hq_env.command(["alloc", "dry-run", "firecrest"] + firecrest_queue_args(mock))
        output = str(error.value)
        assert f"OAuth2 token request to `{mock.token_url}` failed" in output
        assert "unsupported_grant_type" in output
        assert "rejected the FirecREST client credentials" not in output


def test_firecrest_token_server_error(hq_env: HqEnv):
    with MockFirecrest() as mock:
        start_server(hq_env)
        mock.fail_next_token_request(500)
        hq_env.command(
            ["alloc", "dry-run", "firecrest"] + firecrest_queue_args(mock),
            expect_fail=f"OAuth2 token request to `{mock.token_url}` failed",
        )


def test_firecrest_dry_run_submit_error(hq_env: HqEnv):
    with MockFirecrest() as mock:
        start_server(hq_env)
        mock.fail_next_api_request(500)
        hq_env.command(
            ["alloc", "dry-run", "firecrest"] + firecrest_queue_args(mock),
            expect_fail="FirecREST job submission failed",
        )


def test_firecrest_add_queue_missing_secret(hq_env: HqEnv):
    with MockFirecrest() as mock:
        start_server(hq_env, secret=None)
        add_queue(
            hq_env,
            mock,
            expect_fail="The environment variable `HQ_FIRECREST_CLIENT_SECRET` with the FirecREST client secret is not set",
        )


def test_firecrest_allocation_lifecycle(hq_env: HqEnv):
    with MockFirecrest() as mock:
        start_server(hq_env)
        prepare_tasks(hq_env)

        add_queue(hq_env, mock)
        wait_for_alloc(hq_env, "QUEUED", "1")

        mock.set_job_state("1", "RUNNING")
        wait_for_alloc(hq_env, "RUNNING", "1")

        mock.set_job_state("1", "COMPLETED")
        wait_for_alloc(hq_env, "FINISHED", "1")


def test_firecrest_allocation_failure(hq_env: HqEnv):
    with MockFirecrest() as mock:
        start_server(hq_env)
        prepare_tasks(hq_env)

        add_queue(hq_env, mock)
        wait_for_alloc(hq_env, "QUEUED", "1")

        mock.set_job_state("1", "NODE_FAIL")
        wait_for_alloc(hq_env, "FAILED", "1")


def test_firecrest_cancel_on_queue_remove(hq_env: HqEnv):
    with MockFirecrest() as mock:
        start_server(hq_env)
        prepare_tasks(hq_env)

        add_queue(hq_env, mock)
        wait_for_alloc(hq_env, "QUEUED", "1")

        remove_queue(hq_env, 1, force=True)
        wait_until(lambda: mock.jobs["1"]["state"] == "CANCELLED")


@pytest.mark.parametrize(
    "slurm_error",
    [
        "scancel: error: Kill job error on job id 1: Job/step already completing or completed",
        "scancel: error: Kill job error on job id 1: Invalid job id specified",
    ],
)
def test_firecrest_cancel_of_ended_job_is_not_an_error(hq_env: HqEnv, slurm_error: str):
    with MockFirecrest() as mock:
        start_server(hq_env)
        prepare_tasks(hq_env)

        add_queue(hq_env, mock)
        wait_for_alloc(hq_env, "QUEUED", "1")

        # This is how FirecREST at CSCS reports `scancel` of a job that is already completing
        mock.fail_next_cancel_request(
            500,
            payload={
                "errorType": "error",
                "message": f"Unexpected Slurm command response. exit_status:0 std_err:{slurm_error}\n",
            },
        )
        remove_queue(hq_env, 1, force=True)

        server_log = hq_env.work_path / "server.out"
        wait_until(lambda: "Allocation 1 was removed" in server_log.read_text())
        assert "Failed to remove allocation" not in server_log.read_text()
        # The cancellation got the injected error
        assert mock.fail_cancel == []
        assert mock.deleted_jobs == []


def test_firecrest_cancel_failure_is_reported(hq_env: HqEnv):
    with MockFirecrest() as mock:
        start_server(hq_env)
        prepare_tasks(hq_env)

        add_queue(hq_env, mock)
        wait_for_alloc(hq_env, "QUEUED", "1")

        mock.fail_next_cancel_request(500, payload={"message": "scancel: error: Access/permission denied"})
        remove_queue(hq_env, 1, force=True)

        server_log = hq_env.work_path / "server.out"
        wait_until(lambda: "Failed to remove allocation 1" in server_log.read_text())
        assert "Access/permission denied" in server_log.read_text()


def test_firecrest_status_queries_are_batched(hq_env: HqEnv):
    with MockFirecrest() as mock:
        start_server(hq_env)
        prepare_tasks(hq_env)

        add_queue(hq_env, mock)
        wait_for_alloc(hq_env, "QUEUED", "1")

        # Let several refresh cycles pass; the status of allocations should be
        # queried through the job-list endpoint, not per job id
        wait_until(lambda: mock.counter("GET /compute/jobs") >= 3)
        assert mock.counter("GET /compute/jobs/{id}") == 0


def test_firecrest_retry_with_fresh_token_on_401(hq_env: HqEnv):
    with MockFirecrest() as mock:
        start_server(hq_env)
        prepare_tasks(hq_env)

        add_queue(hq_env, mock)
        wait_for_alloc(hq_env, "QUEUED", "1")

        tokens_before = mock.token_counter
        mock.fail_next_api_request(401)

        # The 401 should be recovered from transparently: a fresh token is fetched
        # and the allocation status keeps being refreshed without errors
        wait_until(lambda: mock.token_counter == tokens_before + 1)
        mock.set_job_state("1", "RUNNING")
        wait_for_alloc(hq_env, "RUNNING", "1")


def test_firecrest_token_without_expiration(hq_env: HqEnv):
    with MockFirecrest() as mock:
        mock.token_expires_in = None
        start_server(hq_env)
        prepare_tasks(hq_env)

        add_queue(hq_env, mock)
        wait_for_alloc(hq_env, "QUEUED", "1")

        # A token without a reported lifetime is reused across status refreshes
        tokens_before = mock.token_counter
        refreshes_before = mock.counter("GET /compute/jobs")
        wait_until(lambda: mock.counter("GET /compute/jobs") >= refreshes_before + 2)
        assert mock.token_counter == tokens_before

        # ...until the API rejects it
        mock.fail_next_api_request(401)
        wait_until(lambda: mock.token_counter == tokens_before + 1)
        mock.set_job_state("1", "RUNNING")
        wait_for_alloc(hq_env, "RUNNING", "1")


def test_firecrest_journal_restore(hq_env: HqEnv, tmp_path):
    journal_path = os.path.join(tmp_path, "journal")
    with MockFirecrest() as mock:
        start_server(hq_env, args=["--journal", journal_path])
        add_queue(hq_env, mock)
        hq_env.stop_server()

        start_server(hq_env, args=["--journal", journal_path])
        table = hq_env.command(["alloc", "list"], as_table=True)
        table.check_columns_value(["ID", "Manager"], 0, ["1", "FirecREST"])


def test_firecrest_journal_restore_missing_secret(hq_env: HqEnv, tmp_path):
    journal_path = os.path.join(tmp_path, "journal")
    with MockFirecrest() as mock:
        start_server(hq_env, args=["--journal", journal_path])
        add_queue(hq_env, mock)
        hq_env.stop_server()

        # Without the secret the queue cannot be restored; the server should
        # nevertheless start and work
        start_server(hq_env, secret=None, args=["--journal", journal_path])
        table = hq_env.command(["alloc", "list"], as_table=True)
        assert len(table) == 0

        hq_env.stop_server()

        # The skipped queue was removed from the journal, so it does not come back once the
        # secret is available again
        start_server(hq_env, args=["--journal", journal_path])
        table = hq_env.command(["alloc", "list"], as_table=True)
        assert len(table) == 0

        # The user re-creates the queue, as the server log suggests; after a restart, there
        # is still only the re-created queue
        add_queue(hq_env, mock)
        hq_env.stop_server()
        start_server(hq_env, args=["--journal", journal_path])
        table = hq_env.command(["alloc", "list"], as_table=True)
        assert len(table) == 1
        table.check_columns_value(["ID", "Manager"], 0, ["2", "FirecREST"])


def test_firecrest_secret_not_persisted(hq_env: HqEnv, tmp_path):
    journal_path = os.path.join(tmp_path, "journal")
    with MockFirecrest() as mock:
        start_server(hq_env, args=["--journal", journal_path])
        add_queue(hq_env, mock)
        hq_env.stop_server()

        with open(journal_path, "rb") as f:
            journal = f.read()
        # The journal stores the name of the environment variable holding the secret,
        # never the secret itself
        assert CLIENT_SECRET.encode() not in journal
        assert b"HQ_FIRECREST_CLIENT_SECRET" in journal


def read_access_file(hq_env: HqEnv) -> dict:
    with open(os.path.join(hq_env.server_dir, "hq-current", "access.json")) as f:
        return json.load(f)


def remote_access_dir(mock: MockFirecrest, access: dict) -> str:
    return f"{mock.home}/.hq-server/firecrest/{access['server_uid']}"


def test_firecrest_upload_access_file(hq_env: HqEnv):
    with MockFirecrest() as mock:
        start_server(hq_env)
        prepare_tasks(hq_env)

        add_queue(hq_env, mock, remote_server_dir=None)
        access = read_access_file(hq_env)
        directory = remote_access_dir(mock, access)

        # Only the worker part of the access file is uploaded
        uploaded = json.loads(mock.files[f"{directory}/access.json"])
        assert uploaded == {"version": access["version"], "worker": access["worker"]}
        assert mock.directories[directory] == "700"

        wait_until(lambda: len(mock.submitted) > 0)
        worker_command = mock.submitted[0]["script"].splitlines()[-1]
        assert f'--server-dir "{directory}"' in worker_command


def test_firecrest_upload_skipped_when_up_to_date(hq_env: HqEnv):
    with MockFirecrest() as mock:
        start_server(hq_env)
        add_queue(hq_env, mock, remote_server_dir=None)
        add_queue(hq_env, mock, remote_server_dir=None)

        # Both queues share the file, it is uploaded only once
        assert mock.counter("GET /filesystem/ops/checksum") == 2
        assert mock.counter("POST /filesystem/ops/upload") == 1


def test_firecrest_upload_overwrites_stale_file(hq_env: HqEnv):
    with MockFirecrest() as mock:
        start_server(hq_env)
        access = read_access_file(hq_env)
        directory = remote_access_dir(mock, access)
        mock.add_directory(directory)
        mock.files[f"{directory}/access.json"] = b"stale"

        add_queue(hq_env, mock, remote_server_dir=None)
        assert json.loads(mock.files[f"{directory}/access.json"])["worker"] == access["worker"]
        assert mock.directories[directory] == "700"


def test_firecrest_upload_after_journal_restore(hq_env: HqEnv, tmp_path):
    journal_path = os.path.join(tmp_path, "journal")
    with MockFirecrest() as mock:
        start_server(hq_env, args=["--journal", journal_path])
        add_queue(hq_env, mock, remote_server_dir=None)
        access = read_access_file(hq_env)
        hq_env.stop_server()

        # The restored server keeps its UID but has new keys, so the file is rewritten
        start_server(hq_env, args=["--journal", journal_path])
        restored_access = read_access_file(hq_env)
        assert restored_access["server_uid"] == access["server_uid"]
        path = f"{remote_access_dir(mock, access)}/access.json"
        wait_until(lambda: json.loads(mock.files[path])["worker"] == restored_access["worker"])
        assert mock.counter("POST /filesystem/ops/upload") == 2


def test_firecrest_upload_failure_fails_add_queue(hq_env: HqEnv):
    with MockFirecrest() as mock:
        start_server(hq_env)
        mock.fail_upload = True
        add_queue(
            hq_env,
            mock,
            remote_server_dir=None,
            expect_fail="Cannot upload the worker access file to the cluster",
        )
        table = hq_env.command(["alloc", "list"], as_table=True)
        assert len(table) == 0


def test_firecrest_home_not_owned_by_user(hq_env: HqEnv):
    with MockFirecrest() as mock:
        start_server(hq_env)
        mock.add_directory(mock.home, owner_uid="4242")
        add_queue(
            hq_env,
            mock,
            remote_server_dir=None,
            expect_fail="probably not their home directory; use `--remote-server-dir`",
        )
        assert mock.counter("POST /filesystem/ops/mkdir") == 0


def test_firecrest_no_users_filesystem(hq_env: HqEnv):
    with MockFirecrest() as mock:
        start_server(hq_env)
        mock.file_systems = [{"path": "/scratch", "dataType": "scratch", "defaultWorkDir": True}]
        add_queue(
            hq_env,
            mock,
            remote_server_dir=None,
            expect_fail="does not report a `users` filesystem for the system `daint`; use `--remote-server-dir`",
        )


def test_firecrest_home_directory_missing(hq_env: HqEnv):
    with MockFirecrest() as mock:
        start_server(hq_env)
        with mock.lock:
            del mock.directories[mock.home]
        add_queue(
            hq_env,
            mock,
            remote_server_dir=None,
            expect_fail=f"The expected home directory `{mock.home}` does not exist; use `--remote-server-dir`",
        )


@pytest.mark.parametrize("code", [401, 403])
def test_firecrest_home_directory_api_error_has_no_hint(hq_env: HqEnv, code: int):
    with MockFirecrest() as mock:
        start_server(hq_env)
        # Rejected requests would also fail the job submission, so `--remote-server-dir`
        # would not help. A 401 fails twice, so that the retry with a fresh token fails too.
        mock.fail_next_api_request(code, count=2 if code == 401 else 1)
        with pytest.raises(Exception) as error:
            add_queue(hq_env, mock, remote_server_dir=None)
        output = str(error.value)
        assert "FirecREST system list query failed" in output
        assert f"HTTP status {code}" in output
        assert "--remote-server-dir" not in output


def test_firecrest_api_subscription_error(hq_env: HqEnv):
    with MockFirecrest() as mock:
        start_server(hq_env)
        # The CSCS API gateway answers like this when the OAuth2 client application is not
        # subscribed to the FirecREST API
        mock.fail_next_api_request(
            403,
            payload={
                "code": "900908",
                "message": "Resource forbidden ",
                "description": "User is NOT authorized to access the Resource. API Subscription validation failed.",
            },
        )
        with pytest.raises(Exception) as error:
            add_queue(hq_env, mock, remote_server_dir=None)
        output = str(error.value)
        assert "not subscribed to the FirecREST API" in output
        assert "HTTP status 403" in output
        assert "--remote-server-dir" not in output


@pytest.mark.parametrize(
    "workdir", ["$HOME/hq", "${SCRATCH}/hq", "relative/hq", "~/hq", "/scratch/my runs", "/scratch/50%j"]
)
def test_firecrest_remote_workdir_must_be_literal_absolute_path(hq_env: HqEnv, workdir: str):
    with MockFirecrest() as mock:
        start_server(hq_env)
        args = firecrest_queue_args(mock)
        args[args.index("--remote-workdir") + 1] = workdir
        with pytest.raises(Exception) as error:
            hq_env.command(["alloc", "add", "firecrest", "--no-dry-run"] + args)
        assert "`--remote-workdir`" in str(error.value)
        assert mock.counter("POST /token") == 0


@pytest.mark.parametrize("server_dir", ["~/.hq-server", '/users/a"b'])
def test_firecrest_remote_server_dir_validation(hq_env: HqEnv, server_dir: str):
    with MockFirecrest() as mock:
        start_server(hq_env)
        with pytest.raises(Exception) as error:
            add_queue(hq_env, mock, remote_server_dir=server_dir)
        assert "`--remote-server-dir`" in str(error.value)
        assert mock.counter("POST /token") == 0


def test_firecrest_slow_prepare_does_not_block_autoalloc(hq_env: HqEnv):
    with MockFirecrest() as mock:
        start_server(hq_env)
        mock.systems_gate = threading.Event()
        try:
            # The queue preparation (the home directory lookup and the access file upload)
            # gets stuck on the first API request
            args = ["alloc", "add", "firecrest", "--no-dry-run"] + firecrest_queue_args(mock, remote_server_dir=None)
            add = hq_env.command(args, wait=False)
            wait_until(lambda: mock.counter("GET /status/systems") == 1)

            # Meanwhile, the autoalloc service keeps answering other requests
            list_queues = hq_env.command(["alloc", "list"], wait=False)
            assert list_queues.wait(timeout=5) == 0
        finally:
            mock.systems_gate.set()

        assert add.wait(timeout=10) == 0
        table = hq_env.command(["alloc", "list"], as_table=True)
        assert len(table) == 1


def test_firecrest_dry_run_without_server_dir(hq_env: HqEnv):
    with MockFirecrest() as mock:
        start_server(hq_env)
        hq_env.command(["alloc", "dry-run", "firecrest"] + firecrest_queue_args(mock, remote_server_dir=None))

        # The dry run finds the home directory, but does not upload anything
        assert mock.counter("GET /filesystem/ops/stat") == 1
        assert mock.counter("POST /filesystem/ops/upload") == 0
        assert mock.deleted_jobs == ["1"]


def make_jwt(name: str, expires_in: Optional[float] = 3600) -> str:
    """
    Creates an (unsigned) JWT. HyperQueue only reads its expiration, the API verifies it.
    """

    def encode(value: dict) -> str:
        return base64.urlsafe_b64encode(json.dumps(value).encode()).decode().rstrip("=")

    claims = {"sub": name}
    if expires_in is not None:
        claims["exp"] = int(time.time() + expires_in)
    return f"{encode({'alg': 'RS256'})}.{encode(claims)}.signature"


def write_token(path, token: str):
    with open(path, "w") as file:
        file.write(f"{token}\n")
    os.chmod(path, 0o600)


def test_firecrest_access_token_file(hq_env: HqEnv, tmp_path):
    token_file = tmp_path / "token"
    token = make_jwt("user")
    write_token(token_file, token)
    with MockFirecrest() as mock:
        mock.user_tokens.add(token)
        start_server(hq_env, secret=None)
        prepare_tasks(hq_env)

        add_queue(hq_env, mock, access_token_file=str(token_file))
        wait_until(lambda: len(mock.submitted) > 0)

        # The token endpoint is not used at all
        assert mock.token_counter == 0
        assert set(mock.bearer_tokens) == {token}


def test_firecrest_access_token_file_is_reread(hq_env: HqEnv, tmp_path):
    token_file = tmp_path / "token"
    old_token = make_jwt("old")
    write_token(token_file, old_token)
    with MockFirecrest() as mock:
        mock.user_tokens.add(old_token)
        start_server(hq_env)
        prepare_tasks(hq_env)
        add_queue(hq_env, mock, access_token_file=str(token_file))
        wait_until(lambda: len(mock.submitted) > 0)

        new_token = make_jwt("new")
        mock.user_tokens = {new_token}
        write_token(token_file, new_token)
        wait_until(lambda: mock.bearer_tokens[-1] == new_token)


def test_firecrest_access_token_file_relative_path(hq_env: HqEnv, tmp_path):
    token = make_jwt("user")
    write_token(tmp_path / "token", token)
    with MockFirecrest() as mock:
        mock.user_tokens.add(token)
        start_server(hq_env)
        prepare_tasks(hq_env)

        # The path is resolved by the client, the server runs in another directory
        add_queue(hq_env, mock, access_token_file="token", cwd=str(tmp_path))
        wait_until(lambda: len(mock.submitted) > 0)


def test_firecrest_access_token_file_without_expiration(hq_env: HqEnv, tmp_path):
    token_file = tmp_path / "token"
    write_token(token_file, "opaque-token")
    with MockFirecrest() as mock:
        mock.user_tokens.add("opaque-token")
        start_server(hq_env)
        prepare_tasks(hq_env)
        add_queue(hq_env, mock, access_token_file=str(token_file))
        wait_until(lambda: len(mock.submitted) > 0)


def test_firecrest_access_token_file_missing(hq_env: HqEnv, tmp_path):
    with MockFirecrest() as mock:
        start_server(hq_env)
        add_queue(
            hq_env,
            mock,
            access_token_file=str(tmp_path / "missing"),
            expect_fail="Cannot read the FirecREST access token file",
        )
        table = hq_env.command(["alloc", "list"], as_table=True)
        assert len(table) == 0


def test_firecrest_access_token_file_expired(hq_env: HqEnv, tmp_path):
    token_file = tmp_path / "token"
    write_token(token_file, make_jwt("user", expires_in=-60))
    with MockFirecrest() as mock:
        start_server(hq_env)
        add_queue(
            hq_env,
            mock,
            access_token_file=str(token_file),
            expect_fail="expired at",
        )
        assert mock.bearer_tokens == []


def test_firecrest_access_token_rejected_is_not_retried(hq_env: HqEnv, tmp_path):
    token_file = tmp_path / "token"
    write_token(token_file, make_jwt("revoked"))
    with MockFirecrest() as mock:
        start_server(hq_env)
        hq_env.command(
            ["alloc", "dry-run", "firecrest"] + firecrest_queue_args(mock, access_token_file=str(token_file)),
            expect_fail="HTTP status 401",
        )
        # The token in the file did not change, so the request is not sent again
        assert mock.counter("POST /compute/jobs") == 1


def test_firecrest_access_token_file_not_persisted(hq_env: HqEnv, tmp_path):
    token_file = tmp_path / "token"
    token = make_jwt("user")
    write_token(token_file, token)
    journal_path = os.path.join(tmp_path, "journal")
    with MockFirecrest() as mock:
        mock.user_tokens.add(token)
        start_server(hq_env, args=["--journal", journal_path])
        add_queue(hq_env, mock, access_token_file=str(token_file))
        hq_env.stop_server()

    with open(journal_path, "rb") as journal:
        content = journal.read()
    assert token.encode() not in content
    assert str(token_file).encode() in content


def test_firecrest_journal_restore_missing_token_file(hq_env: HqEnv, tmp_path):
    token_file = tmp_path / "token"
    token = make_jwt("user")
    write_token(token_file, token)
    journal_path = os.path.join(tmp_path, "journal")
    with MockFirecrest() as mock:
        mock.user_tokens.add(token)
        start_server(hq_env, args=["--journal", journal_path])
        add_queue(hq_env, mock, access_token_file=str(token_file))
        hq_env.stop_server()

        # Unlike a missing client secret, a missing token can be fixed later by the
        # user, so the queue is restored
        os.remove(token_file)
        start_server(hq_env, args=["--journal", journal_path])
        table = hq_env.command(["alloc", "list"], as_table=True)
        assert len(table) == 1


@pytest.mark.parametrize(
    "auth_args,error",
    [
        (["--access-token-file", "token", "--client-id", "x"], "cannot be used with"),
        (["--access-token-file", "token", "--client-secret-env", "X"], "cannot be used with"),
        (["--client-id", "x"], "--token-url <TOKEN_URL>"),
        ([], "<--client-id <CLIENT_ID>|--access-token-file <ACCESS_TOKEN_FILE>>"),
    ],
)
def test_firecrest_auth_options(hq_env: HqEnv, auth_args: List[str], error: str):
    start_server(hq_env)
    hq_env.command(
        [
            "alloc",
            "add",
            "firecrest",
            "--api-url",
            "http://localhost",
            "--system",
            "daint",
            "--remote-hq-path",
            REMOTE_HQ_PATH,
            "--remote-workdir",
            REMOTE_WORKDIR,
            "--time-limit",
            "1h",
            *auth_args,
        ],
        expect_fail=error,
    )


def test_firecrest_access_token_file_permissions_warning(hq_env: HqEnv, tmp_path):
    token_file = tmp_path / "token"
    token = make_jwt("user")
    write_token(token_file, token)
    os.chmod(token_file, 0o644)
    with MockFirecrest() as mock:
        mock.user_tokens.add(token)
        start_server(hq_env)
        add_queue(hq_env, mock, access_token_file=str(token_file))

        def server_log() -> str:
            with open(hq_env.work_path / "server.out") as file:
                return file.read()

        # Logged once per token, not for every request
        wait_until(lambda: "is accessible by other users" in server_log())
        assert server_log().count("Using a new FirecREST access token") == 1


def test_firecrest_expired_access_token_keeps_queue(hq_env: HqEnv, tmp_path):
    """
    A personal token can expire while the server is running (e.g. overnight). The queue must
    neither be paused, nor consider its allocations finished, and it must resume once the
    user replaces the token.
    """
    token_file = tmp_path / "token"
    token = make_jwt("user")
    write_token(token_file, token)
    with MockFirecrest() as mock:
        mock.user_tokens.add(token)
        start_server(hq_env)
        prepare_tasks(hq_env)
        add_queue(hq_env, mock, access_token_file=str(token_file))
        wait_for_alloc(hq_env, "QUEUED", "1")

        def server_log() -> str:
            with open(hq_env.work_path / "server.out") as file:
                return file.read()

        write_token(token_file, make_jwt("user", expires_in=-60))
        wait_until(lambda: "cannot authenticate to its allocation manager" in server_log())
        requests = len(mock.bearer_tokens)
        # Many more refreshes and submission attempts than the limits of status errors and
        # submission failures
        time.sleep(3)
        # An expired token is not sent at all
        assert len(mock.bearer_tokens) == requests
        assert server_log().count("cannot authenticate to its allocation manager") == 1
        table = hq_env.command(["alloc", "list"], as_table=True)
        table.check_column_value("State", 0, "ACTIVE")
        wait_for_alloc(hq_env, "QUEUED", "1")

        new_token = make_jwt("user")
        mock.user_tokens.add(new_token)
        write_token(token_file, new_token)
        wait_until(lambda: "can authenticate to its allocation manager again" in server_log())
        mock.set_job_state("1", "RUNNING")
        wait_for_alloc(hq_env, "RUNNING", "1")


def test_firecrest_rejected_access_token_keeps_queue(hq_env: HqEnv, tmp_path):
    token_file = tmp_path / "token"
    token = make_jwt("user")
    write_token(token_file, token)
    with MockFirecrest() as mock:
        mock.user_tokens.add(token)
        start_server(hq_env)
        prepare_tasks(hq_env)
        add_queue(hq_env, mock, access_token_file=str(token_file))
        wait_for_alloc(hq_env, "QUEUED", "1")

        # The token was revoked before its expiration
        mock.user_tokens.clear()
        time.sleep(3)
        table = hq_env.command(["alloc", "list"], as_table=True)
        table.check_column_value("State", 0, "ACTIVE")
        wait_for_alloc(hq_env, "QUEUED", "1")


def test_firecrest_remove_queue_without_access_token(hq_env: HqEnv, tmp_path):
    token_file = tmp_path / "token"
    token = make_jwt("user")
    write_token(token_file, token)
    with MockFirecrest() as mock:
        mock.user_tokens.add(token)
        start_server(hq_env)
        prepare_tasks(hq_env)
        add_queue(hq_env, mock, access_token_file=str(token_file))
        wait_for_alloc(hq_env, "QUEUED", "1")

        os.remove(token_file)
        hq_env.command(["alloc", "remove", "1", "--force"], expect_fail="was not removed")
        table = hq_env.command(["alloc", "list"], as_table=True)
        assert len(table) == 1
        assert mock.deleted_jobs == []

        write_token(token_file, token)
        hq_env.command(["alloc", "remove", "1", "--force"])
        assert mock.deleted_jobs == ["1"]


def test_firecrest_rejected_access_token_is_not_resubmitted(hq_env: HqEnv, tmp_path):
    token_file = tmp_path / "token"
    token = make_jwt("user")
    write_token(token_file, token)
    with MockFirecrest() as mock:
        mock.user_tokens.add(token)
        start_server(hq_env)
        add_queue(hq_env, mock, access_token_file=str(token_file))
        # The token is revoked before there is anything to submit
        mock.user_tokens.clear()
        prepare_tasks(hq_env)
        wait_until(lambda: mock.counter("POST /compute/jobs") == 1)

        # Many scheduling cycles
        time.sleep(3)
        assert mock.counter("POST /compute/jobs") == 1

        new_token = make_jwt("new")
        mock.user_tokens.add(new_token)
        write_token(token_file, new_token)
        wait_for_alloc(hq_env, "QUEUED", "1")


def test_firecrest_access_token_expiration_warning(hq_env: HqEnv, tmp_path):
    token_file = tmp_path / "token"
    token = make_jwt("user", expires_in=30 * 60)
    write_token(token_file, token)
    with MockFirecrest() as mock:
        mock.user_tokens.add(token)
        start_server(hq_env)
        prepare_tasks(hq_env)
        add_queue(hq_env, mock, access_token_file=str(token_file))
        wait_for_alloc(hq_env, "QUEUED", "1")

        def server_log() -> str:
            with open(hq_env.work_path / "server.out") as file:
                return file.read()

        # Wait for a few more reads of the token by status refreshes
        requests = len(mock.bearer_tokens)
        wait_until(lambda: len(mock.bearer_tokens) > requests + 3)
        log = server_log()
        assert "Using a new FirecREST access token" in log and "it expires at" in log
        assert log.count("replace it with a new one to keep submitting allocations") == 1
