"""
In-process mock of a Keycloak token endpoint + a FirecREST v2 API server, used to test
the `firecrest` automatic allocation backend.

Unlike the PBS/Slurm mocks, which replace scheduler binaries (`qsub`, `sbatch`, ...),
the firecrest backend talks to an HTTP API, so this mock runs a real HTTP server on an
ephemeral localhost port inside the pytest process.

Mocked endpoints (response shapes follow the firecrest-v2 sources):
    POST   /token                       -> {"access_token", "expires_in"} (HTTP Basic client auth)
    POST   /compute/{system}/jobs       -> {"jobId": "<n>"}
    GET    /compute/{system}/jobs       -> {"jobs": [...]}     (includes "jobId")
    GET    /compute/{system}/jobs/{id}  -> {"jobs": [<job>]} or 404
    DELETE /compute/{system}/jobs/{id}  -> 204 (job state -> CANCELLED) or 404
    GET    /status/systems              -> {"systems": [{"name", "fileSystems"}]}
    GET    /status/{system}/userinfo    -> {"user": {"id", "name"}}
    GET    /filesystem/{system}/ops/stat?path=      -> {"output": {"uid", ...}} or 404
    POST   /filesystem/{system}/ops/mkdir           -> 201
    PUT    /filesystem/{system}/ops/chmod           -> 200 or 404
    GET    /filesystem/{system}/ops/checksum?path=  -> {"output": {"checksum"}} or 404
    POST   /filesystem/{system}/ops/upload?path=    -> 204 (multipart field `file`)

The remote filesystem is simulated by the `directories` (path -> mode) and `files`
(path -> content) dictionaries. Like the real API, filesystem operations reject
relative paths.

Every API request needs a bearer token, either issued by the token endpoint or added to
`user_tokens` by the test (a personal access token that the user provides in a file).
"""

import base64
import binascii
import email.parser
import email.policy
import hashlib
import json
import posixpath
import re
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Dict, List, Optional, Set, Tuple
from urllib.parse import parse_qs, unquote_plus, urlsplit


class MockFirecrest:
    def __init__(self):
        self.jobs: Dict[str, dict] = {}
        # Submissions as dicts with "name", "working_directory" and "script" keys
        self.submitted: List[dict] = []
        self.token_counter = 0
        # Decoded (client_id, client_secret) of every successful token request
        self.token_credentials: List[Tuple[str, str]] = []
        # "METHOD endpoint" -> number of requests
        self.counters: Dict[str, int] = {}
        self.deleted_jobs: List[str] = []
        # Injected failures: (HTTP status, response payload or None for the default payload)
        self.fail_api: List[Tuple[int, Optional[dict]]] = []
        self.fail_token: List[Tuple[int, Optional[dict]]] = []
        # Injected failures of job cancellations only (other requests are not affected)
        self.fail_cancel: List[Tuple[int, Optional[dict]]] = []
        # Token lifetime in seconds; None omits `expires_in` from the token response
        self.token_expires_in: Optional[int] = 300
        # Tokens that were not issued by the token endpoint, but are accepted by the API
        # (e.g. personal access tokens provided in a file)
        self.user_tokens: Set[str] = set()
        # Bearer tokens of the authenticated API requests, in order
        self.bearer_tokens: List[str] = []

        # Simulated user and remote filesystem
        self.user_name = "testuser"
        self.user_id = "1000"
        self.file_systems = [{"path": "/users", "dataType": "users", "defaultWorkDir": False}]
        self.directories: Dict[str, str] = {}
        self.files: Dict[str, bytes] = {}
        self.fail_upload = False
        # When set, `GET /status/systems` waits until the event is set (simulates a slow API)
        self.systems_gate: Optional[threading.Event] = None
        # Directory path -> uid of its owner (the user by default)
        self.owners: Dict[str, str] = {}
        self.lock = threading.Lock()

        self.server: Optional[ThreadingHTTPServer] = None
        self.thread: Optional[threading.Thread] = None
        self.port: Optional[int] = None

    @property
    def api_url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    @property
    def token_url(self) -> str:
        return f"{self.api_url}/token"

    def set_job_state(self, job_id: str, state: str):
        with self.lock:
            job = self.jobs[job_id]
            job["state"] = state
            now = int(time.time())
            if state == "RUNNING":
                job["start"] = now
            elif state not in ("PENDING", "CONFIGURING"):
                job["start"] = job["start"] or now
                job["end"] = now

    def fail_next_api_request(self, code: int, count: int = 1, payload: Optional[dict] = None):
        with self.lock:
            self.fail_api.extend([(code, payload)] * count)

    def fail_next_cancel_request(self, code: int, payload: Optional[dict] = None):
        with self.lock:
            self.fail_cancel.append((code, payload))

    def fail_next_token_request(self, code: int, count: int = 1, payload: Optional[dict] = None):
        with self.lock:
            self.fail_token.extend([(code, payload)] * count)

    def counter(self, key: str) -> int:
        with self.lock:
            return self.counters.get(key, 0)

    @property
    def home(self) -> str:
        return f"/users/{self.user_name}"

    def add_directory(self, path: str, owner_uid: Optional[str] = None, mode: str = "755"):
        """
        Creates a directory (and its parents) in the simulated remote filesystem.
        """
        with self.lock:
            self._mkdir(path, mode)
            if owner_uid is not None:
                self.owners[path] = owner_uid

    def _mkdir(self, path: str, mode: str = "755"):
        while path not in ("/", ""):
            self.directories.setdefault(path, mode)
            path = posixpath.dirname(path)

    def __enter__(self) -> "MockFirecrest":
        mock = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, fmt, *args):
                pass

            def reply(self, code: int, payload=None):
                body = json.dumps(payload).encode() if payload is not None else b""
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def count(self, key: str):
                with mock.lock:
                    mock.counters[key] = mock.counters.get(key, 0) + 1

            def check_auth(self) -> bool:
                auth = self.headers.get("Authorization", "")
                token = auth.removeprefix("Bearer ")
                with mock.lock:
                    valid = auth.startswith("Bearer ") and (
                        token.startswith("mock-token-") or token in mock.user_tokens
                    )
                    if valid:
                        mock.bearer_tokens.append(token)
                if not valid:
                    self.reply(401, {"message": "missing or invalid bearer token"})
                return valid

            def injected_fault(self) -> bool:
                with mock.lock:
                    if mock.fail_api:
                        code, payload = mock.fail_api.pop(0)
                        self.reply(code, payload if payload is not None else {"message": f"injected failure {code}"})
                        return True
                return False

            def read_body(self) -> bytes:
                length = int(self.headers.get("Content-Length") or 0)
                return self.rfile.read(length) if length else b""

            def do_POST(self):
                body = self.read_body()

                if self.path == "/token":
                    self.count("POST /token")
                    with mock.lock:
                        if mock.fail_token:
                            code, payload = mock.fail_token.pop(0)
                            self.reply(
                                code, payload if payload is not None else {"error": f"injected token failure {code}"}
                            )
                            return
                        mock.token_counter += 1
                        n = mock.token_counter
                        expires = mock.token_expires_in
                    # Like a Keycloak client that requires `client_secret_basic`: the
                    # credentials must come in the Authorization header, not in the body
                    form = parse_qs(body.decode())
                    credentials = parse_basic_auth(self.headers.get("Authorization", ""))
                    if form.get("grant_type") != ["client_credentials"]:
                        self.reply(400, {"error": "unsupported_grant_type"})
                        return
                    if credentials is None or "client_id" in form or "client_secret" in form:
                        self.reply(401, {"error": "unauthorized_client"})
                        return
                    with mock.lock:
                        mock.token_credentials.append(credentials)
                    token = {"access_token": f"mock-token-{n}"}
                    if expires is not None:
                        token["expires_in"] = expires
                    self.reply(200, token)
                    return

                if re.fullmatch(r"/compute/[^/]+/jobs", self.path):
                    self.count("POST /compute/jobs")
                    if not self.check_auth() or self.injected_fault():
                        return
                    payload = json.loads(body)["job"]
                    with mock.lock:
                        job_id = str(len(mock.jobs) + 1)
                        mock.jobs[job_id] = {"state": "PENDING", "start": None, "end": None}
                        mock.submitted.append(
                            {
                                "job_id": job_id,
                                "name": payload["name"],
                                "working_directory": payload["workingDirectory"],
                                "script": payload["script"],
                            }
                        )
                    self.reply(200, {"jobId": job_id})
                    return

                url = urlsplit(self.path)
                if re.fullmatch(r"/filesystem/[^/]+/ops/mkdir", url.path):
                    self.count("POST /filesystem/ops/mkdir")
                    if not self.check_auth() or self.injected_fault():
                        return
                    payload = json.loads(body)
                    path = payload["path"]
                    if not self.check_absolute(path):
                        return
                    with mock.lock:
                        if not payload.get("parent") and posixpath.dirname(path) not in mock.directories:
                            self.reply(404, {"message": "No such file or directory"})
                            return
                        mock._mkdir(path)
                    self.reply(201, {"output": {"name": path, "type": "d"}})
                    return

                if re.fullmatch(r"/filesystem/[^/]+/ops/upload", url.path):
                    self.count("POST /filesystem/ops/upload")
                    if not self.check_auth() or self.injected_fault():
                        return
                    directory = parse_qs(url.query)["path"][0]
                    if not self.check_absolute(directory):
                        return
                    message = email.parser.BytesParser(policy=email.policy.default).parsebytes(
                        b"Content-Type: " + self.headers["Content-Type"].encode() + b"\r\n\r\n" + body
                    )
                    part = next(
                        p for p in message.iter_parts() if p.get_param("name", header="content-disposition") == "file"
                    )
                    with mock.lock:
                        if mock.fail_upload:
                            self.reply(500, {"message": "injected upload failure"})
                            return
                        if directory not in mock.directories:
                            self.reply(404, {"message": "No such file or directory"})
                            return
                        mock.files[f"{directory}/{part.get_filename()}"] = part.get_payload(decode=True)
                    self.reply(204)
                    return

                self.reply(404, {"message": "unknown endpoint"})

            def check_absolute(self, path: str) -> bool:
                if not path.startswith("/"):
                    self.reply(400, {"message": f"The provided path ({path}) is not an absolute path."})
                    return False
                return True

            def do_PUT(self):
                body = self.read_body()
                url = urlsplit(self.path)
                if re.fullmatch(r"/filesystem/[^/]+/ops/chmod", url.path):
                    self.count("PUT /filesystem/ops/chmod")
                    if not self.check_auth() or self.injected_fault():
                        return
                    payload = json.loads(body)
                    path = payload["path"]
                    if not self.check_absolute(path):
                        return
                    with mock.lock:
                        if path not in mock.directories:
                            self.reply(404, {"message": "No such file or directory"})
                            return
                        mock.directories[path] = payload["mode"]
                    self.reply(200, {"output": {"name": path}})
                    return
                self.reply(404, {"message": "unknown endpoint"})

            def do_GET(self):
                url = urlsplit(self.path)
                query = parse_qs(url.query)

                if url.path == "/status/systems":
                    self.count("GET /status/systems")
                    gate = mock.systems_gate
                    if gate is not None:
                        gate.wait(timeout=30)
                    if not self.check_auth() or self.injected_fault():
                        return
                    self.reply(200, {"systems": [{"name": "daint", "fileSystems": mock.file_systems}]})
                    return

                if re.fullmatch(r"/status/[^/]+/userinfo", url.path):
                    self.count("GET /status/userinfo")
                    if not self.check_auth() or self.injected_fault():
                        return
                    self.reply(200, {"user": {"id": mock.user_id, "name": mock.user_name}})
                    return

                if re.fullmatch(r"/filesystem/[^/]+/ops/stat", url.path):
                    self.count("GET /filesystem/ops/stat")
                    if not self.check_auth() or self.injected_fault():
                        return
                    path = query["path"][0]
                    if not self.check_absolute(path):
                        return
                    with mock.lock:
                        exists = path in mock.directories or path in mock.files
                        uid = mock.owners.get(path, mock.user_id)
                    if not exists:
                        self.reply(404, {"message": "No such file or directory"})
                    else:
                        self.reply(200, {"output": {"uid": int(uid), "gid": 1000}})
                    return

                if re.fullmatch(r"/filesystem/[^/]+/ops/checksum", url.path):
                    self.count("GET /filesystem/ops/checksum")
                    if not self.check_auth() or self.injected_fault():
                        return
                    path = query["path"][0]
                    if not self.check_absolute(path):
                        return
                    with mock.lock:
                        content = mock.files.get(path)
                    if content is None:
                        self.reply(404, {"message": "No such file or directory"})
                    else:
                        checksum = hashlib.sha256(content).hexdigest()
                        self.reply(200, {"output": {"algorithm": "SHA256", "checksum": checksum}})
                    return

                if re.fullmatch(r"/compute/[^/]+/jobs", self.path):
                    self.count("GET /compute/jobs")
                    if not self.check_auth() or self.injected_fault():
                        return
                    with mock.lock:
                        jobs = [job_response(job_id, job) for (job_id, job) in mock.jobs.items()]
                    self.reply(200, {"jobs": jobs})
                    return

                m = re.fullmatch(r"/compute/[^/]+/jobs/([^/]+)", self.path)
                if m:
                    self.count("GET /compute/jobs/{id}")
                    if not self.check_auth() or self.injected_fault():
                        return
                    with mock.lock:
                        job = mock.jobs.get(m.group(1))
                        payload = {"jobs": [job_response(m.group(1), job)]} if job else None
                    if payload is None:
                        self.reply(404, {"message": "job not found"})
                    else:
                        self.reply(200, payload)
                    return

                self.reply(404, {"message": "unknown endpoint"})

            def do_DELETE(self):
                m = re.fullmatch(r"/compute/[^/]+/jobs/([^/]+)", self.path)
                if m:
                    self.count("DELETE /compute/jobs/{id}")
                    if not self.check_auth() or self.injected_fault():
                        return
                    with mock.lock:
                        if mock.fail_cancel:
                            code, payload = mock.fail_cancel.pop(0)
                            self.reply(code, payload)
                            return
                        job = mock.jobs.get(m.group(1))
                        if job is None:
                            self.reply(404, {"message": "job not found"})
                            return
                        job["state"] = "CANCELLED"
                        job["end"] = int(time.time())
                        mock.deleted_jobs.append(m.group(1))
                    self.reply(204)
                    return
                self.reply(404, {"message": "unknown endpoint"})

        self.add_directory(self.home)
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)


def parse_basic_auth(header: str) -> Optional[Tuple[str, str]]:
    """
    Decodes HTTP Basic client credentials, which RFC 6749 §2.3.1 requires to be
    form-urlencoded before they are base64-encoded.
    """
    if not header.startswith("Basic "):
        return None
    try:
        decoded = base64.b64decode(header[len("Basic ") :], validate=True).decode()
    except (binascii.Error, UnicodeDecodeError):
        return None
    client_id, sep, client_secret = decoded.partition(":")
    if not sep:
        return None
    return unquote_plus(client_id), unquote_plus(client_secret)


def job_response(job_id: str, job: dict) -> dict:
    return {
        "jobId": job_id,
        "status": {"state": job["state"]},
        "time": {"start": job["start"], "end": job["end"]},
    }
