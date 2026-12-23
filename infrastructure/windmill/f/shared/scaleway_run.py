"""Run a container on Scaleway Serverless Jobs and follow it: the counterpart of f/shared/docker_run for heavy steps.

Same arguments as docker_run (image, entrypoint, command, env), plus the size of the machine. The step runs the
pipeline's own image (quotaclimat_base...) and its entrypoints, like every other step, but on a Scaleway machine of
its own instead of the orchestrator's Docker.

For each run, the script creates a job definition named `windmill-<job id>` (image, size, command, environment),
starts it, prints its logs (read from Cockpit) as they come, and deletes the definition at the end. Nothing is kept
in Scaleway between runs.

There is no secret_env: no secret is passed. `env` becomes the environment of the job definition, readable through
the Scaleway API by anyone allowed to read the Serverless Jobs of the project; the script never prints the definition
or the run.

It uses the Scaleway key of the other flows (f/secrets/SCW_SECRET), which must be allowed to manage the Serverless
Jobs of the project and to read its Cockpit logs. See docs/windmill_flows.md, "Heavy steps on Scaleway Serverless
Jobs".
"""

import collections
import json
import os
import signal
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

import wmill

REGION = "fr-par"
JOBS_API = f"https://api.scaleway.com/serverless-jobs/v1alpha2/regions/{REGION}"
COCKPIT_API = f"https://api.scaleway.com/cockpit/v1/regions/{REGION}"
NAME_PREFIX = "windmill-"
TERMINAL = {"succeeded", "failed", "interrupted"}
# States of a run Scaleway has not started yet
WAITING = {"queued", "validated", "initialized"}
# Fields of a run safe to print: never the whole run or definition, they hold the environment variables
RUN_FIELDS = ("state", "reason", "exit_code", "error_message", "run_duration")
RESULT_MARKER = "::job-result::"
# Former marker, still read until no image prints it
LEGACY_RESULT_MARKER = "::windmill-result::"
TAIL_LINES = 40
TAIL_LINE_CHARS = 500
POLL_SECS = 10


def _http(method, url, token, body=None, ok=(200, 201, 204)):
    data = json.dumps(body).encode() if body is not None else None
    headers = {"X-Auth-Token": token, "Content-Type": "application/json"}
    req = urllib.request.Request(url, data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            content = resp.read()
    except urllib.error.HTTPError as e:
        if e.code in ok:
            return None
        detail = e.read().decode(errors="replace")[:500]
        raise RuntimeError(f"{method} {url.split('?')[0]}: HTTP {e.code} {detail}") from None
    return json.loads(content) if content else None


def _env_value(value):
    """Same rendering as docker_run (and Kestra): booleans in lowercase, empty for null, JSON for objects and lists."""
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (dict, list)):
        return json.dumps(value)
    return str(value)


def _project_of(token, definition_name):
    """Project of an existing job definition: the jobs of the pipeline, whose registry holds its images."""
    query = urllib.parse.urlencode({"page_size": 100})
    for definition in _http("GET", f"{JOBS_API}/job-definitions?{query}", token).get("job_definitions", []):
        if definition["name"] == definition_name:
            return definition["project_id"]
    raise RuntimeError(f"No Scaleway job definition named {definition_name!r}: give project_id")


class _Logs:
    """Reads the logs of a run from Cockpit (Loki API, same key) and prints the new lines. Never fails the step."""

    def __init__(self, token, project_id, run_id, stdout_logs):
        self.token = token
        self.selector = f'{{resource_type="serverless_job", resource_id="{run_id}"}}'
        self.start_ns = time.time_ns() - 60 * 10**9
        self.seen = set()
        self.tail = collections.deque(maxlen=TAIL_LINES)
        self.result = None
        self.stdout_logs = stdout_logs
        self.url = None
        try:
            query = urllib.parse.urlencode({"project_id": project_id, "origin": "scaleway", "types": "logs"})
            sources = _http("GET", f"{COCKPIT_API}/data-sources?{query}", token).get("data_sources", [])
            self.url = sources[0]["url"].rstrip("/")
        except Exception as exc:
            print(f"No logs: the Cockpit logs of the project cannot be found ({exc})", file=sys.stderr, flush=True)

    def poll(self):
        if not self.url:
            return
        params = urllib.parse.urlencode(
            {
                "query": self.selector,
                "start": str(self.start_ns),
                "end": str(time.time_ns()),
                "limit": 5000,
                "direction": "forward",
            }
        )
        try:
            data = _http("GET", f"{self.url}/loki/api/v1/query_range?{params}", self.token)
        except Exception as exc:
            print(f"Could not read the logs from Cockpit: {exc}", file=sys.stderr, flush=True)
            self.url = None
            return
        lines = sorted(
            (int(ts), line) for stream in data.get("data", {}).get("result", []) for ts, line in stream["values"]
        )
        for ts, line in lines:
            if (ts, line) in self.seen:
                continue
            self.seen.add((ts, line))
            self.start_ns = max(self.start_ns, ts)
            line = _message(line).rstrip("\n")
            self.tail.append(line[:TAIL_LINE_CHARS])
            payload = next(
                (line[len(m) :] for m in (RESULT_MARKER, LEGACY_RESULT_MARKER) if line.startswith(m)), None
            )
            if payload is not None:
                try:
                    self.result = json.loads(payload)
                except ValueError:
                    print(f"Ignored an invalid {RESULT_MARKER} line", file=sys.stderr, flush=True)
            elif self.stdout_logs:
                print(line, flush=True)


def _message(line: str) -> str:
    """Cockpit stores each line of a job as a JSON object: keep its `message`."""
    try:
        entry = json.loads(line)
    except ValueError:
        return line
    if isinstance(entry, dict) and isinstance(entry.get("message"), str):
        return entry["message"]
    return line


def main(
    image: str,
    entrypoint: list[str] | None = None,
    command: list[str] | None = None,
    env: dict | None = None,
    cpu: int = 6000,
    memory: int = 12228,
    local_storage: int = 4096,
    timeout_secs: int = 21600,
    stdout_logs: bool = True,
    project_id: str = "",
    start_timeout_secs: int = 1800,
):
    """
    image: image to run (a Scaleway registry of the organization, e.g. rg.fr-par.scw.cloud/namespace-barometre/...).
    entrypoint: startup command (docker_run's entrypoint); empty keeps the image's.
    command: arguments given to it (docker_run's command); empty keeps the image's.
    env: environment variables of the container.
    cpu, memory: mvCPU (1000 = 1 vCPU) and MiB, one of the sizes Scaleway offers (6000/12228 at most, 4000/8192...).
    local_storage: disk of the container in MiB. timeout_secs: Scaleway stops the run after it.
    stdout_logs: false prints nothing of the logs (the last lines still show on failure).
    project_id: Scaleway project of the job; empty takes the one of the job definition `job-mediatree`.
    start_timeout_secs: fail (stopping the run) if Scaleway has not started it after this many seconds.
    """
    token = wmill.get_variable("f/secrets/SCW_SECRET")
    project_id = project_id or _project_of(token, "job-mediatree")
    environment = {key: _env_value(value) for key, value in (env or {}).items()}

    job_id = os.environ.get("WM_JOB_ID", "local")
    name = f"{NAME_PREFIX}{job_id}"
    body = {
        "name": name,
        "description": f"Windmill job {job_id}, deleted at its end (f/shared/scaleway_run)",
        "project_id": project_id,
        "image_uri": image,
        "cpu_limit": cpu,
        "memory_limit": memory,
        "local_storage_capacity": local_storage,
        "job_timeout": f"{timeout_secs}s",
        "environment_variables": environment,
        "retry_policy": {"max_retries": 0},
    }
    if entrypoint:
        body["startup_command"] = entrypoint
    if command:
        body["args"] = command
    definition_id = _http("POST", f"{JOBS_API}/job-definitions", token, body)["id"]
    run_id, state, run = None, None, {}

    def cleanup():
        if run_id and state not in TERMINAL:
            try:
                _http("POST", f"{JOBS_API}/job-runs/{run_id}/stop", token, {}, ok=(200, 204, 404, 409))
            except Exception as exc:
                print(f"Could not stop the Scaleway run {run_id}: {exc}", file=sys.stderr, flush=True)
        try:
            _http("DELETE", f"{JOBS_API}/job-definitions/{definition_id}", token, ok=(200, 204, 404))
        except Exception as exc:  # left in Scaleway: delete it by hand (windmill-<job id>)
            print(f"Could not delete the job definition {name}: {exc}", file=sys.stderr, flush=True)

    # Cancelling the step in Windmill stops the Scaleway run instead of leaving it running
    def on_cancel(signum, _frame):
        print(f"Job cancelled (signal {signum}): stopping the Scaleway run", flush=True)
        cleanup()
        sys.exit(1)

    signal.signal(signal.SIGTERM, on_cancel)
    signal.signal(signal.SIGINT, on_cancel)

    try:
        run_id = _http("POST", f"{JOBS_API}/job-definitions/{definition_id}/start", token, {})["job_runs"][0]["id"]
        print(f"Started {image} on Scaleway ({cpu / 1000:g} vCPU, {memory} MiB), run {run_id}", flush=True)
        logs = _Logs(token, project_id, run_id, stdout_logs)
        started_at = time.monotonic()
        while True:
            run = _http("GET", f"{JOBS_API}/job-runs/{run_id}", token)
            if run.get("state") != state:
                state = run.get("state")
                print(f"Scaleway run: {state}", flush=True)
            logs.poll()
            if state in TERMINAL:
                break
            if state in WAITING and time.monotonic() - started_at > start_timeout_secs:
                raise RuntimeError(
                    f"Scaleway did not start the run {run_id} within {start_timeout_secs} s (state {state}): stopped"
                )
            time.sleep(POLL_SECS)
        # Cockpit receives the last lines a few seconds after the end of the run
        for _ in range(3):
            time.sleep(POLL_SECS)
            logs.poll()
    finally:
        cleanup()

    info = {k: run.get(k) for k in RUN_FIELDS if run.get(k) not in (None, "")}
    if state != "succeeded":
        output = "\n".join(logs.tail) if logs.tail else "(no output read from Cockpit)"
        raise RuntimeError(f"{image} failed on Scaleway: {info}. Last lines of its output:\n{output}")
    if logs.result is not None:
        return logs.result
    return {"image": image, "run_id": run_id, **info}
