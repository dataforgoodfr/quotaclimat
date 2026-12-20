"""Run a container on Scaleway Serverless Jobs and follow it: the counterpart of f/shared/docker_run for heavy steps.

Same arguments as docker_run (image, entrypoint, command, env, secret_env), plus the size of the machine. The step
runs the pipeline's own image (quotaclimat_base...) and its entrypoints, like every other step, but on a Scaleway
machine of its own instead of the orchestrator's Docker.

For each run, the script creates a job definition named `windmill-<job id>` (image, size, command, environment),
starts it, prints its logs (read from Cockpit) as they come, and deletes the definition at the end. Nothing is kept
in Scaleway between runs: no definition, no secret to manage per job. Definitions left behind by a killed run are
deleted by the next run after `ORPHAN_HOURS`.

Secrets are read from Windmill at run time (secret_env), as in docker_run, and given to the job definition as
environment variables: anyone allowed to read the Serverless Jobs of the project can read them while the definition
exists. The script never prints the definition or the run, which hold them.

For now, secret_env only accepts the fake secret of the test flow (ALLOWED_SECRETS): no real secret is sent to
Scaleway until f/quotaclimat_dev/scaleway_run_test has shown what Scaleway keeps after a run. `env` must only hold
non-sensitive values.

Settings come from the JSON variable f/secrets/WINDMILL_SCALEWAY_JOBS, written by OpenTofu + Ansible:
{"secret_key", "project_id", "region", "logs_url", "logs_token"}. See docs/windmill_flows.md, "Heavy steps on
Scaleway Serverless Jobs".
"""

import collections
import datetime
import json
import os
import signal
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

import wmill

SETTINGS_VARIABLE = "f/secrets/WINDMILL_SCALEWAY_JOBS"
# The only variables secret_env may send to Scaleway for now: the fake secret of f/quotaclimat_dev/scaleway_run_test.
# Widen this list only once the test has shown what Scaleway keeps of a run's environment (docs/windmill_flows.md).
ALLOWED_SECRETS = {"f/secrets/SCALEWAY_RUN_TEST_SECRET"}
JOBS_API = "https://api.scaleway.com/serverless-jobs/v1alpha2/regions/{region}"
NAME_PREFIX = "windmill-"
ORPHAN_HOURS = 24
TERMINAL = {"succeeded", "failed", "interrupted"}
# Fields of a run safe to print: never the whole run or definition, they hold the environment variables
RUN_FIELDS = ("state", "reason", "exit_code", "error_message", "run_duration")
RESULT_MARKER = "::windmill-result::"
TAIL_LINES = 40
TAIL_LINE_CHARS = 500
POLL_SECS = 10
# Cockpit (Loki) stream selectors tried in turn to find the logs of a run; the first one that returns lines is kept.
# Scaleway labels its job runs resource_id = run id and resource_name = job definition name (documented for the
# metrics: https://www.scaleway.com/en/docs/serverless-jobs/how-to/configure-alerts-jobs/); assumed the same for logs.
LOG_SELECTORS = ('{{resource_id="{run_id}"}}', '{{resource_name="{definition_name}"}}')


def _http(method, url, headers, body=None, ok=(200, 201, 204)):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method, headers={"Content-Type": "application/json", **headers})
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            content = resp.read()
    except urllib.error.HTTPError as e:
        if e.code in ok:
            return None
        detail = e.read().decode(errors="replace")[:500]
        raise RuntimeError(f"{method} {url.split('?')[0]}: HTTP {e.code} {detail}") from None
    return json.loads(content) if content else None


def _secret(spec):
    """`f/secrets/NAME` returns the variable; `f/secrets/NAME#a.b` returns key a.b of a JSON variable."""
    path, _, key = spec.partition("#")
    value = wmill.get_variable(path)
    if key:
        data = json.loads(value)
        for part in key.split("."):
            data = data[part]
        value = data
    return value


def _env_value(value):
    """Same rendering as docker_run (and Kestra): booleans in lowercase, empty for null, JSON for objects and lists."""
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (dict, list)):
        return json.dumps(value)
    return str(value)


class _Jobs:
    def __init__(self, settings):
        self.base = JOBS_API.format(region=settings.get("region") or "fr-par")
        self.headers = {"X-Auth-Token": settings["secret_key"]}
        self.project_id = settings["project_id"]

    def call(self, method, path, body=None, ok=(200, 201, 204)):
        return _http(method, f"{self.base}{path}", self.headers, body, ok)

    def delete_orphans(self):
        """Deletes the definitions of this script older than ORPHAN_HOURS (a run killed before its cleanup)."""
        limit = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(hours=ORPHAN_HOURS)
        query = urllib.parse.urlencode({"project_id": self.project_id, "page_size": 100, "order_by": "created_at_asc"})
        for definition in self.call("GET", f"/job-definitions?{query}").get("job_definitions", []):
            created = datetime.datetime.fromisoformat(definition["created_at"].replace("Z", "+00:00"))
            if definition["name"].startswith(NAME_PREFIX) and created < limit:
                print(f"Deleting the leftover job definition {definition['name']}", flush=True)
                self.call("DELETE", f"/job-definitions/{definition['id']}", ok=(200, 204, 404))


class _Logs:
    """Reads the logs of a run from Cockpit (Loki API) and prints the new lines. Best effort: never fails the step."""

    def __init__(self, settings, run_id, definition_name, stdout_logs):
        self.url = (settings.get("logs_url") or "").rstrip("/")
        self.headers = {"Authorization": f"Bearer {settings.get('logs_token', '')}"}
        self.selectors = [s.format(run_id=run_id, definition_name=definition_name) for s in LOG_SELECTORS]
        self.selector = None
        self.start_ns = time.time_ns() - 60 * 10**9
        self.seen = set()
        self.tail = collections.deque(maxlen=TAIL_LINES)
        self.result = None
        self.stdout_logs = stdout_logs
        self.warned = False

    def _query(self, selector):
        params = urllib.parse.urlencode(
            {
                "query": selector,
                "start": str(self.start_ns),
                "end": str(time.time_ns()),
                "limit": 5000,
                "direction": "forward",
            }
        )
        data = _http("GET", f"{self.url}/loki/api/v1/query_range?{params}", self.headers)
        lines = []
        for stream in data.get("data", {}).get("result", []):
            lines += [(int(ts), line) for ts, line in stream.get("values", [])]
        return sorted(lines)

    def poll(self):
        if not self.url:
            return
        try:
            lines = []
            for selector in [self.selector] if self.selector else self.selectors:
                lines = self._query(selector)
                if lines:
                    self.selector = selector
                    break
        except Exception as exc:
            if not self.warned:
                print(f"Could not read the logs from Cockpit: {exc}", file=sys.stderr, flush=True)
                self.warned = True
            return
        for ts, line in lines:
            if (ts, line) in self.seen:
                continue
            self.seen.add((ts, line))
            self.start_ns = max(self.start_ns, ts)
            line = line.rstrip("\n")
            self.tail.append(line[:TAIL_LINE_CHARS])
            if line.startswith(RESULT_MARKER):
                try:
                    self.result = json.loads(line[len(RESULT_MARKER) :])
                except ValueError:
                    print(f"Ignored an invalid {RESULT_MARKER} line", file=sys.stderr, flush=True)
            elif self.stdout_logs:
                print(line, flush=True)


def main(
    image: str,
    entrypoint: list[str] | None = None,
    command: list[str] | None = None,
    env: dict | None = None,
    secret_env: dict | None = None,
    cpu: int = 4000,
    memory: int = 16384,
    local_storage: int = 4096,
    timeout_secs: int = 21600,
    stdout_logs: bool = True,
):
    """
    image: image to run (a Scaleway registry of the organization, e.g. rg.fr-par.scw.cloud/namespace-barometre/...).
    entrypoint: startup command (docker_run's entrypoint); empty keeps the image's.
    command: arguments given to it (docker_run's command); empty keeps the image's.
    env: environment variables of the container.
    secret_env: environment variables read from Windmill variables, {NAME: "f/secrets/X"} or {NAME: "f/secrets/X#key"};
        only the variables of ALLOWED_SECRETS for now (the fake secret of the test flow).
    cpu: mvCPU (1000 = 1 vCPU, Scaleway's maximum 6000). memory: MiB (maximum 16384).
    local_storage: disk of the container in MiB. timeout_secs: Scaleway stops the run after it.
    stdout_logs: false prints nothing of the logs (the last lines still show on failure).
    """
    settings = json.loads(wmill.get_variable(SETTINGS_VARIABLE))
    jobs = _Jobs(settings)
    try:
        jobs.delete_orphans()
    except Exception as exc:  # the step matters more than the cleanup
        print(f"Could not list the leftover job definitions: {exc}", file=sys.stderr, flush=True)

    refused = sorted({spec.partition("#")[0] for spec in (secret_env or {}).values()} - ALLOWED_SECRETS)
    if refused:
        raise ValueError(
            f"secret_env may only send {sorted(ALLOWED_SECRETS)} to Scaleway for now, not {refused} "
            "(docs/windmill_flows.md, Heavy steps on Scaleway Serverless Jobs)"
        )
    # Nor through env: a "$var:..." or "$res:..." reference to a Windmill variable or resource is refused
    references = sorted(k for k, v in (env or {}).items() if isinstance(v, str) and v.startswith(("$var:", "$res:")))
    if references:
        raise ValueError(f"env may not reference Windmill variables or resources: {references}")
    environment = {key: _env_value(value) for key, value in (env or {}).items()}
    for key, spec in (secret_env or {}).items():
        environment[key] = _env_value(_secret(spec))

    job_id = os.environ.get("WM_JOB_ID", "local")
    name = f"{NAME_PREFIX}{job_id}"
    body = {
        "name": name,
        "description": f"Windmill job {job_id}, deleted at its end (f/shared/scaleway_run)",
        "project_id": jobs.project_id,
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
    definition_id = jobs.call("POST", "/job-definitions", body)["id"]
    run_id, state, run = None, None, {}

    def cleanup():
        if run_id and state not in TERMINAL:
            try:
                jobs.call("POST", f"/job-runs/{run_id}/stop", {}, ok=(200, 204, 404, 409))
            except Exception as exc:
                print(f"Could not stop the Scaleway run {run_id}: {exc}", file=sys.stderr, flush=True)
        try:
            jobs.call("DELETE", f"/job-definitions/{definition_id}", ok=(200, 204, 404))
        except Exception as exc:  # deleted by a later run after ORPHAN_HOURS
            print(f"Could not delete the job definition {name}: {exc}", file=sys.stderr, flush=True)

    # Cancelling the step in Windmill stops the Scaleway run instead of leaving it running
    def on_cancel(signum, _frame):
        print(f"Job cancelled (signal {signum}): stopping the Scaleway run", flush=True)
        cleanup()
        sys.exit(1)

    signal.signal(signal.SIGTERM, on_cancel)
    signal.signal(signal.SIGINT, on_cancel)

    try:
        run_id = jobs.call("POST", f"/job-definitions/{definition_id}/start", {})["job_runs"][0]["id"]
        print(f"Started {image} on Scaleway ({cpu / 1000:g} vCPU, {memory} MiB), run {run_id}", flush=True)
        logs = _Logs(settings, run_id, name, stdout_logs)
        while True:
            run = jobs.call("GET", f"/job-runs/{run_id}")
            if run.get("state") != state:
                state = run.get("state")
                print(f"Scaleway run: {state}", flush=True)
            logs.poll()
            if state in TERMINAL:
                break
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
