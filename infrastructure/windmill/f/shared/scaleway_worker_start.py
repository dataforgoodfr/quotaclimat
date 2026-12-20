"""Start an ephemeral Windmill worker on Scaleway Serverless Jobs, for the next step of the flow.

A flow step that needs more CPU or memory than the workers of the orchestrator carries a worker tag
(e.g. `highmem`) that no permanent worker serves. This script, run just before that step on a default
worker, starts the Scaleway job definition that runs a Windmill worker of that tag
(`windmill-worker-highmem`, infrastructure/live/orchestrator/template/windmill_workers.tf). The worker
joins the instance, takes one job of its tag, then exits (EXIT_AFTER_N_JOBS=1): Scaleway bills the run only.

The heavy step stays a Windmill job: its code, secrets (wmill.get_variable), logs and retries are in
Windmill. The only Scaleway secret is the worker's access to the Windmill database, set once by OpenTofu.

The script waits until the Scaleway run is running, then a little more (`settle_secs`) to catch a worker
that crashes at start (database unreachable...): without a worker, the tagged step would wait in the
queue forever. See docs/windmill_flows.md, "Heavy steps on Scaleway Serverless Jobs".
"""

import json
import time
import urllib.error
import urllib.parse
import urllib.request

import wmill

API = "https://api.scaleway.com/serverless-jobs/v1alpha2/regions/{region}"
TERMINAL = {"succeeded", "failed", "interrupted", "canceled"}
# Fields of a run safe to print: never the whole run, it holds the environment variables
RUN_FIELDS = ("id", "state", "reason", "error_message", "exit_code", "run_duration")


def _call(method, url, token, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        url,
        data=data,
        method=method,
        headers={"X-Auth-Token": token, "Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            content = resp.read()
    except urllib.error.HTTPError as e:
        detail = e.read().decode(errors="replace")[:500]
        raise RuntimeError(f"Scaleway API {method} {url}: HTTP {e.code} {detail}") from None
    return json.loads(content) if content else None


def _find_definition(base, token, name):
    """Id of the job definition named `name`, among those the API key can see."""
    matches, page = [], 1
    while True:
        query = urllib.parse.urlencode({"page": page, "page_size": 100})
        resp = _call("GET", f"{base}/job-definitions?{query}", token)
        defs = resp.get("job_definitions", [])
        matches += [d["id"] for d in defs if d.get("name") == name]
        if len(defs) < 100:
            break
        page += 1
    if len(matches) != 1:
        raise RuntimeError(
            f"{len(matches)} Scaleway job definitions named {name!r} (expected 1): "
            "check the OpenTofu target orchestrator and the project of the API key"
        )
    return matches[0]


def main(
    definition_name: str = "windmill-worker-highmem",
    region: str = "fr-par",
    secret_key_variable: str = "f/secrets/WINDMILL_SCW_JOBS_SECRET",
    start_timeout_secs: int = 900,
    settle_secs: int = 60,
    poll_secs: int = 10,
):
    token = wmill.get_variable(secret_key_variable)
    if not token:
        raise RuntimeError(f"{secret_key_variable} is empty: the secret is not set (docs/windmill_flows.md)")
    base = API.format(region=region)

    definition_id = _find_definition(base, token, definition_name)
    runs = _call("POST", f"{base}/job-definitions/{definition_id}/start", token, {})["job_runs"]
    run_id = runs[0]["id"]
    print(f"Scaleway run {run_id} of {definition_name} started")

    deadline = time.monotonic() + start_timeout_secs
    running_since = None
    state = None
    while True:
        run = _call("GET", f"{base}/job-runs/{run_id}", token)
        info = {k: run.get(k) for k in RUN_FIELDS if run.get(k) not in (None, "")}
        if run.get("state") != state:
            state = run.get("state")
            print(f"state: {state}")
        if state in TERMINAL:
            raise RuntimeError(f"The worker stopped before taking the job: {info}")
        if state == "running":
            running_since = running_since or time.monotonic()
            if time.monotonic() - running_since >= settle_secs:
                return info
        elif time.monotonic() > deadline:
            _call("POST", f"{base}/job-runs/{run_id}/stop", token, {})
            raise RuntimeError(f"The worker did not start within {start_timeout_secs} s, run stopped: {info}")
        time.sleep(poll_secs)
