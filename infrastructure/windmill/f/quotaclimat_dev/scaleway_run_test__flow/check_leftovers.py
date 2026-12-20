import json
import time
import urllib.error
import urllib.request

import wmill

# Value of FAKE_SECRET in the env of check_scaleway_run (flow.yaml)
FAKE_SECRET = "fake-secret-scaleway-run-test"


def _get(url, token):
    req = urllib.request.Request(url, headers={"X-Auth-Token": token})
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return json.loads(resp.read())
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return None
        raise


def main(run_id: str, wait_secs: int = 120):
    """After scaleway_run deleted its job definition: is the run, and the fake secret in its environment, still
    readable through the Scaleway API? Only booleans are printed and returned."""
    settings = json.loads(wmill.get_variable("f/secrets/WINDMILL_SCALEWAY_JOBS"))
    base = f"https://api.scaleway.com/serverless-jobs/v1alpha2/regions/{settings.get('region') or 'fr-par'}"
    checks = {}
    for label, delay in (("right_after", 0), (f"after_{wait_secs}s", wait_secs)):
        time.sleep(delay)
        run = _get(f"{base}/job-runs/{run_id}", settings["secret_key"])
        env = (run or {}).get("environment_variables") or {}
        checks[label] = {
            "run_still_readable": run is not None,
            "fake_secret_still_readable": FAKE_SECRET in env.values(),
        }
        print(label, checks[label], flush=True)
    return checks
