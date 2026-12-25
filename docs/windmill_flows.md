# Windmill flows

[Windmill](https://www.windmill.dev) runs on the orchestrator next to Kestra (deployment: `infrastructure/Readme.md`, "Orchestrator deployment"). The 23 Kestra flows of `infrastructure/kestra/flows/` have a Windmill copy in `infrastructure/windmill/`, with the same steps, inputs and secrets. This page covers how they are built, scheduled and deployed. What each flow does is in [`kestra_flows.md`](kestra_flows.md): the Windmill flows run the same code.

**Status:** Windmill runs production: its [schedules](#schedules) replace the Kestra triggers, which are disabled (`disabled: true`) but kept for a rollback. Kestra and its flows stay deployed until they are removed.

## Layout

One workspace (`WINDMILL_WORKSPACE`), one folder per Kestra namespace:

| Folder | Kestra namespace | Contents |
|---|---|---|
| `f/quotaclimat` | `quotaclimat` | `barometre`, `barometre_catchup`, `barometre_i18n`, `dbt`, `dbt_analytics`, `main_pipeline`, `metabase_sync`, `export_report_data`, `mediatree_bucket_retention` (Windmill only, see [below](#mediatree-bucket-retention)), `stop_word` (Windmill only, see [below](#stop-word)) |
| `f/advertising` | — | `s04_e03_split_ad_occs_by_transcript` (Windmill only, see [below](#advertising-split-by-transcript)) |
| `f/corlab` | `corlab` | `pipeline` |
| `f/quotaclimat_dev` | `quotaclimat-dev` | `barometre`, `main_pipeline`, `alert_test`, `glitchtip_log_test`, `scaleway_job` (Windmill only, see [below](#heavy-steps-on-scaleway-serverless-jobs)) |
| `f/rrs` | `rrs` | `extended_perimeter`, `rrs_climate`, `rrs_insecurity`, `rrs_pollution`, `rrs_purchase_power`, `pulsar_themes` |
| `f/rrs_dev` | `rrs-dev` | same as `f/rrs` |
| `f/thematic_extracts` | — | `thematic_articles` (press, `print_media_db`) and `thematic_s3` (audiovisual, S3 transcripts with the ads removed, `barometre`): light thematic tables of the schema `thematic_extracts`, configured by `thematic_jobs_config.yml` (Windmill only, no schedule, run by hand; entrypoints `entrypoints/thematic_articles.sh`, migrations of `alembic_factiva.ini`, and `entrypoints/thematic_s3.sh`) |
| `f/shared` | — | `docker_run` (runs a container), `scaleway_run` (runs a container on Scaleway Serverless Jobs, see [below](#heavy-steps-on-scaleway-serverless-jobs)), `mattermost_alert` (failure alert) and the flow `run_sql` (Windmill only, see [below](#sql-queries-by-hand)) |
| `f/secrets` | — | one secret variable per Kestra secret (not in the repository, see [Secrets](#secrets)) |

Flow names are the Kestra ids with `_` instead of `-` (`rrs/rrs-pollution` → `f/rrs/rrs_pollution`). In the repository, a flow is a folder `f/<folder>/<name>__flow/` holding `flow.yaml` and, for inline Python steps, the `.py` file and its `.lock`. A shared script is `f/shared/<name>.py` with `<name>.script.yaml` (arguments, description) and `<name>.script.lock` (pinned dependencies).

## Deployment

Two ways, sharing the same `wmill.yaml`:

- **Flows, scripts and schedules: GitHub Actions** (`.github/workflows/windmill-flows.yml`). On a pull request that touches `infrastructure/windmill/`, the job `lint` runs `wmill lint`. On a push to `main` (a merged PR), the job `deploy` runs `wmill sync push` against the production workspace (step 4 below, without the server). It can also be run by hand (Actions → Windmill flows → Run workflow, on `main` only). Two deploys never run at the same time.
- **Everything else: Ansible.** `make tags=windmill ansible` (role `ansible/roles/windmill`) starts Windmill and runs the four steps below. It still pushes the flows too, as a fallback when GitHub Actions is unavailable.

### GitHub Actions setup

In the GitHub environment `production` of the repository (Settings → Environments):

| Name | Kind | Value |
|---|---|---|
| `WINDMILL_TOKEN` | secret | API token of an **admin of the workspace** who can read `f/secrets` (account settings → Tokens). Superadmin is not needed: the instance settings stay with Ansible. The pushed schedules run as the owner of this token, so a dedicated account is best, and its token must not expire silently. |
| `WINDMILL_URL` | variable | `https://<WINDMILL_DOMAIN>`, no trailing slash |
| `WINDMILL_WORKSPACE` | variable | workspace id, e.g. `quotaclimat` |

The CLI version is read from `windmill_version` (`ansible/roles/windmill/defaults/main.yml`): upgrading the server upgrades the CLI of the workflow. The workflow fails, before pushing anything, when one of the three is missing.

**Order of a change.** A flow that reads a new secret fails until the secret exists: add the secret with Ansible ([Secrets](#secrets)) **before** merging the PR that uses it. The flows run `quotaclimat_base:latest`, built by `deploy-main.yml` after the merge: when a PR changes both the code and a flow, the new flow can reach Windmill a few minutes before the new image. The schedules are not affected; a run started by hand right after the merge may be.

### Ansible steps

1. **Secrets** (`tasks/secrets.yml`): every entry of `kestra_secrets` and `kestra_secrets_dev` (`ansible/playbook.yml`, read from `.env.secrets`) is written as the secret variable `f/secrets/<NAME>`, through the Windmill API. A variable is written only when it is missing or its value changed. Entries left empty in `.env.secrets` are skipped and listed ("Empty, skipped: ..."). The groups of `windmill_secrets_folder_perms` (`ansible/roles/windmill/defaults/main.yml`, today `g/Devs` and `g/Operators`, read-only) are added to the permissions of the folder `f/secrets` (see [Who can read the secrets](#who-can-read-the-secrets)).
2. **SMTP** (`tasks/smtp.yml`): the instance's invitation emails use the Brevo account of GlitchTip, with `WINDMILL_FROM_EMAIL` as sender (see `infrastructure/Readme.md`, "Orchestrator deployment").
3. **Assignable worker tags** (`tasks/custom_tags.yml`): the tags of `windmill_custom_tags` (`ansible/roles/windmill/defaults/main.yml`, today `dbt_serial` and `pdp_serial`) are added to the instance setting `custom_tags` (Instance settings → Workers → Assignable tags), keeping the tags already there. Without it, only a superadmin can run a step carrying such a tag: a flow started by hand by another user fails with `Tag dbt_serial is not included in the allowed CUSTOM_TAGS, which only super admins can go beyond`, while the schedules, deployed with the superadmin token, still pass.
4. **Flows and scripts** (`tasks/flows.yml`, also done by GitHub Actions at each merge, see above): `infrastructure/windmill/` is copied to the server and pushed with the Windmill CLI (`wmill sync push`, version pinned to the server's), run in a `node` container on the `windmill-internal` network.

They need `WINDMILL_TOKEN` (a token of a **superadmin**, since SMTP and the assignable tags are instance settings: account settings → Tokens) and `WINDMILL_WORKSPACE` (the workspace **id**, e.g. `quotaclimat`, not its display name) in `.env.secrets`. The workspace is created once by hand in the UI.

`wmill sync push` makes the workspace match the repository, **deletions included**, but only in the folders listed in `infrastructure/windmill/wmill.yaml` (`includes`). Flows, scripts and schedules are synced; variables and resources are left out. So:

- never create or edit a flow or a schedule **in the Windmill UI** in these folders: the next deploy (any merge on `main` touching `infrastructure/windmill/`) overwrites or deletes it. Flows are created and changed in the repository (`infrastructure/windmill/f/...`), then deployed. The copy on the server (`/opt/services/windmill/workspace/`) is recreated at each deploy: do not edit it either. Outside these folders (e.g. a personal script under `u/<user>/`), the UI can be used freely;
- the access to each folder is set by group in its `folder.meta.yaml` and pushed with the flows (`skipFolders: false`): `g/Admins` is in `owners` (admin) and also in `extra_perms` with `true` (Windmill rejects an owner without write permission), `g/Devs` has write (`extra_perms: true`) and `g/Operators` is viewer (`extra_perms: false`). In `f/shared`, `g/Devs` is also in `owners`: approving a run of `run_sql` needs it. The three groups must exist in the workspace before the deploy (names are case-sensitive); a permission changed by hand in the UI is overwritten at the next deploy;
- a second deploy with nothing changed reports `remote (...) <- local: 0 changes to apply`.

## From Kestra to Windmill

The flows were converted once from the Kestra files; they are now maintained by hand.

| Kestra | Windmill |
|---|---|
| `io.kestra.plugin.docker.Run` | step calling the script `f/shared/docker_run` (see [Running a container](#running-a-container)) |
| `{{ secret('X') }}` | `secret_env: {ENV_NAME: "f/secrets/X"}`: the path, read by the runner at run time |
| `{{ inputs.x }}`, ternaries, `timestamp()` | JavaScript input transform: `flow_input.x`, `cond ? a : b`, `Math.floor(Date.now() / 1000)` (epoch seconds, as Kestra's `timestamp()`) |
| `Subflow` (`wait: true`, `transmitFailed: true`) | step of type `flow` (`path: f/...`): waits, and its failure fails the parent |
| `runIf` | `skip_if: {expr: "!(...)"}` |
| `allowFailure: true` | `continue_on_error: true` |
| `ForEach` / `EachParallel` | `forloopflow` (`parallel: false` / `true`) |
| `errors:` posting to Mattermost | `failure_module` calling `f/shared/mattermost_alert` |
| `concurrency: limit 1` (`dbt`) | `tag_override: dbt_serial` on its steps (see [dbt](#dbt-one-run-at-a-time)) |
| `logLevel: WARN` | `stdout_logs: false` (only stderr is kept) |
| `Fail`, Python `Script` | inline Python steps (`rawscript`, `content: '!inline file.py'`) |
| flow `inputs` | flow `schema` (same names and defaults), and `(flow_input.x ?? <default>)` where they are read (see below) |
| `triggers:` `Schedule` | `<name>.schedule.yaml` next to the flow (see [Schedules](#schedules)) |

**Arguments computed at run time.** A step argument is either `static` (fixed value) or `javascript` (an expression evaluated when the step starts, with `flow_input`, `results.<step_id>`, or `flow_input.iter.value` inside a loop). `env` and `secret_env` are one argument each: when one key depends on an input, the whole object is a JavaScript expression, fixed values included.

**Default inputs.** Windmill applies a flow's input defaults only in the UI form. A run started by a schedule, by a parent flow (`type: flow` step) or by the API gets `null` for every input it does not pass. Kestra applied the defaults in all these cases. So every expression reading an input that has a default falls back to it: `(flow_input.run_clustering ?? true)`, `(flow_input.days_back ?? 1)`. Without it, `main_pipeline` would call `rrs_climate` with `run_clustering` null and silently skip the clustering. When you add an input with a default, or change a default, write it in the schema **and** in every `?? <default>` of the flow.

**`barometre_i18n`.** The per-country settings (name, bucket, ...) are the table of the `i18n_loop` step's iterator, filtered on the `countries` input. Each country's credentials are keys of the JSON secret `I18N_COUNTRY_SECRETS` (`infrastructure/Readme.md`, "Per-country secret"), read with `f/secrets/I18N_COUNTRY_SECRETS#<code>.<key>`.

## Schedules

A schedule is a file `<name>.schedule.yaml` in the folder of its flow, pushed with the flows (`includeSchedules: true` in `wmill.yaml`). The cron has **six fields, seconds first** (`0 10 1 * * *` = 01:10:00), in the schedule's `timezone`. They run with empty `args`, so with the flows' defaults, as the Kestra triggers did.

| Schedule | Flow | Time (Europe/Paris) | Kestra trigger |
|---|---|---|---|
| `f/rrs/pulsar_themes_daily` | `f/rrs/pulsar_themes` | 00:30 | `rrs/pulsar-themes` `daily_schedule` |
| `f/quotaclimat/main_pipeline_morning` | `f/quotaclimat/main_pipeline` | 01:10 | `quotaclimat/main-pipeline` `morning_schedule` |
| `f/quotaclimat/barometre_catchup_daily` | `f/quotaclimat/barometre_catchup` | 03:00 | `quotaclimat/barometre-catchup` `daily_schedule` |
| `f/quotaclimat/barometre_i18n_morning` | `f/quotaclimat/barometre_i18n` | 04:07 | `quotaclimat/barometre-i18n` `morning_schedule` |
| `f/quotaclimat/main_pipeline_afternoon` | `f/quotaclimat/main_pipeline` | 12:30 | `quotaclimat/main-pipeline` `afternoon_schedule` |
| `f/quotaclimat/mediatree_bucket_retention_daily` | `f/quotaclimat/mediatree_bucket_retention` | 05:17 | none (Windmill only) |

The files hold every field the server stores (`cron_version`, `no_flow_overlap`, `ws_error_handler_muted`): with one missing, each deploy would rewrite the schedule. As with Kestra, a run starts even if the previous one of the same schedule is still running (`no_flow_overlap: false`). Schedules run as the owner of the token that last pushed them (`WINDMILL_TOKEN` of GitHub Actions, or of `.env.secrets` for Ansible).

To pause a schedule, set `enabled: false` in its file and merge (a schedule disabled in the UI is enabled again by the next deploy). In the UI, **Schedules** lists them with their next and past runs.

**Rolling back to Kestra:** set `enabled: false` in the five schedule files, `disabled: false` on the Kestra triggers (`infrastructure/kestra/flows/`), then `make tags=windmill ansible` and `make tags=kestra ansible`.

## Running a container

`f/shared/docker_run` does what Kestra's `docker.Run` did: it pulls the image (every run), starts the container on the host's Docker, streams its logs into the step's logs and fails the step when the container exits with a non-zero code. It talks to the Docker API through `/var/run/docker.sock`, mounted in the workers (`compose/windmill/docker-compose.yml.j2`). As with Kestra, a job can therefore control the host's Docker.

| Argument | Default | Use |
|---|---|---|
| `image` | (required) | image to run |
| `entrypoint` | image's | replaces the entrypoint (list) |
| `command` | image's | arguments given to the entrypoint (list) |
| `env` | — | environment variables; booleans are passed as `true`/`false`, objects and lists as JSON, as Kestra did |
| `secret_env` | — | `{NAME: "f/secrets/X"}`, or `"f/secrets/X#a.b"` for a key of a JSON secret |
| `registry` | — | private registry of the image (user `nologin`) |
| `registry_password_secret` | — | variable holding the registry password (e.g. `f/secrets/SCW_SECRET`) |
| `shm_size` | `6g` | size of `/dev/shm` |
| `stdout_logs` | `true` | `false` keeps only stderr (for jobs logging every row) |

Secrets are read by the runner when the step starts: they never appear in the job's arguments (stored in the database and shown in the UI) nor in the logs. The container is named `windmill-<job id>`. Cancelling the step stops and removes it.

**Result of the step.** By default `{image, exit_code}`. A container can give its own result by printing on stdout a line `::windmill-result::<JSON>` (the last one wins, also read when `stdout_logs` is `false`); Windmill renders it, e.g. `{"html": "..."}` as HTML (Windmill's Markdown renders no tables) ([rich display rendering](https://www.windmill.dev/docs/core_concepts/rich_display_rendering)). As the last step of a flow, it is the result shown on the flow's run page. Used by `export_report_data` (link to the Google Sheet).

When the container fails, the step's error ends with the last 40 lines of its output (both streams, stdout included even with `stdout_logs: false`, since the pipeline logs its errors to stdout). They show in the step result and in the Mattermost alert. The full output is in the step's logs. Windmill moves the logs of long jobs to files in the `windmill-worker-logs` volume, which the server mounts to show them.

Jobs are stopped after `TIMEOUT` (`windmill_timeout_secs`, 6 h, `ansible/roles/windmill/defaults/main.yml`).

## Heavy steps on Scaleway Serverless Jobs

`f/shared/docker_run` runs the containers on the orchestrator, which has 6 cores and 32 GB for Windmill, Kestra and GlitchTip together. **Being tested, used by no flow yet:** `f/shared/scaleway_run` runs the same image on a machine of its own, for a step that needs more, on [Scaleway Serverless Jobs](https://www.scaleway.com/en/docs/serverless-jobs/): billed per second of run, up to 6 vCPU and 12 GB per run.

It takes the arguments of `docker_run` (`image`, `entrypoint`, `command`, `env`, `stdout_logs`), except `secret_env` in this first version, plus the size:

| Argument | Default | Use |
|---|---|---|
| `cpu` | `6000` | mvCPU (1000 = 1 vCPU) |
| `memory` | `12228` | MiB |
| `local_storage` | `4096` | disk of the container, MiB |
| `timeout_secs` | `21600` | Scaleway stops the run after it |
| `start_timeout_secs` | `1800` | the step fails, stopping the run, when Scaleway has not started it after it |

`cpu` and `memory` must be one of the sizes Scaleway offers (`GET https://api.scaleway.com/serverless-jobs/v1alpha1/regions/fr-par/jobs-resources`): 6000/12228 at most, then 4000/8192, 3000/6144, 2240/4096, 1120/2048... A run of another size, such as 4000/16384, stays `initialized` and never starts.

No `registry` argument: Scaleway pulls the image itself, from a registry of the organization (`namespace-barometre`). No `shm_size` either.

**What a run does.** The step, which runs on a default worker of the orchestrator:

1. reads the Scaleway key `f/secrets/SCW_SECRET`, already used to pull the images (no secret of its own);
2. creates a job definition `windmill-<job id>` in the project of the pipeline's jobs (the one of `job-mediatree`, or the `project_id` argument), with the image, the size, the command and the environment, then starts it;
3. reads the run's state every 10 s and prints the new lines of its logs, read from Cockpit (Loki API, found through the Cockpit API, labels `resource_type="serverless_job"` and `resource_id` = run id, same `X-Auth-Token` key). A `::windmill-result::<JSON>` line gives the step's result, as with `docker_run`;
4. deletes the definition at the end, and fails the step with the last 40 lines of the logs when the run is not `succeeded`. Cancelling the step stops the run and deletes the definition. A definition left behind (step killed) is deleted by hand.

Nothing is created in Scaleway by hand or kept between runs: the code stays in the image.

**Secrets.** This first version passes none: no `secret_env`, and no job uses it with secrets. `env` becomes the environment of the job definition, readable by anyone who can read the Serverless Jobs of the project while it exists. The flow `f/quotaclimat_dev/scaleway_job` passes a fake secret to see whether Scaleway keeps it once the definition is deleted; secrets will be discussed after that.

**Logs.** Cockpit receives the logs a few seconds late: the step prints them with that delay and reads them three more times (30 s) after the end of the run for the last lines. They also stay in Cockpit (Grafana, "Serverless Jobs logs") for 7 days. If Cockpit cannot be read, the step goes on without logs and says so once; its success only depends on the state of the run.

**Setup.** Nothing beyond the deployment of the flows: the key of `f/secrets/SCW_SECRET` needs, on the jobs project, `ServerlessJobsFullAccess` (without it the step fails with a 403) and `ObservabilityReadOnly` to read the Cockpit logs (without it the step runs without logs). Then run `f/quotaclimat_dev/scaleway_job` by hand. For now it is a first test: it passes only a fake secret, `FAKE_SECRET` (fixed value in the flow), in `env`; the container prints the CPUs and memory it sees and whether the secret reached it, then `check_leftovers` says whether the run and the fake secret are still readable through the Scaleway API once the definition is deleted (right after and 2 minutes later). Check also that the container's logs show in Windmill.

**Limits.** A step waits for the start of its machine and the pull of its image, usually under a minute. During an incident of Scaleway, runs can stay `validated` or `initialized` for hours: `start_timeout_secs` (30 min) then fails the step instead of holding a worker until Windmill's own limit (6 h), which kills it without deleting its definition. The `scaleway_run` step itself occupies a default worker slot while the run lasts, as `docker_run` does.

## dbt: one run at a time

Kestra's `concurrency` limit is an Enterprise feature in Windmill. The steps of `f/quotaclimat/dbt` carry the `dbt_serial` tag instead, and only one worker serves it (`windmill-worker-dbt`, `WORKER_TAGS=dbt_serial`, one worker): only one dbt container runs at a time, the others wait in the queue.

The tag is not `dbt`: that is the default tag of Windmill's dbt language, which the default workers also serve, so `dbt` steps ran on them too and several dbt could overlap. Every user may assign `dbt_serial` because the deploy adds it to the instance's assignable tags (see [Deployment](#deployment)).

The same pattern serves the heavy steps of `f/prise_de_parole` (flows deployed from the repository `quotaclimat/prise-de-parole`): tag `pdp_serial`, one worker, `windmill-worker-pdp`. They last for hours and would otherwise hold a default worker.

The queue is per step, not per run: for two runs A and B started together, the order can be A `dbt.sh`, B `dbt.sh`, A `curated.sh`, B `curated.sh`. Two dbt containers never overlap, which is what matters (they drop and rebuild the same tables).

Inputs of `f/quotaclimat/dbt` (default `false`, applied with `?? false`): `only_analytics` runs `dbt.sh analytics` and `full_refresh` runs `dbt.sh full-refresh`. By default the incremental models of `models/dashboards`, `models/homepage` and `emission_jour` recompute only the weeks since the Monday of the previous week (env `DBT_LOOKBACK_WEEKS`); `full_refresh` rebuilds them from the whole `keywords` table (about 35 minutes), as `dbt.sh` does by itself on the first day of each month. See [`kestra_flows.md`](kestra_flows.md#4-dbt_run_transformations-models).

Its first step sets `DBT_EXIT_ON_ERROR=true` and has `continue_on_error: true`: a failed `dbt run` marks the step as failed (after the other `dbt run`s), while `curated_and_metabase_docs` still runs and the calling flows go on, as before. Look at the step, not at the flow's status, to see a dbt failure.

## Secrets

The flows read the secrets as `f/secrets/<NAME>`, the names of the Kestra secrets. To add one:

1. add it to `.env.secrets` (and, empty, to `.env.secrets.dist`) and to `kestra_secrets` (or `kestra_secrets_dev`) in `ansible/playbook.yml`;
2. use it in the flow: `secret_env: {ENV_NAME: "f/secrets/<NAME>"}`;
3. `make tags=windmill ansible`.

Values are changed the same way (edit `.env.secrets`, deploy): a value edited in the UI is overwritten by the next deploy.

### Who can read the secrets

A flow started by hand runs as the person who starts it: its steps read `f/secrets/<NAME>` with that person's permissions. The folder `f/secrets` is therefore readable by `g/Devs` and `g/Operators` (read-only, `windmill_secrets_folder_perms`), on top of its creator (the owner of `WINDMILL_TOKEN`). Without it, a flow started by hand fails on its first secret with `Variable exists but you don't have access to it`, while the schedules, which run as the token owner, still pass. A member of either group can thus read every secret value, prod included. A user outside the groups of `windmill_secrets_folder_perms` cannot run a flow that reads a secret.

The task only adds the groups of `windmill_secrets_folder_perms` and keeps the other permissions of the folder: a group removed from the list keeps its access until it is removed in the UI (folder `secrets` → permissions).

## Failure alerts

`main_pipeline` (prod and dev) has a `failure_module`: when a step fails, `f/shared/mattermost_alert` posts the failed step, the error and a link to the run to each webhook of `MATTERMOST_WEBHOOK_URLS` (comma-separated). `metabase_sync` has `continue_on_error`: its failure sends no alert. To test the alert, run `f/quotaclimat_dev/main_pipeline` with `test_alert=true`: it calls `f/quotaclimat_dev/alert_test`, which always fails.

## Adding or changing a flow

1. Edit or add the files under `infrastructure/windmill/f/...`. A step that runs a job of the repository calls its
   script of `entrypoints/` (`cd /app && /app/entrypoints/<job>.sh`), which applies the Alembic migrations
   (`poetry run alembic upgrade head`) before the job, never `python -m` directly. For a new folder, add its `folder.meta.yaml` (with the same `owners`/`extra_perms` as the other folders) and its line in `wmill.yaml` (`includes`). Read inputs with their default (`(flow_input.x ?? <default>)`, see [Default inputs](#from-kestra-to-windmill)).
2. Check them: `npx windmill-cli@1.864.1 lint` from `infrastructure/windmill/` (same version as the server).
3. When a Python script or inline step changes its imports, regenerate its `.lock` with `wmill generate-metadata` against a Windmill instance (a local one is enough: `docker run` of the same image), and commit it. Without it, the CLI warns about stale metadata.
4. Open a PR: GitHub Actions lints it, and deploys it when it is merged on `main`. A new secret goes through Ansible first ([Secrets](#secrets)).

Keep the Kestra flow in sync while Kestra is kept for a rollback.

## Stop word

`f/quotaclimat/stop_word` has no Kestra copy. It is the first step of `main_pipeline` (before the extended perimeter, whatever `with_rrs`), so that the stop words it saves are removed from the transcripts by the same run. It runs `entrypoints/stop_word.sh` (migrations, then `quotaclimat/data_processing/mediatree/stop_word/main.py`) in the image `quotaclimat_base`, on the `barometre` database (secrets `POSTGRES_USER`, `POSTGRES_HOST`, `POSTGRES_PASSWORD`, `SENTRY_DSN`). Inputs: `number_of_previous_days` (default 30), `min_repetition` (default 15), `start_date` (end of the window, default now; `main_pipeline` passes its own). A failure stops `main_pipeline` and sends the alert. What the job does: [`stop_words.md`](stop_words.md).

## Mediatree bucket retention

`f/quotaclimat/mediatree_bucket_retention` has no Kestra copy. It runs `quotaclimat/data_ingestion/mediatree/bucket_videos/bucket_retention.py` (image `quotaclimat_base`) on the bucket `mediatree-videos-prod`, day folder by day folder (`output/<channel>/YYYY/MM/DD/`, UTC days):

- the files of a day older than `glacier_after_days` (default 90) are moved to the `GLACIER` storage class (copy of each file onto itself, metadata kept; a file already in `GLACIER` is skipped);
- a day older than `delete_after_days` (default 366) is deleted, every file of its folder.

"Older than" is strict and counted from the date of the folder, not from the upload of the files. Only `output/` is touched. Other inputs:

- `channels`: mediatree's folder names, comma-separated. Default: the TV channels (`arte,bfmtv,fr3-idf,france2,france24,france3,france5,franceinfotv,itele,lci,lcp,m6,novo19,tf1,tmc`, `france3` holding `fr3-idf` for a while); the radios (`europe1`, `france-culture`, `france-info`, `france-inter`, `rfi`, `rmc`, `rtl`, `sudradio`) are left alone. A new TV folder in the bucket is not processed until it is added to this default. Empty for every folder. The result lists the channels processed, those without folder and the folders left alone;
- `keep_everything_since` (default `2026-09-01`): the days from this date on are never touched, whatever their age. Temporary: to remove in a month or two (empty the default, or drop the input);
- `dry_run`: logs what would change. The result of the run gives the days, files and GB moved or deleted; a failed day is logged, the others go on, and the run fails at the end.

The advertising jobs no longer see a day in `GLACIER`: `list_available_part_starts` (`bucket_mediatree.py`) leaves its archives out, so manual corrections look for another occurrence and screenshots mark the occurrence `missing_source`.

It uses the same key as the `barometre` flows (`f/secrets/SCW_ACCESS`/`SCW_SECRET`), which must be allowed to delete objects in the bucket. The schedule `mediatree_bucket_retention_daily` runs it every day with the defaults: once the backlog is caught up, a run only handles the few days that crossed 90 or 366 days since the day before.

The first run on a bucket that was never cleaned is long (about 1.1 TB/h moved to `GLACIER`, measured on `franceinfotv`), close to the 6 h timeout of the jobs for every TV channel: catch it up by hand, a few channels per run (`channels`), after a `dry_run`, and check a channel with a new `dry_run` (nothing left to move or delete). The run can be restarted: the files already in `GLACIER` are skipped. A copy refused because its file is already in `GLACIER` (`InvalidObjectState`, likely a copy retried by boto3 after it went through) is counted as such, and a file gone between the listing and its copy (`NoSuchKey`) is skipped (`files_vanished` in the result): neither fails the run, any other error fails its day and the run. To pause the schedule, set `enabled: false` in its file and deploy.

## Advertising split by transcript

`f/advertising/s04_e03_split_ad_occs_by_transcript` has no Kestra copy and no schedule. It runs
`quotaclimat/data_ingestion/advertising/s04_consolidation/e03_split_ad_occs_by_transcript/run.py` (see its
README): it stores the transcript of each ad occurrence, read from the bucket `mediatree`, in
`advertising.occurrence_transcript`, groups the occurrences of each ad by their texts and writes a CSV report to the
bucket `advertising-detection` (`split_ad_occs_by_transcript/<run id>/`). With `split` in `steps`, it plans the
split of the mixed ads, written only with `apply` (`SPLIT_APPLY`): new ads with a video cut by ffmpeg, hence the
image `quotaclimat_with_media_tools`. Run `s03_classification` after a split written for real.

The inputs become the job's environment variables (`start_date` → `SPLIT_START_DATE`, `ad_ids` → `AD_IDS`...).
`image` (default `quotaclimat_with_media_tools:latest` of the production registry) can name a branch image of the dev registry;
the registry logged into is taken from the image (its first two path segments), with the key `f/secrets/SCW_SECRET`.
Like every entrypoint, `entrypoints/ad_s04e03_split_ad_occs_by_transcript.sh` applies the Alembic migrations
(`alembic upgrade head`) before the job: a branch image applies its own migrations to the production database, so
only run a branch whose migrations are ready for main (a later different revision on main would leave the database
on a head unknown to main). The key `f/secrets/SCW_ACCESS` must be allowed to read the bucket `mediatree`.

## SQL queries by hand

`f/shared/run_sql` runs a SQL query on the `barometre` database, without a personal access to it: a one-off correction, a `DROP` after a migration... It has no Kestra copy and no schedule. A recurring correction stays in the code. It is started from the UI, or by Claude through the Windmill MCP.

| Input | Use |
|---|---|
| `sql` | one or several statements separated by `;`, run in one transaction (all or nothing), unless the query has its own `BEGIN`/`COMMIT` |
| `context` | why the query is run, with a link (PR, conversation) |
| `environment` | `prod` (default) or `dev` |

1. **`request_approval`** shows the query and its context, then the flow waits, 24 hours at most, for someone to approve or refuse it on the run page. The owners of the folder can (`g/Admins` and `g/Devs`), the person who started the run included: requiring someone else, or a given group, is an [Enterprise feature](https://www.windmill.dev/docs/flows/flow_approval#permissions). The step does not return the approval URLs, which anyone able to read the run could open.
2. **`run_sql`** runs the query with the pipeline's user (`f/secrets/POSTGRES_USER`), so with every right it has, `DROP` and `TRUNCATE` included. It gives up after 1 minute waiting for a lock (a waiting `DROP` blocks every reader of the table) and after 1 hour per statement. A `BEGIN` without `COMMIT` is an error.

**Trace.** Each approved query has a text file in the private bucket `quotaclimat-sql-requests`, `<environment>/<YYYY>/<MM>/<date>_<user>_<run id>.txt`: who asked, who approved, link to the run, context, query, status and result (rows as CSV, the first 10,000 of each statement) or error. It is written before the query, which is not run if this fails, then again with the result. A file left at `STARTED` means that the job was killed: check the database. A request that was refused, or never approved, has no file, only its run in Windmill. The run page shows the first 100 rows.

The approval guards against mistakes, it is not a security barrier: a Dev can read the database password (see [Who can read the secrets](#who-can-read-the-secrets)) and run any command with `f/shared/docker_run`. A run started by Claude is recorded under the name of the person whose account the MCP uses, hence the "Launched by Claude" asked in `context`. A `SELECT` is loaded in the worker's memory (2 GB): put a `LIMIT` on a big table.

**Setup.** The bucket is created by hand in the Scaleway console, not by OpenTofu, before the first run: `quotaclimat-sql-requests`, region Paris (`fr-par`), private, in the project `barometre`, next to `mediatree-videos-prod`, where the key of the flow already writes. No new secret: the flow uses `f/secrets/SCW_ACCESS`/`SCW_SECRET`.

## Running a flow by hand

In the UI, open the flow, fill the inputs (defaults as in Kestra) and run it. A prod flow run by hand does real work on prod data: avoid the schedule times above. Test in this order after a deploy:

1. `f/quotaclimat_dev/alert_test`: fails, and the alert reaches Mattermost (through `main_pipeline` with `test_alert=true`);
2. `f/quotaclimat_dev/glitchtip_log_test`: its logs and error reach GlitchTip, filtered on its `run_id`;
3. a dev flow running a container, e.g. `f/rrs_dev/rrs_climate` with `run_clustering=false`;
4. `f/quotaclimat_dev/main_pipeline`;
5. `f/quotaclimat_dev/scaleway_job`: a container on Scaleway Serverless Jobs ([above](#heavy-steps-on-scaleway-serverless-jobs)).
