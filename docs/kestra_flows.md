# Kestra flows in detail

**Production runs on Windmill**, which runs a copy of these flows with the same steps (`infrastructure/windmill/`, see [`windmill_flows.md`](windmill_flows.md)): the Kestra triggers listed below are disabled (`disabled: true`) and run at the same times as Windmill schedules. Kestra stays deployed for a rollback.

This page explains, step by step, what each Kestra flow in `infrastructure/kestra/flows/` does, which code it runs and which technologies are involved. For the order in which the flows run, see the overview diagram in the root `README.md` ("Daily orchestration").

**Baromètre (OME).** The baromètre measures how much TV and radio airtime covers environmental topics. The data comes from Mediatree's speech-to-text transcripts. Each day, for every channel, the ingest step calls the Mediatree API once per program slot of the schedule grid. It stores the transcripts as 2-minute chunks in gzip parquet on Scaleway S3.

The keyword step then reads these chunks back and removes stop words such as ads and repeated phrases. It matches each chunk against the theme dictionaries (climate, biodiversity, resources and their sub-categories) and upserts the chunks that have at least one match into the `keywords` table, with their counts and their program. The chunks that mention the climate are screened for misinformation by a Mistral classifier. Each suspicious chunk is re-transcribed with Whisper and sent to Label Studio, where annotators confirm or reject it.

Finally, dbt combines the keywords, program metadata, Label Studio annotations and reference spreadsheets from Google Drive into the tables that Metabase shows. France runs every day ([`barometre`](#barometre)), and [`barometre-catchup`](#barometre-catchup) re-runs the last 7 days every night to fill gaps. The other countries go through the first two steps in [`barometre-i18n`](#barometre-i18n), and that flow then starts their misinformation jobs on Scaleway.

**Droit à l'info (RRS).** Droit à l'info tracks misinformation on three subjects — climate, insecurity/immigration and chemical pollution (`environmental_health`) — and groups the resulting cases into narratives. Its results go to the `rrs` database. It covers two TV perimeters:
- **The baromètre's French channels:** it reuses the baromètre's data.
- **The "extended perimeter":** 7 major channels (TF1, France 2, France 3 IDF, RTL, France 5, TMC, LCP). [`extended-perimeter`](#extended-perimeter) runs the same four baromètre steps on these channels, writing to a separate bucket, database and Label Studio project.

For each perimeter, the pipeline then works as follows:
- **Climate:** [`rrs-climate`](#rrs-climate) copies the climate chunks (`segments`) and the flagged, annotated chunks (`cases`) from the source database into `rrs`.
- **Insecurity:** the baromètre has no keywords for this subject, so [`rrs-insecurity`](#rrs-insecurity) detects it directly. It runs regex queries in DuckDB over the raw transcripts on S3, using the dictionary in `rrs.dictionary`. It then asks Mistral whether each matching segment contains misinformation, and stores only the "oui" answers as cases.
- **Chemical pollution:** [`rrs-pollution`](#rrs-pollution) re-filters the baromètre's already-detected climate/biodiversity keyword chunks down to the `environmental_health` dictionary, then fact-checks the matches with a RAG agent (Mistral) against a small corpus of expert-model source documents, instead of relying on the LLM's own knowledge of the subject.
- **Clustering, for every subject:** the cases of the day are grouped into narratives. Claude or Mistral proposes and merges the labels, and `mistral-embed` deduplicates them against the narratives still active.
- **Social media:** separately, [`pulsar-themes`](#pulsar-themes) fetches the themes and top posts from Pulsar every night. Mistral translates them and classifies the posts.

Both `rrs-insecurity` and `rrs-pollution` read the full `segments`/`cases` table for a subject/date window regardless of which perimeter (baromètre or extended) wrote each row, since nothing in those tables says which one did, so their misinformation-detection step always configures S3 credentials for **both** buckets (see their sections below).

[`main-pipeline`](#main-pipeline) chains the two projects every day. It runs the extended perimeter first, then the baromètre, and after each one it runs the four RRS subjects. At the end, it updates the Metabase questions whose SQL is versioned in `metabase/` ([`metabase-sync`](#metabase-sync)).

Each flow has its own diagram. Read it top to bottom: every horizontal lane is one Kestra task, in execution order. Inside a lane, the left side shows what the task reads, the middle shows the code it runs, and the right side shows what it writes. When a store written by one step is read by the next, it appears in both lanes (for example `S3: mediatree` at the end of step 1 and at the start of step 2).

| Flow | Namespace | File | Trigger |
|---|---|---|---|
| [`main-pipeline`](#main-pipeline) | `quotaclimat` | `main_quotaclimat_mainpipeline.yaml` | cron 01:10 and 12:30 |
| [`extended-perimeter`](#extended-perimeter) | `rrs` | `main_rrs_extendedperimeter.yaml` | `main-pipeline` step 1 |
| [`barometre`](#barometre) | `quotaclimat` | `main_quotaclimat_barometre.yaml` | `main-pipeline` step 6 |
| [`rrs-climate`](#rrs-climate) | `rrs` | `main_rrs_climate.yaml` | `main-pipeline` steps 2 and 7 |
| [`rrs-insecurity`](#rrs-insecurity) | `rrs` | `main_rrs_insecurity.yaml` | `main-pipeline` steps 3 and 8 |
| [`rrs-pollution`](#rrs-pollution) | `rrs` | `main_rrs_pollution.yaml` | `main-pipeline` steps 4 and 9 |
| [`rrs-purchase-power`](#rrs-purchase-power) | `rrs` | `main_rrs_purchasepower.yaml` | `main-pipeline` steps 5 and 10 |
| [`metabase-sync`](#metabase-sync) | `quotaclimat` | `main_quotaclimat_metabasesync.yaml` | `main-pipeline` step 11, or by hand |
| [`dbt`](#dbt) | `quotaclimat` | `main_quotaclimat_dbt.yaml` | step 4 of `barometre` and `barometre-catchup`, `dbt-analytics` |
| [`dbt-analytics`](#dbt-analytics) | `quotaclimat` | `main_quotaclimat_dbtanalytics.yaml` | by hand |
| [`export-report-data`](#export-report-data) | `quotaclimat` | `main_quotaclimat_exportreportdata.yaml` | by hand |
| [`barometre-catchup`](#barometre-catchup) | `quotaclimat` | `main_quotaclimat_barometrecatchup.yaml` | cron 03:00 |
| [`barometre-i18n`](#barometre-i18n) | `quotaclimat` | `main_quotaclimat_barometrei18n.yaml` | cron 04:07 |
| [`pulsar-themes`](#pulsar-themes) | `rrs` | `main_rrs_pulsarthemes.yml` | cron 00:30 |
| [`pipeline`](#corlab-pipeline) | `corlab` | `main_corlab_pipeline.yaml` | by hand (no schedule) |

All times are Europe/Paris. Dev flows are covered [at the end](#dev-flows).

## Where Kestra itself runs

Kestra is not a Scaleway managed service: it is deployed, along with [GlitchTip](https://glitchtip.com) (error tracking) and [Traefik](https://traefik.io) (reverse proxy, automatic TLS), on a single shared Scaleway **Elastic Metal** bare-metal server (`EM-A610R-NVMe`) provisioned by OpenTofu/Terragrunt and configured by Ansible. Unlike the flow targets above, the orchestrator has **no dev/prod split** at the infrastructure level — Kestra separates environments with namespaces (`quotaclimat` vs `quotaclimat-dev`, `rrs` vs `rrs-dev`) and GlitchTip with projects, both on the same host. Flow YAML files in `infrastructure/kestra/flows/` are uploaded to Kestra by the Ansible `kestra` role, which also provisions the Kestra secrets (`{{ secret('...') }}`) and KV entries the flows reference. See `infrastructure/Readme.md` ("Orchestrator deployment") for the deploy/update commands (`make tags=kestra ansible`) and the full resource inventory.

Interactive diagram: [`diagrams/infra-topology.html`](diagrams/infra-topology.html). It shows the Elastic Metal host (Traefik/Kestra/GlitchTip and the flow task containers Kestra spawns via `docker.sock`), the managed Postgres instance shared with `barometre` (`rdb-poc`), the separate RRS Postgres instance, the Container Registry, the Scaleway Serverless Jobs used outside the `docker.sock` path (RRS migrate/clustering/import, the i18n misinformation trigger), and the downstream data stores/APIs the flow containers reach.

## Shared building blocks

### How a task runs

Except for the subflow calls (`main-pipeline`, `dbt` calls), every task is an `io.kestra.plugin.docker.Run`: Kestra pulls an image (`pullPolicy: ALWAYS`, so the latest pushed tag is used) from the Scaleway Container Registry and runs one entry point with environment variables. Credentials come from Kestra secrets (`{{ secret('...') }}`). Tasks in a flow run one after the other, and a failing task fails the flow.

| Image | Built from | Used by |
|---|---|---|
| `namespace-barometre/quotaclimat_base:latest` | this repo (`Dockerfile`) | ingest, keyword detection, dbt in `barometre*` and `extended-perimeter` |
| `misinformation/label-misinformation:latest` | [`dataforgoodfr/climateguard`](https://github.com/dataforgoodfr/climateguard) (`jobs/label_misinformation`) | `detect_misinformation` in `barometre`, `barometre-catchup`, `barometre-i18n`, `extended-perimeter` |
| `rrs-prod/rrs-base:prod` | this repo (`rrs/Dockerfile`) | every task of `rrs-climate`, `rrs-insecurity`, `rrs-pollution` and `rrs-purchase-power` |
| `rrs-prod/rrs-pulsar:prod` | this repo (`rrs/Dockerfile.pulsar`) | `pulsar-themes` |

### Date window

`barometre`, `barometre-catchup`, `barometre-i18n` and `extended-perimeter` take `days_back` and an optional `start_date`. Kestra converts `start_date` (or `now()` when it is empty) to an epoch in `START_DATE`, and passes `days_back` as `NUMBER_OF_PREVIOUS_DAYS`. The Python jobs process the `days_back` days before `START_DATE`. Because Kestra always sets `START_DATE`, the fallback in `api_import.py` that looks for gaps in the `keywords` table is never used by these flows.

The RRS flows (`rrs-climate`, `rrs-insecurity`, `rrs-pollution`, `rrs-purchase-power`, `pulsar-themes`) take `start_date`/`end_date` as `YYYY-MM-DD` strings, both inclusive (a flow adds a day to `END_DATE` for the scripts whose end is exclusive: `import_segments`, `import_cases`, `filter_keywords`), and `days_back`. When nothing is set, each script picks its own window (described per step below).

### Technologies

| Technology | Role |
|---|---|
| [Kestra](https://kestra.io) | Scheduling, ordering, retries of the steps and secrets |
| Docker + Scaleway Container Registry | One image per code base; each task is a container run |
| [Mediatree](https://keywords.mediatree.fr) API | Source of TV/radio speech-to-text transcripts (`/api/subtitle`, `/api/v2/subtitle`) and audio export (`/api/export/single`) |
| Scaleway Object Storage (S3) | Raw transcripts as gzip parquet (`mediatree`, `mediatree-extended-perimeter-<env>`) and misinformation candidates (`climateguard`, `misinformation-extended-perimeter-<env>`) |
| PostgreSQL (Scaleway managed) | `barometre` (OME data), `extended-perimeter`, `rrs`, `labelstudio` databases |
| `aiohttp` + `asyncio` | Parallel Mediatree API calls (`API_TO_S3_CONCURRENCY=10`) |
| Ray + Modin | Parallel pandas for the ingest and keyword steps (`MODIN_ENGINE`, `MODIN_CPUS`, `MODIN_MEMORY`) |
| Regex, spaCy | Keyword matching on transcripts (regex for French, spaCy lemmas plus exact forms for other languages) |
| SQLAlchemy + Alembic | ORM, upserts and schema migrations of the `barometre`/`extended-perimeter` DBs |
| OpenAI API | Whisper re-transcription (in `label-misinformation`), and the fine-tuned `gpt-4o-mini` misinformation classifier in `extended-perimeter` |
| Label Studio | Human annotation of flagged transcripts; its Postgres DB is read back into `barometre` |
| Google Drive + Sheets API | Reference spreadsheets downloaded as dbt seeds |
| dbt | SQL models for Metabase (`public`, `analytics`, `dashboards`, `advertising` schemas) |
| DuckDB | RRS: attaches Postgres sources and reads S3 parquet (`httpfs`) |
| `psycopg` | RRS: Postgres reads and writes |
| Mistral API | RRS: insecurity misinformation classification, pollution RAG fact-checking agent, embeddings, Pulsar translation and post classification |
| Anthropic API | RRS: Claude Haiku 4.5 for narrative clustering |
| RAG (expert-model index) | RRS pollution: PDF source documents chunked and embedded (Mistral/e5/bge-m3) into a cosine-search index on S3, queried by the fact-checking agent as a tool call |
| Pulsar TRAC API | Social media themes, topics and posts (GraphQL) |
| Sentry SDK / [GlitchTip](https://glitchtip.com) | Error, cron and log monitoring of the Python jobs. GlitchTip, hosted on the orchestrator, is Sentry-compatible: the jobs only need `SENTRY_DSN` (Kestra secret) to point at it. `SENTRY_LOGGING=true` also sends the logs. `quotaclimat/utils/sentry.py` tags events and logs with `country` (from `COUNTRY`), `service` (from `SERVICE_NAME`, else the entry script name) and sets `environment` from `ENV` |

## main-pipeline

![main-pipeline](images/flows/main-pipeline.png)

Interactive version: [`diagrams/flows/main-pipeline.html`](diagrams/flows/main-pipeline.html).

The orchestrator of the daily chain. It runs no code of its own: each task is an `io.kestra.plugin.core.flow.Subflow` with `wait: true` and `transmitFailed: true`, so a step only starts when the previous one has succeeded, and a failure stops the run and marks `main-pipeline` as failed. The exception is the last step, `metabase_sync` (`allowFailure: true`): its failure only marks the run as WARNING.

| Input | Default | Effect |
|---|---|---|
| `with_rrs` | `true` | `false` skips steps 1-5 and 7-10 (`runIf`), so only `barometre` and `metabase-sync` run |
| `days_back` | `1` | Passed to `extended-perimeter` and `barometre`; sets the start of the RRS window |
| `start_date` | today | Passed to `extended-perimeter` and `barometre` as `YYYY-MM-DD`; end of the RRS window |

Steps:
1. `extended_perimeter`: [`extended-perimeter`](#extended-perimeter) with `days_back`, `start_date`.
2. `rrs_climate_extended`: [`rrs-climate`](#rrs-climate) with the RRS window (see below), `source=extended`, `run_clustering=false`.
3. `rrs_insecurity_extended`: [`rrs-insecurity`](#rrs-insecurity) with the RRS window, `source=extended`, `run_clustering=false`.
4. `rrs_pollution_extended`: [`rrs-pollution`](#rrs-pollution) with the RRS window, `source=extended`, `run_detect_misinformation_rag=false`, `run_clustering=false`.
5. `rrs_purchase_power_extended`: [`rrs-purchase-power`](#rrs-purchase-power) with the RRS window, `source=extended`, `run_clustering=false`.
6. `barometre`: [`barometre`](#barometre) with `days_back`, `start_date`.
7. `rrs_climate`: [`rrs-climate`](#rrs-climate) with the RRS window and its defaults (`source=barometre`, clustering on).
8. `rrs_insecurity`: [`rrs-insecurity`](#rrs-insecurity) with the RRS window and its defaults (`source=barometre`, clustering on).
9. `rrs_pollution`: [`rrs-pollution`](#rrs-pollution) with the RRS window and its defaults (`source=barometre`, RAG fact-checking and clustering on).
10. `rrs_purchase_power`: [`rrs-purchase-power`](#rrs-purchase-power) with the RRS window and its defaults (`source=barometre`, clustering on).
11. `metabase_sync`: [`metabase-sync`](#metabase-sync) with `apply=true`, `force=true`, last so that the tables its queries read are all built.

### Failure alert

When a step fails, the flow-level `errors:` block posts a message to Mattermost (not for `metabase_sync`, whose `allowFailure: true` ends the run as WARNING). It is a `ForEach` over the comma-separated URLs of the `MATTERMOST_WEBHOOK_URLS` secret (incoming webhooks, one per channel), with `concurrencyLimit: 0` so that a failing webhook does not block the others. Each iteration POSTs a JSON message (`io.kestra.plugin.core.http.Request`: the notifications plugin is not bundled in the Kestra image) naming the first failed task and links to the execution of the failed subflow in the Kestra UI (`kestra.url`, set in the Kestra compose config, plus the `namespace/flowId` of the step from the flow's `subflows` variable, to update when a step is added). See `infrastructure/Readme.md`, "Failure alerts (Mattermost)". It can be tested end to end in dev (see the dev twins below).

The RRS window: every RRS subflow receives `start_date` = `start_date` (or today) minus `days_back` and `end_date` = `start_date` (or today), inclusive, the same days as `extended-perimeter` and `barometre`. Without these explicit dates `import_segments` resumed from the latest segment in the `rrs` DB while `import_cases` read every case of `task_global_completion`, so a run over several days failed on the `cases` → `segments` foreign key.

## barometre

![barometre](images/flows/barometre.png)

Interactive version: [`diagrams/flows/barometre.html`](diagrams/flows/barometre.html).

The main OME pipeline for France (`COUNTRY=fra`): it fetches yesterday's TV/radio transcripts, finds environmental keywords, screens the matching chunks for misinformation and rebuilds the dbt models used by Metabase. Inputs: `days_back` (default 1), `start_date` (default now), `api_data_overwrite` and `label_misinformation_overwrite` (booleans, both true by default, so the scheduled runs keep overwriting), `keywords_occurrences` (boolean, false by default, see step 2).

### 1. `ingest_data_to_s3`: Mediatree API to S3

- **Runs:** `quotaclimat/data_processing/mediatree/s3/api_to_s3.py` in `quotaclimat_base`.
- **What happens:** for each day of the window and each French channel, the job takes the program grid (`program_metadata`), calls the Mediatree subtitle API once per program slot (`type_sub=s2t`, up to 10 requests in parallel with `aiohttp`) and turns the responses into a dataframe of 2-minute transcript chunks. Each channel/day is written as gzip parquet to the `mediatree` bucket under `year=/month=/day=/channel=` (France has no `country=` prefix, for legacy reasons). `API_DATA_OVERWRITE=1` (input `api_data_overwrite`, default true) makes the job fetch again and overwrite a channel/day that already exists, because the Mediatree API is not always stable from one call to the next; the variable is empty, not `0`, when the input is off, since the job tests `bool(env)`. A Ray runtime and a health-check server are started alongside.
- **Technologies:** Mediatree API, `aiohttp`, Ray + Modin, pandas/pyarrow parquet, `boto3` to Scaleway S3, Sentry cron monitor `api-to-s3`. The task sets `SENTRY_DSN`, `SENTRY_LOGGING=true` and `SERVICE_NAME=api-to-s3`, so its logs and errors reach GlitchTip tagged with the service and the country.
- **Reads:** Mediatree API (`MEDIATREE_USER`/`MEDIATREE_PASSWORD`). **Writes:** S3 `mediatree`.

### 2. `detect_keywords`: S3 to the `keywords` table

- **Runs:** `entrypoints/detect_keywords.sh` in `quotaclimat_base`, which runs `alembic upgrade head` and then `quotaclimat/data_processing/mediatree/api_import.py` (which also loads the program grid into `program_metadata`, built from `i8n/<country>/channel_program.py` by `quotaclimat/data_processing/mediatree/program_metadata.py`).
- **What happens:** for each day and channel, the parquet folder is read back from S3 and every chunk is matched against the keyword dictionary (climate, biodiversity, resources and their sub-categories). Validated stop words (ads and repeated phrases from the `stop_word` table) are removed from the text first. Each match gets a timestamp, and counts are computed per 20-second window, with and without "high risk false positive" keywords. Chunks without any theme are dropped. Rows are mapped to their program, given a hash id and upserted into `keywords` (`BATCH_SIZE=5000`). The number of rows read per channel/day is logged in `time_monitored`.
- **Technologies:** Alembic, Ray + Modin (`MODIN_ENGINE=ray`), regex keyword matching, SQLAlchemy upserts. The task sets `SERVICE_NAME=detect-keywords`; only `api_import.py` initialises Sentry, so the migration step before it sends nothing to GlitchTip. Ray uses all the CPUs of the host (`ray.init()` without `num_cpus`); `MODIN_CPUS=8` sets the number of partitions of the Modin dataframes, so the number of rows processed in parallel. `logLevel: WARN` keeps the per-row logs out of the Kestra UI.
- **Keyword occurrences:** with `KEYWORDS_OCCURRENCES=true` (input `keywords_occurrences`, default false), the job also writes every keyword occurrence of the raw transcript (repetitions included, each with its own timestamp, `is_in_stop_word` computed with every stop word, the ad detection ones included) to `barometre.keywords_occurrences`, read by dbt for the provisional and nominal methods; the stop words of the ad detection (`source = 'ad_detection'`) are never removed from `keywords`. A failure there is logged and never stops the write of `keywords`. See the root README, "Keyword occurrences".
- **Reads:** S3 `mediatree`, `barometre.stop_word`, program metadata. **Writes:** `barometre.keywords`, `barometre.time_monitored`, `barometre.keywords_occurrences` (with `keywords_occurrences`).

### 3. `detect_misinformation`: LLM screening

- **Runs:** `python /app/main.py` in the `label-misinformation` image, built from the [climateguard](https://github.com/dataforgoodfr/climateguard) repo (code not in this repo).
- **What happens:** the job reads the chunks with climate keywords from `barometre.keywords` (with the read-only user) over `days_back + 1` days, and asks Mistral (`LLM_PROVIDER=mistral`, `MODEL_NAME=mistral-small-2603`) for a binary misinformation verdict with a short reasoning. The chunks of a channel are sent concurrently, at most `LLM_CONCURRENCY=10` requests at a time; a failing chunk gets score 0 and is dropped. `MIN_MISINFORMATION_SCORE` does not apply to this prompt. Chunks classified as misinformation get their audio fetched from Mediatree (`/api/export/single`) and re-transcribed with Whisper, then are saved to the `climateguard` bucket (`label-misinformation-input/`). The job then calls Label Studio's storage sync, so they appear as tasks in project 6 (S3 storage id 4) for annotators. `LABEL_MISINFORMATION_OVERWRITE=1` (input `label_misinformation_overwrite`, default true) reprocesses the window.
- **Technologies:** Mistral API (`mistral-small-2603`), OpenAI API (Whisper), Scaleway S3, Label Studio API. The task passes `SENTRY_DSN`, `SENTRY_LOGGING` and `SERVICE_NAME=detect-misinformation`, but the external image decides whether it uses them.
- **Reads:** `barometre.keywords`, Mediatree export API. **Writes:** S3 `climateguard`, Label Studio project 6.

### 4. `dbt_run_transformations`: models

- **Runs:** the [`dbt`](#dbt) subflow, so that two dbt runs never overlap. Its first task (`dbt_run_transformations`) runs `entrypoints/dbt.sh` in `quotaclimat_base`, its second one `curated_and_metabase_docs` (below).
- **What happens**, in order:
  1. `quotaclimat.data_ingestion.labelstudio.ingest_labelstudio` copies Label Studio tasks and annotations from the `labelstudio` DB into `barometre` (`labelstudio_task_aggregate`, `labelstudio_task_completion_aggregate`).
  2. `quotaclimat.data_ingestion.external_sources.download_external_sources` downloads the reference spreadsheets listed in `my_dbt_project/external_sources.yml` from the Drive folder in `EXTERNAL_SOURCES_DRIVE_FOLDER`, using the service account in `GOOGLE_SHEETS_SERVICE_ACCOUNT_JSON`. Spreadsheets readable without credentials are refused. Then `dbt seed` and `dbt test` load and check them.
  3. `dbt run` builds the core models. The analytics tables and the advertising models are excluded here. The incremental models of `models/dashboards` and `models/homepage` recompute only the last `DBT_LOOKBACK_WEEKS` weeks (1 by default: from the Monday of the previous week, `macros/incremental_window.sql`) and replace the rows of those weeks; with `--full-refresh` (input `full_refresh`, or automatically on the first day of each month) they are rebuilt from the whole `keywords` table, about 35 minutes. Rebuild in full after a replay of old days beyond the window, a change of the program grid or of a model.
  4. `dbt run --target analytics` builds `task_global_completion` and `environmental_shares_with_desinfo_counts`.
  5. A last `dbt run` builds the advertising models, `cas_de_mesinformation` and `publicites`, which read the analytics tables.

  A failed `dbt run` does not stop the script: the next ones still run (the models depending on the failed one are skipped by dbt). With `DBT_EXIT_ON_ERROR=true`, set by this flow, the script ends with exit code 1 and names the failed `dbt run` (`ERROR: dbt run failed for: ...`); the task has `allowFailure: true`, so `curated_and_metabase_docs` still runs and the calling flows go on, the execution ending in WARNING. The other flows that run `dbt.sh` (extended perimeter, Corlab, dev) don't set it and keep the exit code of the last `dbt run`. The failed tests of the reference seeds (data of the Google Sheets) do not count.
- **Technologies:** dbt (Postgres adapter), Google Drive and Sheets APIs, SQLAlchemy.
- **Reads:** `labelstudio` DB, Google Sheets, `barometre`. **Writes:** `barometre` schemas `public`, `analytics`, `dashboards`, `advertising`.

#### `curated_and_metabase_docs` (second task of the `dbt` subflow): clean tables and their documentation in Metabase

- **Runs:** `entrypoints/curated.sh` in `quotaclimat_base`, with `allowFailure: true`: a failure leaves the execution in WARNING without stopping the main pipeline.
- **What happens:** `dbt run --select path:models/curated` builds the `curated` schema (clean tables for the teams and their Claude through the Metabase MCP, see `my_dbt_project/models/curated/`), `dbt test` checks them, then `quotaclimat.metabase.sync_curated` pushes their dbt documentation (names shown, descriptions, units, semantic types, foreign keys) to the Metabase databases of `METABASE_CURATED_DATABASES`, after a sync of the database schema when a table or a column is new.
- **Technologies:** dbt, Metabase API (`METABASE_URL`, `METABASE_API_KEY`).
- **Reads:** `barometre` schemas `analytics`, `public`. **Writes:** `barometre` schema `curated`, Metabase table metadata.

## metabase-sync

Updates the Metabase questions listed in the manifests `metabase/*/questions.yml` with the SQL queries versioned next to them (see [`metabase/README.md`](../metabase/README.md)). One `io.kestra.plugin.docker.Run` task: `python -m quotaclimat.metabase.sync_questions` in the `quotaclimat_base` image, with the secrets `METABASE_URL` and `METABASE_API_KEY`.

| Input | Default | Effect |
|---|---|---|
| `apply` | `true` | `false` only logs what would change in each question |
| `force` | `true` | Also overwrites the questions whose SQL was edited in Metabase; `false` leaves them as they are and fails the run |

A question whose SQL was edited in Metabase since its last synchronization is overwritten by the versioned SQL (with `force=false`, it is left as it is and the run fails); the difference is in the logs, to report the change in the query file if it was wanted. A table of a field filter that Metabase does not know yet (just built or moved by dbt) makes it ask Metabase to synchronize the database schema, and wait up to 5 minutes.

## dbt

Runs the dbt models of the `barometre` database, then the `curated` schema: [`barometre`](#barometre) step 4, described there. Two `io.kestra.plugin.docker.Run` tasks (`dbt_run_transformations`, then `curated_and_metabase_docs`), called as a subflow by `barometre`, `barometre-catchup` and `dbt-analytics`. Two dbt runs drop and rebuild the same tables, so they must not overlap: Kestra's `concurrency` only counts the executions of one flow, hence this shared flow with `concurrency.limit: 1`. A second run waits in the queue (`behavior: QUEUE`) until the first one ends, and the flow that called it waits with it.

| Input | Default | Effect |
|---|---|---|
| `only_analytics` | `false` | `true` runs `dbt.sh analytics`: the models of `models/dashboards` and `models/homepage` (the long part, computed from the whole `keywords` table) are left out and keep their last build |
| `full_refresh` | `false` | `true` runs `dbt.sh full-refresh`: the incremental models of `models/dashboards`, `models/homepage` and `emission_jour` are rebuilt from the whole `keywords` table instead of the last weeks (`dbt.sh` also does it on the first day of each month) |

## dbt-analytics

Quick rebuild, by hand, of the tables read by the Metabase questions, for instance after a change of an analytics or advertising model, or of a reference Google Sheet. Two subflows:

1. `dbt_analytics`: [`dbt`](#dbt) with `only_analytics=true`. Same steps as a full run (Label Studio ingestion, seeds, analytics and advertising models, then the `curated` schema and its documentation in Metabase), without the dashboards and homepage models. `emission_jour` is incremental (the window of the dashboards models and the days whose cases changed, see `my_dbt_project/README.md`), in this flow as in a full run, and rebuilt in full with `full_refresh`.
2. `metabase_sync`: [`metabase-sync`](#metabase-sync) with `apply=true`, `force=true`; its failure only marks the run as WARNING.

It runs the `quotaclimat_base:latest` image, so the code must be merged and deployed first. Started during a `barometre` or `barometre-catchup` dbt run, its dbt step waits for the end of that run.

## export-report-data

Exports the data of a report to Google Sheets, by hand: runs the SQL queries `<tab>_sheet.sql` of the report folder `decisions/rapports/<AAAA-MM>-<sujet>/queries/` and writes each one to the tab `<tab>` of the Google Sheet named like the report (the other queries are not exported). No configuration file: naming conventions and procedure, in French, in [`decisions/rapports/export_report_data.md`](../decisions/rapports/export_report_data.md). One `io.kestra.plugin.docker.Run` task: `python -m quotaclimat.reports.export_report_data` in the `quotaclimat_base` image, so the report's queries must be merged to `main` first. Windmill copy: `f/quotaclimat/export_report_data`. (No diagram yet.)

| Input | Default | Effect |
|---|---|---|
| `report` | (required) | Folder of the report in `decisions/rapports/`, chosen in a dropdown (`SELECT` in Kestra, `enum` in Windmill) listing the reports having `_sheet` queries: a new report is added to both copies, `test_flows_offer_every_report_in_their_dropdown` fails otherwise. Passed to the job in `REPORT_ID` (never in the command line), which checks it again |
| `apply` | `true` | `false` (`--check`) runs the queries and checks the spreadsheets without writing anything |

- **What happens:** the job finds the spreadsheet named like the report in the folder `Rapports` (`REPORTS_DRIVE_FOLDER_NAME` to change it) of the shared Drive folder `EXTERNAL_SOURCES_DRIVE_FOLDER` (the folder of the reference data, `my_dbt_project/external_sources.yml`), and refuses it when it is readable without credentials (`ensure_not_public`, `quotaclimat/utils/google_sheets.py`, shared with the dbt reference data import). Then it runs the `_sheet` queries, each in a read-only transaction through a server-side cursor (a single `SELECT` per file, checked before), and replaces all its tabs in one `spreadsheets.batchUpdate` (all or nothing): values cleared then written from row 1, headers included, only in the columns of the result (8 columns: `A:H`; a chart or notes on their right stay as they are), formats and charts kept, missing tabs created. Charts are never edited: a chart whose range is open-ended (`A1:E`) follows the number of rows. The tab `_export` gets the date of the export (Europe/Paris), the report, the pipeline version and the row count of each tab. A failing query leaves the spreadsheet untouched and fails the run. In Windmill, a successful run's result is an HTML link to the spreadsheet (opened in a new tab) with the row count of each tab (`::windmill-result::` line read by `f/shared/docker_run`, see `docs/windmill_flows.md`); Kestra only shows the logs.
- **Logs:** only names (report, spreadsheet, tab, query file) and row counts. The results are unpublished monitoring data: no row is logged, errors are reduced to their type, SQLSTATE or HTTP status (Postgres and Google error messages can quote values), and Sentry is not initialized.
- **Technologies:** Postgres (`psycopg2`), Google Drive and Sheets APIs with the editor service account `GOOGLE_SHEETS_EDITOR_SERVICE_ACCOUNT_JSON`, shared as editor on the folder `Rapports` only.
- **Reads:** `barometre` (any table its queries read), as `rrs-read-prod` (secrets `RRS_BAROMETRE_READ_USER`, `RRS_BAROMETRE_READ_PASSWORD`, `readonly` privilege). **Writes:** the tabs of the report's Google Sheets.

## extended-perimeter

![extended-perimeter](images/flows/extended-perimeter.png)

Interactive version: [`diagrams/flows/extended-perimeter.html`](diagrams/flows/extended-perimeter.html).

The same four steps and the same code as [`barometre`](#barometre), run for the "Droit à l'info" extended perimeter: the 7 channels of `EXTENDED_FRANCE` (`tf1`, `france2`, `fr3-idf`, `rtl`, `france5`, `tmc`, `lcp`, with their own program grid), with `COUNTRY=ext-fra`. Inputs: `days_back` (default 1), `start_date` (default now). Differences from `barometre`:

| Step | Difference |
|---|---|
| `ingest_data_to_s3` | Bucket `mediatree-extended-perimeter-prod`, written with `RRS_SCW_ACCESS`/`RRS_SCW_SECRET`. No `API_DATA_OVERWRITE`, so channel/days already on S3 are skipped. Since `ext-fra` is not the legacy France code, objects get a `country=france/` prefix. |
| `detect_keywords` | Writes to the `extended-perimeter` DB on the RRS Postgres instance (port 18492) with the admin user `RRS_PG_ADMIN_USER`, because `alembic upgrade head` needs DDL rights. Rows keep `country=france`, so the DB has the same content shape as `barometre`. |
| `detect_misinformation` | `misinformation-extended-perimeter-prod` bucket, Label Studio project 24 (S3 storage id 18), looks back `days_back` days (not `+1`). |
| `dbt_run_transformations` | `EXTENDED_PERIMETER=true`: Label Studio ingestion only keeps project 24 (`configs.py`), and dbt grants `select` only to `rrs-read-prod`. No `EXTERNAL_SOURCES_DRIVE_FOLDER`, so the Google Sheets download is skipped. |
| `curated_and_metabase_docs` | Not run: the `curated` schema is only built on `barometre`. |

## corlab-pipeline

(No diagram yet.)

The same four steps and the same code as [`barometre`](#barometre), run for the Corlab radios: the 11 channels of `CORLAB` (`radio-kreiz-breizh`, `radio-laser`, `radio-parole-de-vie`, `radio-tregor-goelo`, `timbrefm`, `transistoch`, `euradio`, `jadefm`, `jetfm`, `fidelite`, `radio-campus-angers`, with their own program grid), with `COUNTRY=clb` and `CORLAB_PERIMETER=true`, in the Postgres database deployed by `corlab/` (database `barometre`, port 6436, redirected by the firewall to the 5432 of the server). Windmill: `f/corlab/pipeline`. No schedule: run it by hand. Inputs: `days_back` (default 1), `start_date` (default now), and `label_studio_project` (default 25) / `label_studio_project_id` (default 19), the Corlab Label Studio project and its Cloud Storage, and `api_data_overwrite` / `label_misinformation_overwrite` (both default true, as in `barometre`). A failed step posts to Mattermost (`errors:` block, `failure_module` in Windmill). Differences from `barometre`:

| Step | Difference |
|---|---|
| `ingest_data_to_s3` | Bucket `mediatree-corlab-prod`, written with `CORLAB_SCW_ACCESS`/`CORLAB_SCW_SECRET`. Objects get a `country=corlab/` prefix. |
| `detect_keywords` | Writes to the Corlab Postgres (`CORLAB_PG_HOST`, port 6436) with `CORLAB_PG_USER`, the owner of the database, because `alembic upgrade head` needs DDL rights. `CORLAB_PERIMETER=true` loads only the Corlab program grid into `program_metadata`. |
| `detect_misinformation` | `misinformation-corlab-prod` bucket, Mistral (`mistral-small-2603`, `MISTRAL_API_KEY`) as in `barometre`, reads the Label Studio database with the same read user, looks back `days_back` days (not `+1`). |
| `dbt_run_transformations` | `CORLAB_PERIMETER=true`: Label Studio ingestion reads only the Corlab project (id 25, `db_config_corlab_perimeter`; the other countries' annotations stay out). It reads the Label Studio database of the orchestrator with the read-only user (`LABELSTUDIO_INGESTION_POSTGRES_USER/PASSWORD` = `POSTGRES_USER_READ`/`POSTGRES_PASSWORD_READ`, `LABELSTUDIO_POSTGRES_HOST` = `POSTGRES_HOST`, port 22737) and writes to the Corlab Postgres. dbt grants `select` to the prod roles (`rrs-read-dev`, `rrs-read-prod`, `climateguard-reader-user`, `metabase-analytics-prod`). No `EXTERNAL_SOURCES_DRIVE_FOLDER`, so the Google Sheets download is skipped. |
| `curated_and_metabase_docs` | Not run. |

## rrs-climate

![rrs-climate](images/flows/rrs-climate.png)

Interactive version: [`diagrams/flows/rrs-climate.html`](diagrams/flows/rrs-climate.html).

Copies the climate chunks and the misinformation cases of a source DB into the RRS (Risk Response System) database, then groups the cases into narratives. All three tasks run in `rrs-base`.

| Input | Default | Effect |
|---|---|---|
| `source` | `barometre` | `barometre`: OME DB (port 22737), bucket `mediatree`, `SOURCE_COUNTRY_CODE=fra`, Label Studio project 6 / tab 121. `extended`: `extended-perimeter` DB on the RRS host (port 18492), bucket `mediatree-extended-perimeter-prod`, `ext-fra`, project 24 / tab 139. Both are read with the `RRS_BAROMETRE_READ_*` user. |
| `start_date`, `end_date` | empty | Explicit window for all steps, both inclusive (the flow adds a day to `END_DATE` for `import_segments` and `import_cases`, whose end is exclusive) |
| `days_back` | empty | Window for clustering only |
| `run_clustering` | `true` | `false` skips step 3 |

### 1. `import_segments`: climate chunks to `rrs.segments`

- **Runs:** `python -m rrs.keyword_detection.import_segments`.
- **What happens:** DuckDB attaches the source Postgres DB read-only and selects the `keywords` rows with `number_of_keywords_climat > 0` and `country='france'`. Without a `start_date`, the window starts at the latest `segments.start` already in the RRS DB and ends now. Each row becomes a segment with subject `climate`, its keywords, its S3 folder URI and a Mediatree link. DuckDB then attaches the RRS DB and upserts into `segments` on `(segment_id, subject_id)`.
- **Technologies:** DuckDB `postgres` extension, `psycopg`.

### 2. `import_cases`: flagged chunks to `rrs.cases`

- **Runs:** `python -m rrs.keyword_detection.import_cases`.
- **What happens:** reads `analytics.task_global_completion` in the source DB (the dbt model built from the Label Studio tasks and annotations; each task carries the `label-misinformation` model result) for the channels of the source perimeter. Without dates, the window runs from the latest case to the latest segment in the RRS DB. Each task becomes a case with the model score and reason, the Whisper transcript, the labelling status and the human verdict (`mesinfo_choice`), plus a Label Studio link built from `LABEL_STUDIO_PROJECT`/`LABEL_STUDIO_TAB_ID`. Rows are upserted into `cases`. A case whose segment is not in `segments` for the `climate` subject is skipped with a warning in the logs. `label-misinformation` and `import_segments` both keep only the chunks with a climate keyword, but a task can still point to a missing segment: tasks of the extended perimeter created before this filter was aligned, or a chunk whose climate keywords disappeared when it was reprocessed.
- **Technologies:** DuckDB `postgres` extension, `psycopg`.

### 3. `clustering`: narratives (only when `run_clustering`)

- **Runs:** `python -m rrs.clustering.main` with `SUBJECT=climate`.
- **What happens:** without dates, it finds the days that have cases without a cluster assignment (after the latest clustered day) and processes them one by one:
  - Step 0 drops cases that are not really about the subject.
  - The text is split into sentence windows with spaCy `fr_core_news_sm` (`WINDOW_SIZE=3`, `OVERLAP_TOKENS=30`).
  - Step 1: the LLM proposes narrative labels per case.
  - Step 2: the labels are merged in tournament rounds (`MERGE_BATCH_SIZE=30`, `MERGE_MAX_ROUNDS=5`), with a cluster count target between `MIN_CLUSTERS` and `MAX_CLUSTERS`.
  - Step 2b-2d: the merged labels are compared with the clusters still active in the DB (used in the last `EXPIRY_DAYS=30` days), using `mistral-embed` similarity. Below 0.4 a label is kept, above 0.85 it is dropped, and in between Claude decides.
  - Step 3: every case is classified against the new and active labels.
  - New clusters and the assignments are written to `clusters` and `case_to_clusters`.
- **Technologies:** spaCy, Anthropic API (`PROVIDER=anthropic`, Claude Haiku 4.5), Mistral embeddings (`EMBEDDING_BACKEND=mistral`), `asyncio` (`MAX_CONCURRENT_REQUESTS=5`).

Clustering selects cases by subject, not by source. With `run_clustering=false`, the extended cases are not clustered in the extended run, but the next `source=barometre` run picks up every unclustered day in `rrs.cases`, extended cases included.

## rrs-insecurity

![rrs-insecurity](images/flows/rrs-insecurity.png)

Interactive version: [`diagrams/flows/rrs-insecurity.html`](diagrams/flows/rrs-insecurity.html).

Insecurity/immigration has no keyword pipeline in the OME, so this flow detects it directly from the raw transcripts on S3. It has the same inputs as `rrs-climate`, but `days_back` defaults to 1 and is used by every step (`DAYS_PRIOR`). Step 1 (`analyse_keywords`, write side) reads the search's transcripts with `RRS_SCW_ACCESS`/`RRS_SCW_SECRET` when `source=extended` and `SCW_ACCESS`/`SCW_SECRET` otherwise. All tasks run in `rrs-base` with `SUBJECT=insecurity`.

### 0. `detect_ads`: repeated advertising texts to `rrs.ads` (`run_detect_ads`)

- **Runs:** `python -m rrs.keyword_detection.detect_ads`, first, unless `run_detect_ads` is false (default `true`). Same for [`rrs-purchase-power`](#rrs-purchase-power).
- **What happens:** over the 30 days up to `end_date` (`DAYS_PRIOR=30`, whatever `days_back`), detects the subject's keywords in the S3 transcripts, takes the top 5 keywords of each channel and saves the contexts repeated at least 15 times as ads in `rrs.ads` (first/last time seen, keywords contained). Step 1 then cuts the ads seen in the 15 days before its earliest day out of the transcripts before matching. See `rrs/README.md`, `detect_ads.py`.
- **Reads:** S3 transcripts, `rrs.dictionary`. **Writes:** `rrs.ads`. Both sources (`barometre`, `extended`) write to the same table.

### 1. `analyse_keywords`: S3 transcripts to `rrs.segments`

- **Runs:** `python -m rrs.keyword_detection.analyse_keywords`.
- **What happens:** loads the insecurity keywords from `rrs.dictionary`, split into validated, high-risk false positive and not-yet-validated lists. Then, one day at a time, DuckDB reads the day's parquet files for the French channels from S3 and runs one regex query. A chunk is kept when it contains a validated keyword and no high-risk false positive, or enough non-validated keywords together. Matches are upserted into `segments` with subject `insecurity`.
- **Technologies:** DuckDB `httpfs` on Scaleway S3, regex (`regexp_extract_all`), SQLAlchemy (dictionary), DuckDB `postgres` extension (upsert).

### 2. `detect_misinformation`: Mistral classification

- **Runs:** `python -m rrs.misinformation_detection.main`.
- **What happens:** loads the insecurity segments of the window from `rrs.segments` — which can carry a mix of baromètre-source and extended-source rows for the same window, since nothing in `segments` says which perimeter wrote a given row — and fetches their plaintext from the parquet files on S3 (DuckDB). To read either bucket without knowing in advance which one a given segment's `s3_uri` points at, `_enrich_with_plaintext` splits the segments by the bucket in their `s3_uri`, reads each bucket on its own DuckDB connection with one S3 secret (`BUCKET`/`BUCKET_SECRET` for `BUCKET_NAME` = `"mediatree"`, `RRS_BUCKET`/`RRS_BUCKET_SECRET` for `EXTENDED_BUCKET_NAME` = `"mediatree-extended-perimeter-<env>"`), then re-unions the results. Each text is then sent to Mistral (`mistral-small-2603`, 10 concurrent requests). The system prompt is built from the subject definition in `definitions.py`. The answer is structured: `oui`/`non`/`incertain`, a confidence score and a justification. Only `oui` segments are upserted into `cases`, with the label as score and the justification as reason.
- **Technologies:** Mistral API, DuckDB `httpfs`, `psycopg`, `asyncio`.
- **Reads:** `rrs.segments`, S3 `mediatree` + `mediatree-extended-perimeter-prod` (credentials: `BUCKET`/`BUCKET_SECRET` always `SCW_ACCESS`/`SCW_SECRET`; `RRS_BUCKET`/`RRS_BUCKET_SECRET` always `RRS_SCW_ACCESS`/`RRS_SCW_SECRET`, regardless of `source`). **Writes:** `rrs.cases`.

### 3. `clustering`

Same code as [`rrs-climate` step 3](#3-clustering-narratives-only-when-run_clustering) with `SUBJECT=insecurity`. Since `days_back` is always set here, it clusters the cases of the `DAYS_PRIOR` window instead of looking for unprocessed days.

## rrs-purchase-power

*(No diagram yet — see "Updating the diagrams" below to add one.)*

Purchase power (`purchase_power`: what it costs to live, what people earn or receive, what the State takes in and spends) follows the same three steps as [`rrs-insecurity`](#rrs-insecurity), with the same inputs (`source`, `days_back` defaulting to 1, `start_date`, `end_date`, `run_detect_ads`, `run_clustering`) and the `detect_ads` step before `analyse_keywords`, secrets and `rrs-base` image, and `SUBJECT=purchase_power`. It runs in `main-pipeline` (steps 5 and 10) and can also be run by hand (`rrs-dev` namespace for tests). The image must contain the purchase power code (dictionary, definition, grid).

- **`analyse_keywords`:** same code as insecurity with the purchase power dictionary (990 keywords, 153 `weak`). Matching is by lemma (`MATCH_MODE`, default `lemma`): a `weak` keyword is not enough on its own.
- **`detect_misinformation`:** unlike insecurity, the model gives no verdict. It answers a grid of questions (theme, advert, type of claim, corrected in the extract, checkable element, general fact, doubt, French or EU law cited) and the code computes a priority score from 0 to 100 (`misinformation_detection/grid.py`). Each on-theme segment is graded twice, and a third time if the two labels differ (`GRID_RUNS`, default 3, is the maximum number of passes). Only the `prioritaire` segments (score of 90 or more) are upserted into `cases`, with `[priorité=…/100 passages=…]` and the question to check in `model_reason`; none of the labels means misinformation. See `rrs/README.md`, "Grid scoring".
- **`clustering`:** same code as [`rrs-climate` step 3](#3-clustering-narratives-only-when-run_clustering) with `SUBJECT=purchase_power`, on the cases of the `DAYS_PRIOR` window. It groups the claims to fact-check, not confirmed misinformation.

## rrs-pollution

*(No diagram yet — see "Updating the diagrams" below to add one.)*

Chemical-pollution (`environmental_health`) misinformation, fact-checked against a small expert-document corpus instead of the LLM's own knowledge of the subject. Unlike insecurity, the baromètre already has a keyword pipeline for this theme (it's one of the climate/biodiversity/resources dictionaries), so this flow re-filters the baromètre's own detections rather than re-scanning S3. Same `source`/`days_back`/`start_date`/`end_date` inputs as `rrs-climate`/`rrs-insecurity`, plus `run_detect_misinformation_rag` (default `true`, skips steps 2-3) and `run_clustering` (default `true`, skips step 4). All tasks run in `rrs-base` with `SUBJECT=environmental_health`.

### 1. `filter_keywords`: re-filter climate segments to `rrs.segments`

- **Runs:** `python -m rrs.keyword_detection.filter_keywords`.
- **What happens:** reuses the keywords the baromètre's climate pipeline already detected (read the same way as `rrs-climate`'s `import_segments`, via DuckDB `ATTACH` on the source Postgres DB — `barometre` or `extended-perimeter` depending on `source`), and keeps the segments that also match the `environmental_health` dictionary: a keyword string match, or the two keywords sharing the same spaCy lemma, against the `environmental_health` dictionary's validated, non-high-risk keywords, excluding any high-risk-false-positive match. Matches are upserted into `segments` with subject `environmental_health`. Without an explicit window, resumes from the latest `environmental_health` segment already in `rrs.segments`.
- **Technologies:** DuckDB `postgres` extension, spaCy lemma matching (same as `quotaclimat/data_processing/mediatree/detect_keywords.py`), `psycopg`.
- **Reads:** source DB `keywords` (`barometre` or `extended-perimeter`). **Writes:** `rrs.segments`.

### 2. `build_embeddings`: refresh the RAG index (only when `run_detect_misinformation_rag`)

- **Runs:** `python -m rrs.rag.build_embeddings`.
- **What happens:** downloads the `environmental_health` source PDFs from `s3://{EMBEDDINGS_BUCKET_NAME}/{S3_PREFIX}/environmental_health/raw/`, parses them into chapter/subsection records (font-size heuristics), splits them into overlapping chunks, embeds them (Mistral embeddings), and uploads the resulting index (`chunks.jsonl`, `embeddings.npy`, `meta.json`) to `.../rag/`. Skips rebuilding when the raw PDFs' S3 ETags still match the fingerprint stored in the previous build's `meta.json`.
- **Technologies:** Mistral embeddings API, `boto3` (Scaleway S3), PDF parsing.
- **Reads/writes:** S3 `expert-model-source-documents-prod` (bucket name is the same across `source=barometre`/`extended`: the expert-document corpus isn't perimeter-specific).

### 3. `detect_misinformation_rag`: RAG fact-checking agent (only when `run_detect_misinformation_rag`)

- **Runs:** `python -m rrs.rag.run_rag_agent_mistral`.
- **What happens:** downloads the RAG index built above, then loads `environmental_health` segments for the window from `rrs.segments` and fetches their plaintext from S3 — exactly like `rrs-insecurity`'s `detect_misinformation`, this step splits segments by bucket and reads each with its own credentials (`BUCKET`/`BUCKET_SECRET` for `BUCKET_NAME`="mediatree", `RRS_BUCKET`/`RRS_BUCKET_SECRET` for `EXTENDED_BUCKET_NAME`), since segments for the window can come from either perimeter. For each segment, the Mistral agent reasons about which claims touch the theme, calls a `search_reference` tool against the RAG index, reflects on the evidence, and reaches a `[FLAGGED]`/`[NOT_FLAGGED]` verdict with a debunk of each problematic phrase. `FLAGGED` segments are upserted into `cases` (score = verdict, reason = debunk, plus the full queries/evaluations/evidence/sources trail in `analysis`).
- **Technologies:** Mistral API (agent + embeddings), DuckDB `httpfs`, `psycopg`, `asyncio`.
- **Reads:** `rrs.segments`, S3 `mediatree` + `mediatree-extended-perimeter-prod`, S3 `expert-model-source-documents-prod` (RAG index). **Writes:** `rrs.cases`.

### 4. `clustering` (only when `run_clustering`)

Same code as [`rrs-climate` step 3](#3-clustering-narratives-only-when-run_clustering) with `SUBJECT=environmental_health`.

## barometre-catchup

![barometre-catchup](images/flows/barometre-catchup.png)

Interactive version: [`diagrams/flows/barometre-catchup.html`](diagrams/flows/barometre-catchup.html).

A safety net that runs [`barometre`](#barometre)'s four steps every night at 03:00 on a longer window, to fill in anything the daily runs missed. Differences:

- `days_back` defaults to 7.
- `selected_channel` (optional) is passed as `CHANNEL` to steps 1-3 to rerun a single channel.
- Step 1 has no `API_DATA_OVERWRITE`: only channel/days that are missing from S3 are fetched again.
- Step 2 re-reads the whole window from S3 and upserts, so it is idempotent.
- Step 3 looks back `days_back` days and runs without `LABEL_MISINFORMATION_OVERWRITE`.
- `keywords_occurrences` (default false) is passed to step 2 as in `barometre`: set it as in `barometre`, else the days caught up have no occurrences.
- Step 4 is identical: the [`dbt`](#dbt) subflow, `curated` schema included.

## barometre-i18n

![barometre-i18n](images/flows/barometre-i18n.png)

Interactive version: [`diagrams/flows/barometre-i18n.html`](diagrams/flows/barometre-i18n.html).

The OME pipeline for the other countries, every day at 04:07. Inputs: `days_back` (default 1), `start_date` (default now), `countries` (multiselect, all five by default: untick all but one to run a single country), `api_data_overwrite` and `label_misinformation_overwrite` (booleans, off by default, see below).

1. **`i18n_loop`** (`ForEach` over the `countries` input, `bel`, `bel-fla`, `deu`, `esp`, `pol` by default, one country at a time) runs three tasks per country, each with `allowFailure: true` so that one country failing does not stop the others (the run then ends in WARNING):
   - `ingest_data_to_s3`: same as `barometre` step 1 with `COUNTRY` set to the loop value. `API_DATA_OVERWRITE=1` only when the `api_data_overwrite` input is on (otherwise the variable is empty, because the job tests its truthiness). Objects go to the `mediatree` bucket under `country=<name>/year=/...`, and channels and program grids come from that country's config.
   - `detect_keywords`: same as `barometre` step 2, writing to `barometre.keywords` with the country's name. Keywords are filtered on the country's language. Non-French languages are matched on spaCy lemmas plus exact forms, instead of the French regex.
   - `detect_misinformation`: same as `barometre` step 3, run on the Kestra VM (`label-misinformation:latest` image). `COUNTRY` is the country's full name (`belgium`, `belgium-flanders`, `germany`, `spain`, `poland`), taken from `variables.countries`, which also holds the country bucket (`safeguards-climate-<country>-prod`) and the Label Studio project and project id (the Label Studio URL is in the secret). `LABEL_MISINFORMATION_OVERWRITE=1` only when the `label_misinformation_overwrite` input is on.
2. **`dbt_run_transformations`**: once, after all countries, the [`dbt`](#dbt) subflow (`wait: true`, `transmitFailed: true`).

**Per-country secrets.** The country bucket keys and Label Studio token and URL live in one Kestra secret, `I18N_COUNTRY_SECRETS`: a single-line JSON object keyed by country code, `{"bel": {"bucket_access": "...", "bucket_secret": "...", "label_studio_token": "...", "label_studio_url": "https://..."}, "bel-fla": {...}, ...}`. The task reads a key with `secret('I18N_COUNTRY_SECRETS') | jq('.["' ~ taskrun.value ~ '"].bucket_access') | first`. The other secrets (`MISTRAL_API_KEY`, `OPENAI_API_KEY`, `POSTGRES_*_READ`...) are shared with the France flows. To add a country: add its code to the `ForEach` values, an entry to `variables.countries` and a key to the JSON secret. See [`infrastructure/Readme.md`](../infrastructure/Readme.md#per-country-secret-i18n_country_secrets) for how to build and deploy the secret.

## pulsar-themes

![pulsar-themes](images/flows/pulsar-themes.png)

Interactive version: [`diagrams/flows/pulsar-themes.html`](diagrams/flows/pulsar-themes.html).

Pulls social media "themes" (clusters of topics, like Pulsar's "What's the story?" tab) into the RRS DB every day at 00:30. The flow is a `ForEach` over the `searches` input, one search at a time. Each search is a JSON object with `folder_id`, `search_id` and `subject` (`climate`, `insecurity`, `environmental_health` or `purchase_power`), and the default list has ten searches: two, two, one and five respectively. For each search, a single `rrs-pulsar` container runs `python -m rrs.pulsar.fetch_weekly_themes_client`. The lanes in the diagram are its internal stages:

1. **`get_top_themes`:** calls the Pulsar TRAC GraphQL `topics` query for the window (`days_back`, default 1, or `start_date`/`end_date`). Topics are grouped into themes greedily: each unassigned top topic seeds a theme and pulls in its strongest co-occurring topics. A theme's volume is the sum of its topics' volumes.
2. **`build_theme`:** for each theme, fetches representative sentences with `summary` and asks Pulsar's `narrativesSummarization` for a title, sentiment and body. Themes without posts or with malformed output are skipped.
3. **`translate_to_french`:** titles and bodies are translated from English to French with Mistral (`mistral-small-2603`), and sentiment labels are mapped to French.
4. **Fetch, classify, store:** for each theme, the top `n_top_posts` (default 30) posts come from the Pulsar data GraphQL endpoint and are classified for misinformation with Mistral (`ministral-8b-2512`). Posts labelled `non` are dropped. The search, themes, topics, posts and theme-post links are upserted into the `pulsar_*` tables of the `rrs` DB.

**Technologies:** Pulsar TRAC GraphQL API (permanent API key), Mistral API, `psycopg`, Python 3.12 slim image (no browser; the Playwright download script `download_themes.py` is not used by this flow).

## Dev flows

Every prod flow except `barometre-catchup`, `barometre-i18n`, `dbt` and `dbt-analytics` has a dev twin: `main_quotaclimatdev_mainpipeline.yaml` and `main_quotaclimatdev_barometre.yaml` (namespace `quotaclimat-dev`), and `main_rrsdev_*.yaml` (namespace `rrs-dev`). They run the same tasks with the `_DEV` secrets, `-dev` buckets, dev databases, `DBT_ENV=dev` and the dev Label Studio project for the extended perimeter (23 / tab 137). The dev `main-pipeline` has no schedule. It also has the same failure alert (message prefixed with `[dev]`, same `MATTERMOST_WEBHOOK_URLS` secret) and a `test_alert` input (default `false`): with `test_alert=true` its first step, `alert_test`, runs the `alert-test` subflow (`main_quotaclimatdev_alerttest.yaml`, namespace `quotaclimat-dev`, always fails), so the run fails right away and sends the alert, whose message names `alert_test` and links to the failed `alert-test` execution. Nothing else runs. (No diagram yet for `alert-test`.)

### glitchtip-log-test (dev only)

`main_quotaclimatdev_glitchtiplogtest.yaml`, namespace `quotaclimat-dev`, no schedule: run it by hand to check that logs and errors reach GlitchTip. One `io.kestra.plugin.scripts.python.Script` task (Docker task runner, `python:3.12-slim`, `pip install sentry-sdk`) initialises the Sentry SDK with the `SENTRY_DSN` secret and sends a series of logs (`INFO` and `WARNING` are sent, `DEBUG` stays in the Kestra log), then triggers a division by zero that it catches and reports with `logger.error(..., exc_info=True)`: the error and its traceback reach GlitchTip and the task still succeeds. Everything carries the Kestra execution id as `run_id` (message, tag, log attribute): filter on it in GlitchTip, under Logs and Issues.

| Input | Default | Effect |
|---|---|---|
| `country` | `test` | Value of the `country` tag and log attribute |
| `service` | `glitchtip-log-test` | Value of the `service` tag and log attribute |
| `send_logs` | `true` | `false` sends only the handled error, not the logs |

The script is self-contained: it does not import `quotaclimat/utils/sentry.py`, so it tests GlitchTip and the DSN, not the repo's `sentry_init()`.

## Updating the diagrams

Each diagram is generated with [Archify](https://github.com/tt-a1i/archify) (3.0.1, `workflow` type) from a JSON source in `docs/diagrams/flows/<flow>.archify.json`. Each node lists the repository lines it was drawn from (`sources`, pinned to a commit in `meta.repository`). After a flow changes, edit its JSON, then render it from the repo root with the Archify skill package:

```bash
node <archify>/bin/archify.mjs finalize workflow docs/diagrams/flows/<flow>.archify.json docs/diagrams/flows/<flow>.html --repo-root . --quality showcase --json
```

Then open the HTML, use **Export > PNG** (light theme) and save it as `docs/images/flows/<flow>.png`.
