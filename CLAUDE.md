# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

**QuotaClimat / L'Observatoire des médias sur l'écologie (OME)** is a data pipeline that measures what proportion of media news (TV, radio, press) covers environmental/climate topics across multiple countries (France, Belgium, Germany, Poland, Spain, Brazil). It ingests from Mediatree API (TV transcripts), Factiva (press), Le Monde FTP (web), and Label Studio (annotations), then processes keywords and stores aggregated data for Metabase dashboards.

## Commands

### Setup
```bash
poetry install          # Install dependencies
```

### Testing
```bash
docker compose up test                                          # Full test suite (requires Docker)
docker compose up testconsole -d && docker compose exec testconsole bash  # Interactive dev shell
pytest -vv -k "test_name"                                       # Run specific test locally
```

### Linting / Formatting
```bash
poetry run black .
poetry run isort .
poetry run ruff check .
```

### Database Migrations (Alembic)
```bash
poetry run alembic revision --autogenerate -m "description"    # Generate migration after model change
poetry run alembic upgrade head                                 # Apply migrations
```

### DBT (run inside testconsole container)
```bash
poetry run dbt debug
poetry run dbt seed
poetry run dbt run --models <model_name>
```

### Keyword Dictionary Update
```bash
# After downloading updated Excel from shared drive:
poetry run python3 transform_excel_to_json.py
```
It writes `quotaclimat/data_processing/mediatree/keyword/keyword.json` and `macro_category.json`, loaded by `keyword.py`/`macro_category.py`. Keep large data in JSON, not in Python literals: under coverage, CPython 3.12 spends about a minute instrumenting such a module (it made the CI 1 min slower).

### Program/Channel Metadata Update
Edit `quotaclimat/data_processing/mediatree/i8n/<country>/channel_program.py` (never delete a line: close it with `program_grid_end` and add a new one). `quotaclimat/data_processing/mediatree/program_metadata.py` builds the grid from these files; `create_tables()` loads it into `program_metadata` at each import, there is no file to regenerate.

## Architecture

The system is a **batch data pipeline** with these stages:

### 1. Data Ingestion (`quotaclimat/data_ingestion/`)
Multiple source-specific ingestion modules:
- **Mediatree**: TV/radio transcripts and metadata via API
- **Factiva**: Press articles
- **Le Monde FTP**: Web press
- **Label Studio**: Climate fact-checking annotations
- **Sitemap scraping**: News website articles

### 2. Keyword Detection (`quotaclimat/data_processing/mediatree/`)
Core NLP pipeline using **Aho-Corasick automaton** (`pyahocorasick`) + **spaCy** for lemmatization. Keywords are compiled from Excel dictionaries into JSON, organized by:
- Theme (climate, biodiversity, energy, transport, circular_economy, etc.)
- Language (fr, de, es, nl, pt, pl, it, da, el)
- Country (`i8n/` subdirectory per country)

After detection, keywords are classified into macro categories and stored with counts per TV program.

The airtime of the classified ads of the advertising pipeline (`AD,SPONSORSHIP,CHANNEL_PROMO,BUMPER`, from 2026-01-01) is built by dbt only (`public.keywords` is not changed): `ad_airtime_intervals`, `ad_airtime_program_day`, `emission_jour.pub_heures`, `curated.emission_jour.duree_pub_min`, read by the nominal and provisional methods (below). Never change the historical columns: they compare with the years before. The stop word job can save stop words from these ads (`stop_word/ad_stop_words.py`, `validated = true`, `source = 'ad_detection'`), off by default (`AD_STOP_WORDS=true` to turn it on); `keywords` never uses them (`get_stop_words(..., exclude_ad_detection=True)`), so that the historical method stays free of the ad detection. Stop words are compared without case or punctuation (`detect_keywords.remove_stopword`).

With `KEYWORDS_OCCURRENCES=true` (off by default in the code, on in production: input `keywords_occurrences` of the Windmill flows `barometre` and `barometre-catchup`, true by default), the import also writes `public.keywords_occurrences`: one row per keyword occurrence of the raw transcript, repetitions included, each with its own timestamp and `is_in_stop_word` (every stop word, the ad detection ones included); `OCCURRENCES_ONLY=true` catches up past days from S3 without touching `keywords`, `UPDATE=true UPDATE_OCCURRENCES_STOP_WORDS=true` recomputes the flag (`keywords_occurrences.py`). dbt builds from it the provisional (outside the stop words, estimated ad airtime) and nominal (every occurrence except those during classified ads, real ad airtime) methods (`keywords_occurrence_counts`, `keywords_occurrence_program_day`), added as `..._provisional` / `..._nominal` columns of `core_query_environmental_shares` and the homepage. See the root README, "Keyword occurrences".

### 3. Database Layer (`postgres/`)
PostgreSQL via SQLAlchemy ORM. Key tables:
- `keywords`: Detected keyword occurrences with counts and theme classification
- `program_metadata`: TV/radio program schedule grid (built from `i8n/<country>/channel_program.py`)
- `channel_metadata`: Channel configuration and broadcast hours
- `sitemap_table`: Scraped web articles
- `stop_word`: Advertising/repetitive phrases to filter out

Schema evolution is managed with **Alembic** migrations (`alembic/versions/`). The entrypoint runs `alembic upgrade head` automatically.

### 4. DBT Transforms (`my_dbt_project/`)
SQL transformations over the PostgreSQL data to produce materialized analytics views. Used for Metabase dashboards. Seeds are in `my_dbt_project/seeds/`.

### 5. S3 / Cloud Storage
Intermediate and raw data is partitioned and stored in **Scaleway Object Storage** (S3-compatible) via `s3fs`/`boto3`, organized by `country/year/month/day/channel`.

### 6. Advertising Detection & Classification (`quotaclimat/data_ingestion/advertising/`)
Ads detected around TV/radio programs are exported to the advertising bucket by `s02_exportation` (merged ads only with `EXPORT_MERGED_ADS=true`, rebuilt from the videos of their source ads when the mediatree archives are gone), then go through a separate model-based classification (`s03_classification/`, run by hand, dependencies in the optional Poetry group `advertising`, model calls through the shared `utils/llm_runner.py`): `transcription/` (speech-to-text first; the on-screen text is read by OCR, run as `sector_and_brand/e2_ocr`), `sector_and_brand/` (classify ad type/sector/brand → OCR → dictionary match → sub-category → canonicalise brand) and `environmental_content/` (work in progress), configured by `.advertising.env`; then consolidation (`s04_consolidation/`: `e01_merge_split_ads` merges ads split into several detected pieces, `e02_manual_corrections` applies the corrections listed by humans in the `Corrections_publicites` Google Sheet: ad brand/sector/category/content type, occurrences moved to a new or an existing ad, junk occurrences, merge of two ads, the wrong one soft deleted (`advertising.ad.deleted_at`) after its fingerprints are copied to the other one, skipped by every step from the detection on; `e03_split_ad_occs_by_transcript` splits the ads (8 s and more) mixing several spots, or whose saved video is another spot, told apart by what is said during each broadcast: mediatree's transcripts (bucket `mediatree`, never the API) stored per broadcast in `advertising.occurrence_transcript`, occurrences grouped by the proximity of their texts (`partial_ratio`, no brand used), groups compared with the text of the ad's video; the group of the video stays on the ad with its classification, every other spot goes to a new ad with its own video and fingerprints and no classification, the old ad keeps what was not moved but is out of the detection (fingerprints removed), nothing deleted; simulated unless `SPLIT_APPLY=true`, CSV report in the advertising bucket, Windmill flow `f/advertising/s04_e03_split_ad_occs_by_transcript` (it replaced the mosaic job `e03_split_mixed_ads`, removed); `e04_split_by_period` moves the occurrences of an ad more than `AD_PERIOD` (61 days) after its first detection to a child ad (no video, no classification, the fingerprints handed over to it), the rule shared with the detection, which sends the broadcasts past the period of a known ad to its child, `tools/ad_period.py`) and enrichment (`s05_enrichment/`: `e01_brand_groups` proposes brand → company → ultimate parent company via INPI/GLEIF/Wikidata, written to a Google Sheet for human review, plus, with `--airtime-start/--airtime-end` (`--airtime-only` for a cron of its own), the air time of each brand over a period in its column `temps_antenne_min`, to prioritise the reviews; `e02_screenshots` stores mosaics of frames of every ad and occurrence in the advertising bucket, listed in `advertising.ad_screenshot`, to check ads and their metadata by eye in Metabase; the ad mosaics are made by the exportation `s02_exportation` from the video it has just cut, the job makes the occurrence mosaics, of a date window and channels or of the whole history, and catches up the ad ones only with `TARGETS=ads,occurrences`). dbt then builds `advertising.publicites`/`pub_annonceur_emission_jour` from the classified occurrences (see `my_dbt_project/README.md`). See the per-stage READMEs for env vars and status-flow details.

### 7. RRS — Risk Response System (`rrs/`)
A separate module/database that detects, clusters and tracks **disinformation narratives** (not just environmental keyword coverage) per topic ("subject": climate, insecurity, environmental_health). Reuses climate keyword segments already detected by the main pipeline (imported via DuckDB `ATTACH`), re-scans S3 transcripts for other subjects, classifies misinformation risk with an LLM (Mistral), and clusters recurring narrative claims with a 3-step LLM pipeline (Mistral/Claude Haiku). Own PostgreSQL database and Alembic project (`rrs/alembic.ini`, run from repo root). See `rrs/README.md`.

### 8. Misinformation detection jobs (`detect_misinformation/`)
Migrated from the `climateguard` repository. `jobs/label_misinformation` labels misinformation in transcripts with an LLM (Mistral/OpenAI) and pushes extracts to Label Studio; `jobs/get_audio_video` collects German audio/video for annotation; `experiments/` holds non-deployed fine-tuning/research code. Dependencies are optional Poetry groups of the root `pyproject.toml`: `misinformation`, `germany-audio-video-collector`, `misinformation-dev`, `misinformation-dev-cuda` (torch is the CPU build for every group: one `poetry.lock`). Job images are built from the repo root (`docker build -f detect_misinformation/jobs/<job>/Dockerfile .`, `poetry install --only <group>`). `label_misinformation` keeps its own bump2version version and CI (`.github/workflows/label-misinformation.yml`: `dev` image on PR, `<version>`/`latest` on main); `deploy-main.yml` ignores `detect_misinformation/**`. See `detect_misinformation/jobs/README.md`. Its Scaleway infrastructure (Label Studio, bucket, secrets and `label-misinformation-<country>-<env>` job per country, project `climate-safeguards-<env>`) is the Terragrunt target `infrastructure/live/misinformation`, with countries as a `for_each` map in one state per environment; never rename a country key (it recreates its resources). See `infrastructure/Readme.md`, "Misinformation (climate safeguards)".

### Corlab perimeter (radios, separate database)
Virtual country `clb` (name `corlab`, language `french`, `CORLAB` in `i8n/country.py`, 11 local radios) with its own program grid (`i8n/corlab/channel_program.py`) and its own database, deployed by `corlab/`. `CORLAB_PERIMETER=true` makes `program_metadata.py` load only that grid and `dbt_project.yml` grant `select` to the prod roles. `CORLAB_COUNTRY` in `detect_misinformation/jobs/label_misinformation/app/country.py` (`COUNTRY=clb`, never part of `all`). See the root README's "Corlab perimeter" section.

### Extended perimeter ("Droit à l'info")
On top of the regular France TV perimeter, a wider set of French channels (`tf1`, `france2`, `fr3-idf`, `rtl`, `france5`, `tmc`, `lcp`) is tracked under country code `ext-fra` in its own isolated `extended-perimeter` database, S3 buckets and Label Studio project — toggled by the `EXTENDED_PERIMETER` env var and threading through the program grid (`program_metadata.py`), dbt grants, and the RRS `source=extended` flows. It shares all the regular French-language detection/subtitle logic. See the root README's "Extended perimeter" section, `infrastructure/Readme.md`'s RRS section, and `rrs/README.md`'s "Extended perimeter" section for the full picture across app/infra/RRS.

### Orchestration — Windmill (Kestra kept for rollback)
Production runs are scheduled by Windmill (`infrastructure/windmill/`, schedules `*.schedule.yaml`, see `docs/windmill_flows.md`), which runs a copy of the Kestra flows of `infrastructure/kestra/flows/`. The Kestra triggers are disabled (`disabled: true`) but Kestra stays deployed for a rollback: a change to a flow goes into both copies. In Windmill, a flow input read in an expression must fall back to its default (`(flow_input.x ?? <default>)`): Windmill applies defaults only in its UI, not for schedules, subflows or API runs. Being tested, not used by any flow yet: `f/shared/scaleway_run` runs an image on Scaleway Serverless Jobs (arguments of `f/shared/docker_run` without `secret_env`, plus `cpu`/`memory`; see `docs/windmill_flows.md`, "Heavy steps on Scaleway Serverless Jobs"). The `main-pipeline` flow runs twice daily (01:10 and 12:30 Europe/Paris) and chains, in order: `extended-perimeter` → `rrs-climate` (extended, no clustering) → `rrs-insecurity` (extended, no clustering) → `rrs-pollution` (extended, no RAG fact-checking, no clustering) → `rrs-purchase-power` (extended, no clustering) → `barometre` → `rrs-climate` (barometre, with clustering) → `rrs-insecurity` (barometre, with clustering) → `rrs-pollution` (barometre, with RAG fact-checking and clustering) → `rrs-purchase-power` (barometre, with clustering) → `metabase-sync` (`force=true`: pushes the versioned `metabase/*/*.sql` queries to their Metabase questions, overwriting SQL edited in Metabase). Each step fails the whole chain if it fails (`transmitFailed: true`), except the last one, `metabase-sync` (`allowFailure: true`), whose failure only marks the run as WARNING; it can also be run by hand. Dev mirrors prod in the `*-dev` namespaces/flows, with no schedule (run manually).

### Main Entry Points
- `quotaclimat/data_processing/mediatree/api_import.py` — main daily import job
- `quotaclimat/data_ingestion/ingest_db/ingest_sitemap_in_db.py` — web scraping
- `quotaclimat/data_processing/mediatree/stop_word/main.py` — stop word detection
- `docker-entrypoint.sh` — full pipeline: migrate → import (loads the program grid) → ingest labelstudio → dbt

## Docker Services

Key services in `docker-compose.yml`:
- `test` — runs full pytest suite
- `testconsole` — interactive shell for development/debugging (sleeps 12000s)
- `postgres_db` — local PostgreSQL (db: `barometre`, user: `user`, password: `password`)
- `metabase` — BI dashboard at localhost:3000
- `nginxtest` — local nginx used by sitemap scraping tests

Secrets (API credentials) are mounted from `secrets/` directory as Docker secrets.

## Key Environment Variables

| Variable | Purpose |
|---|---|
| `ENV` | `docker` or `dev` — controls parsing scope |
| `POSTGRES_*` | Database connection |
| `MEDIATREE_USER/PASSWORD` | Mediatree API credentials (from secrets) |
| `BUCKET`, `BUCKET_SECRET`, `BUCKET_NAME` | Scaleway S3 config |
| `START_DATE`, `NUMBER_OF_PREVIOUS_DAYS` | Batch job date range |
| `CHANNEL` | Limit processing to a specific channel |
| `UPDATE` | Reprocess existing data |
| `MODIN_ENGINE` | Set to `ray` for distributed pandas |
| `EXTENDED_PERIMETER` | `true`/`false` — toggles the extended France perimeter ("Droit à l'info") across the program grid (`program_metadata.py`), Label Studio ingestion and dbt grants |
| `RRS_PG_*` | RRS PostgreSQL connection (separate database from `barometre`) |
| `ANTHROPIC_API_KEY`, `MISTRAL_API_KEY` | LLM providers used by RRS clustering/misinformation classification |
| `VLM_*` (endpoint, model, sampling), `OCR_*`, `ASR_*` | Vision LLM, OCR and speech-to-text endpoints of the advertising classification (`s03_classification`, see its README and `.advertising.env.example`) |

## CI/CD (GitHub Actions)

- A push that only changes documentation (`docs/**`, `decisions/**/*.md`, any `README.md`, `CLAUDE.md`) runs neither the tests nor the deploy (`paths-ignore` of `test.yml` and `deploy-main.yml`; `rrs.yaml` skips the READMEs of `rrs/`, `label-misinformation.yml` the `.md` files of its job).
- **Every push**: runs pytest against a PostgreSQL service container (`test.yml`). `test/` is split into parallel jobs: `test_advertising` (`test/advertising_*`, with ffmpeg) and `test_everything_else` (the rest, with nginx), plus `stop_word`, `test_first_update_keywords`, `test_print_media_keywords` and `dbt`; `coverage_and_reporting` combines the coverage data files of the two first ones (`coverage combine`) and their junit files (`.github/scripts/merge_junit.py`). A new folder of tests under `test/` goes to `test_everything_else` unless it starts with `advertising_`.
- **Every push**: builds `quotaclimat_base` and pushes it to the dev registry (`build_and_push_docker_image`), with a BuildKit layer cache stored in that registry under `buildcache-<branch>` tags (reads `buildcache-main` + its own branch's)
- **Main branch push**: bumps version (`poetry version patch`), builds Docker images (BuildKit layer cache in the production registry, one `buildcache` tag per image), pushes to Scaleway Container Registry, updates Scaleway serverless job definitions
- The Dockerfiles install dependencies from a `deps` stage where the `pyproject.toml` version is replaced by `0.0.0`, so the version bump doesn't invalidate the `poetry install` cache. Keep this pattern when adding a Dockerfile.
- In the runtime stage of the Dockerfiles, everything after the venv is `COPY --link` and there is no `RUN` (put `RUN`s before the venv copy, use `COPY --chmod` instead of `RUN chmod`): a code-only change then never downloads the venv layer from the cache. Keep this when editing a Dockerfile.
- Only two images are deployed: `quotaclimat_base` and `quotaclimat_with_media_tools`, built from `Dockerfile` with `--build-arg RUNTIME=runtime-media` (ffmpeg). Every Scaleway job of `deploy-main.yml`, print media (Factiva, Le Monde) included, runs on one of them with its own `startup-command` (scripts in `entrypoints/`): add a startup command, not a Dockerfile, for a new job. These jobs are listed by name (image, startup command) in `.github/scaleway_jobs.yml`, read by `.github/scripts/update_scaleway_jobs.sh`, which looks up their ids in Scaleway: a new job is created in the Scaleway console, then added to this file. `apt-get` layers take `APT_REFRESH` (current month, set by the workflows) so that system packages are refreshed monthly despite the cache.
- Without GitHub Actions (account locked for billing...), `.github/scripts/manual_build_and_push.sh` builds both images from a fresh clone of `main` (never a branch), checks that they hold only files tracked by git and pushes them tagged with the commit SHA and `latest` (production registry `namespace-barometre` and `_manual` names by default; with the production names, `latest` only with `--latest`). See the root README's "Manual build, without GitHub Actions".
- **Windmill flows** (`windmill-flows.yml`): `wmill lint` on PRs touching `infrastructure/windmill/`, `wmill sync push` to production on merge to `main` (environment `production`: `WINDMILL_TOKEN`, `WINDMILL_URL`, `WINDMILL_WORKSPACE`). Secrets stay deployed by Ansible, before the PR that uses them. See `docs/windmill_flows.md`, "Deployment".
- Scaleway jobs run as serverless batch jobs (not always-on services)
- Every job is started by its script of `entrypoints/`, which applies the Alembic migrations (`poetry run alembic upgrade head`) before running the job: a new job gets its own entrypoint script, and a Scaleway job or a Windmill flow calls that script (`cd /app && /app/entrypoints/<job>.sh`), never `python -m` directly.

## Multi-Country / i18n

Country-specific keyword dictionaries live under `quotaclimat/data_processing/mediatree/i8n/<country>/`. Each country has its own keyword JSON and language-specific spaCy NLP pipeline. The `i8n/srt-to-mediatree-format.py` script handles subtitle format conversion.

## Documentation map (where to look)

Each README below is the authoritative source for its area — read it instead of guessing from code when working in that area:

| File | Covers |
|---|---|
| `README.md` (root) | Full dev setup (pyenv/poetry/docker), Mediatree import/replay/update workflows, stop words, Alembic migrations, channel/program metadata, extended perimeter ("Droit à l'info"), SRT-to-Mediatree conversion, dbt materialized views, Label Studio ingestion, analytics layer |
| `infrastructure/Readme.md` | Infra stack (OpenTofu/Terragrunt/Ansible/mise), project layout, Vaultwarden secrets, `make` targets, orchestrator (Kestra/GlitchTip) deployment, RRS extended-perimeter infra, misinformation target (climateguard migration), full per-target resource inventory (advertising/barometre/misinformation/rrs/orchestrator) |
| `metabase/README.md` | Versioned Metabase SQL questions: folder layout, `questions.yml` manifests, variable substitution rules, Kestra sync flow (`metabase-sync`), how to add/modify a query |
| `my_dbt_project/README.md` | dbt project layout, model-by-model docs (`homepage/`, `dashboards/`, `analytics/`, `advertising/`, `metadata/`), profiles/targets, external Google Sheets sources, access grants, seeds, tests |
| `corlab/README.md` | Standalone Ansible deployment (existing server, no Terragrunt) of self-hosted PostgreSQL (5432) + Metabase (3000) behind a local nginx reverse proxy (443, fed by a front proxy on another machine), with a `barometre` database and the repo's `alembic/` migrations applied by the `migrations` role (`make migrate`): env vars, tags, tunnel/psql access |
| `mockwebsite/README.md` | One-liner: folder served via nginx docker image for local sitemap-scraping tests |
| `quotaclimat/data_ingestion/advertising/s02_exportation/README.md` | Ad exportation job: `EXPORTATION_MODE` (`run` / `recompute_saved_chunks`), env vars of the chunk recomputation (`MAX_ADS`, `CLEAN_OTHER_CHUNKS`) |
| `quotaclimat/data_ingestion/advertising/s03_classification/README.md` | Ad classification with speech-to-text, OCR and vision models: stage order (ASR → sector and brand, with OCR as `e2_ocr`; environmental content: work in progress), how the shared runner saves each answer, `.advertising.env` env vars, model endpoints |
| `quotaclimat/data_ingestion/advertising/s03_classification/sector_and_brand/README.md` | Each sector-and-brand stage (what it selects, sends and writes), the brand dictionary (tiers, aliases, keywords, `FULL_RERUN`), brand canonicalisation and the review tabs (verdicts, `brand_overrides`), status reference |
| `quotaclimat/data_ingestion/advertising/s04_consolidation/README.md` | Consolidation stage: merge of split ads (`ad_merge.py` DB operations, merge/revert semantics), manual corrections from the `Corrections_publicites` Google Sheet (tab kinds and columns, what each correction changes), env vars, exploration script of the duplicate ads from their fingerprints (`duplicate_ads/`) |
| `quotaclimat/data_ingestion/advertising/s04_consolidation/e03_split_ad_occs_by_transcript/README.md` | Split of the mixed ads from mediatree's transcripts (replacing the mosaics): source bucket layout, table `advertising.occurrence_transcript` (key per broadcast, statuses), extract and analyse steps, grouping (`partial_ratio`, clustering, confirmed groups, occurrences without text following their period), ad decisions, split (group of the video kept, new ads with video and fingerprints, old ad out of the detection, `SPLIT_APPLY`), CSV report columns, Windmill flow, env vars, limits |
| `quotaclimat/data_ingestion/advertising/s04_consolidation/e04_split_by_period/README.md` | Split of the ads by period (`AD_PERIOD`, 61 days): chain of an ad and its children, what the detection and the job write (children, fingerprints of the last ad of the chain, moved occurrences), left out ads, steps to run after, env vars |
| `quotaclimat/data_ingestion/advertising/s05_enrichment/README.md` | One-liner pointers to `e01_brand_groups/` and `e02_screenshots/` |
| `quotaclimat/data_ingestion/advertising/s05_enrichment/e01_brand_groups/README.md` | Brand company/ultimate-parent enrichment job: `Inventaire_des_marques` Google Sheet tab format, INPI/GLEIF/Wikidata lookup steps, env vars |
| `quotaclimat/data_ingestion/advertising/s05_enrichment/e02_screenshots/README.md` | Screenshot mosaics of ads and occurrences for visual checks: sources (ad mosaic made at the exportation, catch-up from the ad export with its margin history, mediatree archives), `advertising.ad_screenshot`, public-read storage, env vars |
| `rrs/README.md` | RRS (Risk Response System) disinformation clustering: architecture, directory structure, dictionaries/subjects, keyword detection, misinformation classification, clustering pipeline, DB schema, extended perimeter, env vars, local Docker dev, CI/CD |
| `rrs/clustering/README.md` | LLM clustering internals (`cluster_llm.py`, `cluster_llm_timeseries.py`): label generation/merge/classification steps, timeseries incremental mode, usage/flags, env vars |
| `decisions/rapports/export_report_data.md` | Export of a report's data to Google Sheets (flow `export_report_data`): no configuration file, naming conventions (Sheet named like the report, only the queries `<tab>_sheet.sql` exported, each to the tab `<tab>`, only the result's columns replaced), what the flow writes (tab `_export`), setup of a spreadsheet (created by hand in the folder `Rapports` of the shared Drive folder, shared as editor with the service account), refresh of a report's Sheets and Google Doc, building a bubble chart in Sheets, security (read-only, nothing logged) |
| `detect_misinformation/jobs/README.md` | Misinformation jobs (`label_misinformation`, `get_audio_video`): Poetry groups, building images from the repo root, docker compose services, env vars, CI/versioning |
| `detect_misinformation/experiments/README.md` | Misinformation experiments: `misinformation-dev`/`misinformation-dev-cuda` groups, installing CUDA torch by hand |
| `detect_misinformation/labelstudio/README.md` | Label Studio interfaces (XML) of the misinformation review projects (all countries / France), how to deploy them, tag names read by dbt |
| `docs/data_tiers.md` | Data tiers (raw / syndicated / curated): which schema and table belongs to which tier, sources → raw, dbt lineage, curated tables, how to regenerate the Archify diagrams |
| `docs/diagrams/advertising/README.md` | Archify diagrams of the advertising pipeline: run order of the jobs (second pass opened by the merge, optional third pass of manual corrections), life of a merged ad (inheritance or own classification), flows to run after the manual corrections, what a brand dictionary change recomputes and what it does not reach, how to regenerate them |
| `docs/stop_words.md` | Stop word job (`quotaclimat/data_processing/mediatree/stop_word/main.py`): how repeated texts around the top keywords are found and saved in `stop_word` as ads (repetition method, optional ad-detection method `ad_stop_words.py`), how imports (`api_import.py`) and updates (`update_pg_keywords.py`) remove them from the transcripts, how to disable one (`validated = false`), env variables, limits |
| `docs/kestra_flows.md` | Every production Kestra flow step by step: what code runs, what it reads/writes, which technologies are involved, plus where Kestra itself is hosted (shared Elastic Metal orchestrator, see `infrastructure/Readme.md`) |
| `decisions/rapports/decisions.md` | Conventions of the report folders (`decisions/rapports/<AAAA-MM>-<sujet>/`): decisions markdown (calculation rules, presentation choices, remarks, chart map), authoritative SQL in `queries/` (Metabase is only for exploration), public repo so no unpublished figures |
| `docs/windmill_flows.md` | Windmill flows running production (`infrastructure/windmill/`): folders (`f/advertising` for the advertising jobs created in Windmill, `f/shared/run_sql` for a SQL query run by hand after a human approval, traced on S3), deploy (flows by GitHub Actions at each merge, `windmill-flows.yml`; secrets and instance settings by Ansible), schedules and Kestra rollback, default inputs (`?? <default>`), Kestra → Windmill mapping, `f/shared/docker_run` arguments, heavy steps on Scaleway Serverless Jobs (`f/shared/scaleway_run`), dbt worker, adding a flow or secret. Keep a Kestra flow change mirrored there |
| `docs/metabase_sso.md` | Metabase SSO (the adapter in `infrastructure/compose/sso/`, client of a Keycloak run on a separate cluster): components, which Traefik router answers what, how a sign-in works (checks, Metabase user and groups, session cookie), the page guard that keeps Keycloak the only way in, sign-out ending the Keycloak session, which groups SSO grants, configuration, onboarding a user, troubleshooting. Archify diagrams in `docs/diagrams/metabase-sso/` (login, page guard, sign-out); keep them in step with `infrastructure/compose/sso/` and `infrastructure/compose/traefik/dynamic/metabase.yml.j2` |

## Keeping docs in sync when opening a PR

Before opening a PR (or when asked to update docs for one already opened), check whether the change needs a doc update, and make it part of the same PR:

1. **Find what changed.** `git diff main...HEAD --stat` (or the PR's file list) to see which files moved.
2. **Map changed files to docs** using the table above — not just by folder name, but by what actually changed:
   - A new/changed Kestra flow (`infrastructure/kestra/flows/*.yaml`) → update `docs/kestra_flows.md`: the flow's own section (steps, inputs, env vars, reads/writes), the flow table near the top, and `main-pipeline`'s step list if the flow is chained from it. If it's a genuinely new flow with no section yet, add one — don't leave it undocumented just because the diagram doesn't exist yet (diagrams are a separate, optional Archify pass; note "(No diagram yet)" instead of skipping the writeup).
   - The same change goes into its Windmill copy (`infrastructure/windmill/f/...`, which runs production): steps, inputs with their `?? <default>` fallbacks, schedules (`*.schedule.yaml`), and `docs/windmill_flows.md` when the mapping, schedules or deployment change.
   - A change under `rrs/` → `rrs/README.md` (and `rrs/clustering/README.md` for clustering internals).
   - A change under `quotaclimat/data_ingestion/advertising/` → that stage's `README.md`.
   - A change under `my_dbt_project/` → `my_dbt_project/README.md`.
   - A change under `metabase/` or to Metabase questions → `metabase/README.md` and the relevant `questions.yml` (see the Metabase rules below).
   - A change under `infrastructure/` → `infrastructure/Readme.md`, and `docs/kestra_flows.md`'s "Where Kestra itself runs" section if it touches the orchestrator host itself.
   - A change to root-level setup/commands/architecture → root `README.md`, and mirror anything load-bearing into this file's own `## Architecture`/`## Commands` sections if it changes how Claude should work in the repo.
3. **Write from the diff, not from memory.** Read the actual changed code (`gh pr diff <n>` or `git diff`) rather than guessing from the PR title/description — descriptions can be stale or incomplete. Confirm env var defaults, file paths and function names against the code before writing them into a doc.
4. **Match the existing doc's voice and structure.** Follow the surrounding sections' format (tables, step numbering, "Runs/What happens/Technologies/Reads/Writes" bullets in `docs/kestra_flows.md`, etc.) rather than inventing a new structure.
5. **Don't duplicate.** If another doc already covers the same fact, link to it instead of repeating it in full (see the `#documentation-map-where-to-look` table's own cross-references for the pattern).
6. If genuinely unsure whether a change is doc-worthy, err toward updating — a stale doc is worse than a slightly over-documented one, but don't expand scope into unrelated pre-existing gaps unless fixing them is necessary to keep the new content coherent.

# Consignes pour Claude

## Analyses Metabase : où mettre les requêtes SQL

Une requête SQL native n'est versionnée dans ce dépôt que si l'utilisateur le demande. Sinon, selon sa demande, on la colle dans le chat, on l'exécute avec le connecteur Metabase (`execute_sql`) ou on crée une question avec ce connecteur. Le fonctionnement des requêtes versionnées est dans `metabase/README.md`.

Pour une requête à versionner :

- **Emplacement** : `metabase/<sujet>/metabase_<nom>.sql`. Les sujets actuels sont `advertising/` (pub autour des émissions) et `mesinformation/` (mésinformation par émission). Un nouveau sujet a son propre sous-dossier et son propre `questions.yml`.
- **En-tête du fichier, en français** : ce que fait la requête et pour quel graphique, chaque variable (type Metabase, facultative ou non, valeur par défaut), chaque colonne de sortie, les tables lues. Suivre le modèle des fichiers existants.
- **Manifeste `questions.yml` du dossier** : y déclarer le fichier, chaque `{{variable}}` avec son type, et au moins un cas de test (`params`, plus `min_rows` quand les seeds de test donnent des lignes). Les données de test sont en 2025 : prendre `debut: 2025-01-01`, `fin: 2025-12-31`.
- Une requête d'exploration versionnée se supprime quand l'exploration est finie.

## Garder les identifiants des questions Metabase

La synchronisation (flow Kestra `quotaclimat/metabase-sync`) ne met à jour que les questions listées dans `questions:` des manifestes. Pour une requête versionnée, ne pas en perdre une :

- Dès qu'une question qui l'exécute est citée (numéro, URL `.../question/2358-...`, capture), créée par l'utilisateur ou par le connecteur Metabase, ajouter son numéro au `questions:` du fichier qu'elle exécute, avec un commentaire sur son rôle (`- 2364 # nuage de points, secteurs`).
- Plusieurs questions peuvent exécuter le même fichier (tableau, camembert, courbes).
- Ne jamais retirer un numéro sans l'accord de l'utilisateur.
- Avant de modifier une requête, comparer si possible le SQL de ses questions (connecteur Metabase, `get_content` avec `definition`) avec le fichier. Si l'utilisateur a modifié le SQL dans Metabase, ou colle une version différente, reporter ses changements dans le fichier avant d'ajouter les siens, et le lui signaler. La synchronisation de `main-pipeline` tourne avec `force` : elle écrase deux fois par jour le SQL modifié dans Metabase (l'écart reste dans les logs du flow `metabase-sync`).
- Quand le connecteur ne permet pas d'écrire (`question_write` demande la permission `agent:content:write`), donner le SQL à coller et demander le numéro de la question créée.

## Règles d'écriture des requêtes Metabase

- **Variables texte** : Metabase les envoie en `varchar`. Les convertir avec `CAST({{x}} AS numeric)`, `AS boolean` ou `AS date`.
- **Variables facultatives** : `COALESCE([[CAST({{x}} AS numeric),]] 0.5)`.
- **Filtres de champ** (`dimension`) : Metabase les remplace par `"schéma"."table"."colonne" IN (...)`, ou par `1 = 1` sans valeur. La table doit donc être lue sous son nom complet, sans alias (`analytics.publicites`, pas `p`).
- **Noms de colonnes** : ne pas renommer une colonne existante. Les graphiques des questions en dépendent. Ajouter une colonne ou un paramètre plutôt que changer l'existant.
- **Axe x des courbes** : un rang unique par ligne (`ROW_NUMBER`, cumuls en `ROWS`), car Metabase additionne les lignes de même abscisse.
- **Regroupement en « Autres »** : le laisser au camembert de Metabase plutôt que de l'écrire dans la requête.
- **Filtres qui choisissent des lignes** : par défaut, ils ne changent pas les valeurs (parts, rangs). Le dire dans l'en-tête quand c'est le cas.
- **Logique lourde ou réutilisée** : la mettre dans un modèle dbt plutôt que dans la requête.

## Couleurs des graphiques Metabase

Les codes couleur des objets affichés (crises, maillons de la chaîne causale...) sont dans `metabase/couleurs.yml`. Quand on crée ou modifie une question (connecteur Metabase, `question_write`) dont une série ou une part porte une de ces valeurs :

- appliquer sa couleur dans les réglages de la question : `series_settings.<valeur>.color` pour les courbes et barres, `pie.rows[].color` pour les camemberts. Pour une mesure par série (une colonne `avg_2` titrée « Constat »), la clé est le nom de la colonne ;
- ne pas compter sur les cartes du tableau de bord : le connecteur ne lit ni n'écrit leurs réglages, qui l'emportent sur ceux de la question ;
- une valeur absente du fichier garde la couleur automatique de Metabase. Si l'utilisateur fixe une nouvelle couleur, l'ajouter au fichier.

## Tables dbt lues par les requêtes

- `analytics` : `program`, `environmental_shares_with_desinfo_counts`, `cas_de_mesinformation`, `cas_affirmation_cible`, `cas_categorie_visee`, `publicites`, `task_global_completion`, `dbt_objects`.
- `public` : `emission_jour`, `pollution_chimique_mots_cles` et `chaine_communaute_belgique` (seeds, tableaux de bord « Belgique - Pollution chimique »), `core_query_keywords_macro_category` et `core_query_keywords_macro_category_be` (segments par mot-clé et secteur, sans double compte entre thèmes ; à préférer à une somme de `core_query_thematics_keywords*.count` sur un mot-clé).
- `advertising` : `pub_annonceur_emission_jour`, `ad_*`, seeds `ref_*`.
- `curated` : `chaine`, `publicite`, `cas_mesinformation`, `emission_jour` (voir « Schéma curated »).

Un nouveau modèle (hors `curated`) demande trois choses :
- sa documentation dans `my_dbt_project/models/schema.yml` ;
- un test dans `my_dbt_project/pytest_tests/test_dbt_model_analytics.py` ;
- sa place dans les `dbt run` de `entrypoints/dbt.sh` et `entrypoints/mediatree_import.sh`, quand il dépend des modèles advertising.

Un modèle qui change de schéma laisse l'ancienne table en place : le signaler, avec le `DROP` à faire à la main.

## Schéma curated

Le schéma `curated` (`my_dbt_project/models/curated/`) ne contient que des tables propres, pour les équipes non techniques et leur Claude, qui les lit par le MCP Metabase sans accès au dépôt. Tout ce qu'il faut pour les utiliser sans erreur doit donc être dans les tables et leur documentation.

### Ce qui entre dans curated

- Des objets réels (une publicité diffusée, un cas de mésinformation, une chaîne) ou des agrégats de haut niveau avec leurs mesures additives (durées, nombres) à côté des parts. Pas de table intermédiaire, ni de table qui se recalcule simplement à partir des autres.
- Des données déjà filtrées : pas de colonne qu'il faut filtrer pour obtenir le bon chiffre (ex. `mesinfo_choice = 'Correct'`).
- Pas de code interne du pipeline (statuts, codes de prédiction, scores non calibrés) : on le traduit (`classement_par`) ou on le laisse dans `analytics`.
- Pas d'identifiant qui pointe hors de `curated`.
- Rien dans dbt ne lit une table `curated` (test `test_curated_is_the_last_layer`).

### Nommage

- Tables et colonnes en français, en snake_case sans accent. Un modèle dont le nom existe déjà dans dbt (ex. `public.emission_jour`) s'appelle `curated_<table>` avec `alias='<table>'`.
- Une table porte le nom de son grain, au singulier : une ligne de `publicite` est une publicité diffusée. Un agrégat : `<mesure>_<dimension>_<période>` (ex. `part_environnement_chaine_jour`).
- L'unité en suffixe : `_sec`, `_min`, `_pct` (toujours de 0 à 100) ; un nombre commence par `nb_`.
- Booléens en `est_` ; heures en heure de Paris, nommées `..._paris` ; `jour` pour la date de Paris.
- Un identifiant de ligne composé (ex. émission et jour) devient une seule colonne `<table>_id`, clé des jointures entre tables (`emission_jour_id`).
- Une colonne présente dans plusieurs tables y a le même nom et la même description (`chaine_id`, `chaine_nom`, blocs `{% docs %}` de `_curated_docs.md`). Les tables reprennent `chaine_nom` et les caractéristiques de la chaîne, pour éviter une jointure.
- Un identifiant se termine par `_id` ; une colonne lisible (nom, libellé) l'accompagne.

### Documentation (`models/curated/_curated.yml`)

- **Description du modèle** : commence par `Une ligne = ...`, puis les sections `Usage :`, `Pièges :`, `Source :` (et `Période :` quand elle est limitée). Les pièges disent comment compter juste (ex. lignes ou valeurs distinctes, ne pas moyenner des parts).
- **Description de chaque colonne** : ce qu'elle contient, quand elle est vide, un exemple de valeur ou de filtre utile.
- **`config.meta`** : `libelle` (nom affiché dans Metabase) pour le modèle et chaque colonne ; pour une colonne numérique, `unite` et `agregation` (`somme`, `moyenne` ou `aucune`) ; `type_metabase` (type sémantique : `type/PK`, `type/FK`, `type/Category`...) ; `cle_etrangere: table.colonne` pour une jointure vers une autre table de `curated`.
- **`data_type`** de chaque colonne : le contrat dbt (`contract: enforced`) fait échouer le build si une colonne change de nom ou de type. Caster dans le SQL (`::text`, `::double precision`).
- **Tests** : une clé `type/PK` avec `unique` et `not_null` ; `relationships` pour chaque `cle_etrangere` ; `not_null` et `accepted_values` dès que possible.
- Une liste (thèmes, locuteurs) s'accompagne d'un booléen par valeur (`est_dit_par_invite`) pour compter sans découper de texte.
- Pas de chiffre qui change avec les données (« 9 % des diffusions ») dans une description.
- `my_dbt_project/pytest_tests/test_curated_conventions.py` vérifie ces règles sur le manifeste dbt.
- Une description rédigée par Claude porte des choix de méthode : la faire relire par un expert du sujet, et le dire dans la PR.

### Ne pas casser les usages

Les questions Metabase, les tableaux de bord et les analyses des équipes lisent ces tables. Ne jamais renommer ni retirer une colonne ou une table de `curated` sans l'accord de l'utilisateur : on ajoute une colonne, on ne modifie pas l'existante. Une table retirée ou renommée laisse l'ancienne en place : le signaler, avec le `DROP` à faire à la main.

### Construction et Metabase

- `entrypoints/curated.sh` construit `curated` (tout le dossier, après `entrypoints/dbt.sh` qui l'exclut), le teste, puis pousse sa documentation dans Metabase. Il tourne dans la tâche Kestra `curated_and_metabase_docs` du flow `dbt` (subflow de `barometre`, `barometre-catchup` et `dbt-analytics`), qui peut échouer sans arrêter le pipeline. Un nouveau modèle de `curated` n'a rien à ajouter aux entrypoints.
- `quotaclimat/metabase/sync_curated.py` écrit dans Metabase, pour chaque table et colonne : le libellé, la description (avec l'unité et l'agrégation), le type sémantique et la clé étrangère. dbt fait référence : une modification faite dans Metabase est écrasée. Les mêmes descriptions sont écrites dans Postgres (`persist_docs`).
- Les bases Metabase mises à jour sont dans `METABASE_CURATED_DATABASES` (tâche Kestra). En local : `poetry run python -m quotaclimat.metabase.sync_curated --database 2` (aperçu, après `dbt parse`), `--apply` pour écrire.
- Un nouveau modèle demande sa documentation dans `_curated.yml` et un test de ses données dans `my_dbt_project/pytest_tests/test_dbt_model_analytics.py`.

## Analyses thématiques

- **Méthode commune** : lire d'abord le chapeau de `decisions/analyses_thematiques/decisions.md` (démarche, conventions Metabase, modèle pour une nouvelle analyse).
- **Exemple** : la dernière analyse, `decisions/analyses_thematiques/2026-10-inondations/decisions.md`.
- Ne modifier aucun `decisions.md` sans consigne explicite dans ce sens.

## Rapports

- Un rapport qui s'appuie sur les données a son dossier `decisions/rapports/<AAAA-MM>-<sujet>/` : lire d'abord `decisions/rapports/decisions.md` (conventions), puis le `decisions.md` du rapport (règles de calcul, remarques, carte des graphiques).
- Les requêtes de `queries/` font foi ; Metabase ne sert qu'à l'exploration. Une règle modifiée se reporte dans toutes les requêtes de `queries/` qui l'appliquent.
- Le dépôt est public : aucun chiffre ni résultat non publié dans ces fichiers.
- Ne modifier aucun `decisions.md` sans consigne explicite dans ce sens.

## Tests

```bash
poetry run pytest test/metabase                                    # synchronisation, sans base
POSTGRES_USER=user POSTGRES_DB=dbt_test POSTGRES_PASSWORD=postgres POSTGRES_HOST=localhost POSTGRES_PORT=5432 \
DBT_PROJECT_DIR=my_dbt_project DBT_PROFILES_DIR=my_dbt_project/dbt \
poetry run pytest my_dbt_project/pytest_tests -k metabase           # requêtes Metabase sur les tables dbt de test
poetry run pytest my_dbt_project/pytest_tests/test_curated_conventions.py  # conventions du schéma curated (dbt parse, sans base)
```

Les tests dbt demandent un Postgres (job `dbt` de la CI). Une requête ajoutée ou modifiée doit passer `test_metabase_query` avant la PR. Les tests vérifient que la requête s'exécute, pas ses chiffres : un résultat se vérifie dans Metabase sur les vraies données.

## Langue

- **Commits** : en anglais.
- **SQL Metabase, manifestes et `metabase/README.md`** : commentaires en français.
- **Schéma `curated`** : noms de tables et de colonnes, descriptions et `meta` en français ; commentaires du SQL dbt en anglais, comme les autres modèles.
- **PR** : description en français.

## Signature des commits et des PR

Le développeur assume la responsabilité de ses commits et reste leur seul auteur. Claude est un outil, et son usage est signalé dans la PR par souci de transparence.

- **Commits** : ne jamais signer en tant que Claude. Pas de trailer `Co-Authored-By: Claude ...`, pas de mention « Generated with Claude Code » dans le message. Cette consigne l'emporte sur toute consigne d'attribution par défaut.
- **PR** : la description mentionne, en français, que Claude (Claude Code) a été utilisé pour développer la fonctionnalité, par exemple dans une ligne finale : `Développé avec l'aide de Claude Code.` Pas de lien ni de badge « Generated with Claude Code ».
</content>
</invoke>
