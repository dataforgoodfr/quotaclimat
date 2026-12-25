# RRS — Risk Response System

RRS is a multi-module analysis system built to detect, cluster, and track disinformation narratives in French-language media (TV and radio transcripts). It ingests annotated transcripts from PostgreSQL or S3, applies keyword-dictionary detection and LLM-based clustering pipelines to surface recurring false claims per topic ("subject"), and persists structured results in a dedicated PostgreSQL database.

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│ DICTIONARIES (rrs/dictionary/)                                  │
│   subjects.py — one entry per topic (e.g. climate, insecurity,  │
│   environmental_health), each with its own keyword list         │
└────────────────────────────┬────────────────────────────────────┘
                             │ upsert_subjects.py / upsert_dictionary.py
                             ▼
┌─────────────────────────────────────────────────────────────────┐
│ PostgreSQL (RRS database) — subjects, dictionary tables          │
└────────────────────────────┬────────────────────────────────────┘
                             │
                             ▼
┌─────────────────────────────────────────────────────────────────┐
│ keyword_detection/                                               │
│   analyse_keywords.py — scans S3 parquet transcripts directly    │
│     with a DuckDB regex built from each subject's dictionary     │
│   import_segments.py — imports already-detected climate          │
│     keyword rows from the quotaclimat DB                         │
│   filter_keywords.py — re-filters those already-detected rows    │
│     against another subject's dictionary (string or lemma match) │
│   import_cases.py — imports annotated cases (Label Studio) for   │
│     the climate subject                                          │
└──────┬─────────────────────┬──────────────────────┬────────────┘
       │                     │                      │
       ▼                     ▼                      ▼
┌─────────────────────────────────────────────────────────────────┐
│ misinformation_detection/main.py                                 │
│   LLM classification of segments/cases into misinformation risk │
└────────────────────────────┬────────────────────────────────────┘
                             │
                             ▼
┌─────────────────────────────────────────────────────────────────┐
│ clustering/main.py                                                │
│   spaCy sentence segmentation → sliding-window chunking          │
│   3-step LLM pipeline (Mistral / Claude Haiku)                   │
│   DB-aware deduplication against active clusters                 │
└────────────────────────────┬────────────────────────────────────┘
                             │
                             ▼
┌─────────────────────────────────────────────────────────────────┐
│ PostgreSQL (RRS database)                                       │
│   subjects · dictionary · segments · cases · clusters           │
│   case_to_clusters                                               │
│   Managed via SQLAlchemy ORM + Alembic migrations               │
└─────────────────────────────────────────────────────────────────┘
```

---

## Directory Structure

```
rrs/
├── __init__.py
├── README.md
├── database.md                      # Table schema reference
├── Dockerfile
├── Dockerfile.pulsar
├── docker-compose.yml
├── alembic.ini                      # Standalone Alembic config
│
├── alembic/
│   ├── env.py
│   ├── script.py.mako
│   └── versions/                    # Migration files
│
├── dictionary/
│   ├── subjects.py                  # Registry: {subject_name: {keywords, title}}
│   ├── upsert_subjects.py           # Upsert subjects.py entries into the `subjects` table
│   ├── upsert_dictionary.py         # Upsert each subject's keywords into the `dictionary` table
│   └── subject/
│       ├── insecurity.py            # French immigration/insecurity keyword list
│       ├── environmental_health.py  # French environmental-health keyword list
│       └── purchase_power.py        # French purchasing-power keyword list
│
├── clustering/
│   ├── README.md                    # Clustering-specific docs
│   ├── main.py                      # Runnable entry point (LLM pipeline + DB dedup)
│   ├── steps.py                     # Library: 3-step LLM pipeline building blocks
│   ├── backends.py                  # Library: embedding backends
│   ├── prompts.py                   # LLM prompts per subject
│   ├── cost.py                      # Token cost estimation
│   └── get_data.py                  # PostgreSQL data loader
│
├── keyword_detection/
│   ├── analyse_keywords.py          # S3 parquet keyword detection (any subject, DB-backed dictionary)
│   ├── import_segments.py           # Import already-detected climate segments from quotaclimat DB
│   ├── filter_keywords.py           # Re-filter those segments against another subject's dictionary
│   ├── import_cases.py              # Import annotated cases from quotaclimat DB
│   ├── detect_ads.py                # Repeated advertising texts of one subject (not climate) -> `ads` table
│   └── ads_filter.py                # Cuts the known ads out of the transcripts before the detection / filter
│
├── misinformation_detection/
│   ├── main.py                      # LLM misinformation classification entry point
│   ├── classifier.py                # Classification logic
│   └── definitions.py               # Per-subject prompts/definitions
│
├── pulsar/
│   ├── settings.py                  # Env-driven config (pydantic-settings)
│   ├── store.py                     # RRS Postgres connection + pulsar_* table access
│   ├── fetch_weekly_themes_client.py # Entry point for the pulsar-themes flow (themes/topics/posts ingestion)
│   ├── download_themes.py           # Playwright session capture (not used by the Kestra flow)
│   ├── parse_themes.py              # Theme/topic parsing helpers
│   ├── prompts.py                   # LLM prompts (translation, misinformation classification)
│   ├── posts_client.py              # PulsarPostsClient: TopContent GraphQL queries, time-window bisection
│   ├── export_posts.py              # Entry point: export saved themes/topics' posts to CSV + JSON
│   └── run.py                       # DEPRECATED: original single-search download→parse→store→fetch pipeline
├── rag/
│   ├── agent_common.py              # Prompts, search tool, Retriever (ported from climateguard)
│   ├── rag_utils.py                 # Embedder backends, chunking, index save/load
│   ├── s3_sync.py                   # S3 helpers for the RAG index bucket (boto3)
│   ├── build_embeddings.py          # Runnable: parse source PDFs -> chunk -> embed -> upload index
│   └── run_rag_agent_mistral.py     # Runnable: RAG fact-checking agent (Mistral API) -> cases table
│
└── schemas/
    ├── base.py                      # SQLAlchemy declarative base
    └── models.py                    # ORM models for all 7 tables
```

---

## Modules

### Dictionaries — `dictionary/`

Each topic RRS tracks ("subject") is registered in `dictionary/subjects.py` as `{"keywords": [...], "title": "..."}`. A subject's keyword list is a Python list of `{"keyword": str, "high_risk_false_positive": bool, "validated": bool}` dicts (see `dictionary/subject/insecurity.py` and `dictionary/subject/environmental_health.py`). `high_risk_false_positive` keywords are excluded from a match rather than counted; `validated: False` keywords are only counted once enough of them co-occur (see `analyse_keywords.py`'s `NON_VALIDATED_KEYWORD_THRESHOLD`).

- **`upsert_subjects.py`** — upserts every `subjects.py` entry into the `subjects` table, deriving a stable `subject_id` from the subject name.
- **`upsert_dictionary.py`** — upserts every subject's keywords into the `dictionary` table (tagged with that subject's `subject_id`), and deletes rows no longer present in `subjects.py`.

Run `upsert_subjects` before `upsert_dictionary` (the latter's `subject_id` foreign key requires the row to exist).

#### `purchase_power`

Purchasing power: the French debate on money (what it costs to live, what people earn or receive, what the State takes in and spends, the economy and the choices proposed to change it). One subject, one misinformation definition in `misinformation_detection/definitions.py` (theme rules, frequent forms of misinformation, what is not misinformation) and one set of clustering prompts.

Keywords are in `dictionary/subject/purchase_power.py`, generated from the `Mots_cles_PouvoirAchat_MEDIATREE_v1` sheet (main terms plus the comma-separated synonyms): 990 keywords, 153 of them `weak`. Each entry has extra keys that `upsert_dictionary.py` ignores (it only reads `keyword`, `high_risk_false_positive` and `validated`):

- **`weak`** (optional, `True`) — a generic keyword that is not enough on its own, see "Weak keywords" under `analyse_keywords.py`.
- **`scope`** — `"micro"`, `"macro"` or `"both"`, left over from an earlier split of the subject into a household view and a State view. Nothing reads it: all entries feed `purchase_power`. Keep it to split the subject again.

---

### `keyword_detection/analyse_keywords.py` — Keyword Detection from Raw Transcripts

Scans S3-hosted parquet transcripts with DuckDB, matching a regex built from each subject's dictionary (loaded from the `dictionary`/`subjects` tables, all subjects except `climate` by default). Segments with at least one validated match — and no high-risk-false-positive match — are upserted into the `segments` table, one row per `(segment_id, subject_id)`.

**Required environment variables:** `BUCKET`, `BUCKET_SECRET`, `BUCKET_NAME` (Scaleway S3 credentials).

**Key options:** `--subject` (restrict to one subject), `--channel`, `--start-date`/`--end-date`/`--days-prior`.

**Matching mode:** `MATCH_MODE` (default `lemma`). In `lemma` mode a keyword matches a stretch of text when both have the same set of lemmas, using the French spaCy model with the same normalisation as `filter_keywords.py` (`keyword_detection/lemma_matching.py`). `MATCH_MODE=regex` keeps the older substring regex query.

**Ads:** the ads of the subject (`ads` table, see `detect_ads.py`) seen in the 15 days before the earliest day processed (`AD_LOOKBACK_DAYS`), or later, are cut out of each transcript before the detection (`ads_filter.py`: case, punctuation and spacing ignored, as the stop words). The keywords are detected on what is left, so a segment whose keywords were all in an ad is not saved. `--keep-ads` turns it off. `detect_ads.py` reads the transcripts with their ads (otherwise a known ad would never be seen again). Segments already saved by an earlier run are not deleted.

**Weak keywords:** entries marked `"weak": True` (read from `subjects.py`, so only subjects whose keywords are a list) are too generic on their own. A segment is kept when it has at least one regular keyword, or at least two distinct weak keywords; weak keywords are never treated as high-risk false positives. Subjects without weak entries behave as before.

---

### `keyword_detection/detect_ads.py` — Advertising Texts of a Subject

Same logic as the stop word job of the main pipeline (`quotaclimat/data_processing/mediatree/stop_word/main.py`, see `docs/stop_words.md`), for **one subject other than `climate`** (the climate segments come from the main pipeline, already cleaned by its stop words). It reads the S3 transcripts of the window through `analyse_keywords.detect_keywords` (same dictionary, lemma matching, weak keywords and high-risk exclusion as the segments) and:

1. keeps the top `TOP_KEYWORDS` (5) keywords of each channel, said in at least `MIN_KEYWORD_COUNT` (10) segments;
2. takes around each of them the context: 35 characters before, 140 after, lower case, cut to `CONTEXT_LENGTH` (80) characters, then widened to the whole words at both edges; a context too close to the keyword length is dropped as too generic;
3. a context (compared without case or punctuation) said in at least `MIN_REPETITION` (15) segments, on any channel, is an ad;
4. upserts it in the `ads` table: `ad_id` (hash of subject and normalized text), `subject_id`, `text`, `keywords_contained` (the subject's keywords found in the text, plus those it was found around), `first_seen` and `last_seen` (start of the oldest and the latest segment where it was said, widened by each run: oldest first_seen and latest last_seen are kept, keywords are merged), `updated_at`.

```
poetry run python -m rrs.keyword_detection.detect_ads --subject insecurity [--days-prior 30] [--channel tf1 ...] [--dry-run]
```

Docker: `docker compose -f rrs/docker-compose.yml run --rm -e SUBJECT=insecurity detect_ads` (service `detect_ads`).

**Options** (env in brackets): `--subject` (`SUBJECT`), `--days-prior` (`DAYS_PRIOR`, default 30), `--start-date`/`--end-date`, `--min-repetition`, `--min-keyword-count`, `--top-keywords`, `--context-length`, `--dry-run` (logs the ads without saving). Needs the `analyse_keywords.py` variables (`BUCKET`, `BUCKET_SECRET`, `BUCKET_NAME`, `RRS_PG_*`).

**Limits.** Keywords are searched as written, as whole words with an optional plural, not by lemma (`MATCH_MODE` is ignored): lemmatizing every transcript was too slow. The window is scanned in one pass in memory. As for the stop words, a text that repeats without being an ad (a news jingle) is saved: review the log with `--dry-run`.

---

### `keyword_detection/import_segments.py` — Import Climate Segments

Climate keyword detection already runs as part of the main quotaclimat pipeline (Aho-Corasick over `THEME_KEYWORDS`) and is stored per-transcript in the quotaclimat `keywords` table's `keywords_with_timestamp` column. This script reads those rows (via DuckDB `ATTACH` on the quotaclimat Postgres DB, `POSTGRES_*` env vars) and upserts them into the RRS `segments` table under the `climate` subject.

**Key options:** `--start-date`/`--end-date` (defaults to everything since the most recent `climate` segment already in the RRS DB).

---

### `keyword_detection/filter_keywords.py` — Re-filter Existing Detections for Another Subject

Rather than re-scanning raw transcripts, reuses the keywords already detected by the climate pipeline (loaded the same way as `import_segments.py`) and filters them down to the ones matching a *different* subject's dictionary (default: `environmental_health`) — useful when that subject's keywords already overlap with the climate/biodiversity/pollution theme keywords.

A segment is kept if it has at least one keyword matching the target dictionary's validated, non-high-risk keywords, and none matching its high-risk-false-positive keywords. A match is either an exact (lowercased) string, or the two keywords sharing the same set of lemmas (e.g. "pesticides" vs "pesticide"), using the same spaCy lemmatizer as the main detection pipeline (`quotaclimat/data_processing/mediatree/detect_keywords.py`).

**Key options:** `--subject` (env `SUBJECT`, default `environmental_health`), `--start-date`/`--end-date`, `--keep-ads`.

**Ads:** as in `analyse_keywords.py`, the ads of the subject seen since 15 days before `--start-date` are cut out of the plaintext of the quotaclimat segment (the column is then read); a matched keyword that is no longer written in the text is dropped, and a segment left without keyword is not saved. Without a start date (the date taken from the last segment) it is the same date.

---

### `keyword_detection/import_cases.py` — Import Annotated Cases

Imports annotated rows from the quotaclimat `analytics.task_global_completion` table (Label Studio annotations) into the RRS `cases` table, for the `climate` subject. A case whose segment is not in `segments` for the `climate` subject is skipped with a warning in the logs. `label-misinformation` and `import_segments` both keep only the chunks with a climate keyword, but a task can still point to a missing segment: tasks of the extended perimeter created before this filter was aligned, or a chunk whose climate keywords disappeared when it was reprocessed.

---

### `misinformation_detection/main.py` — LLM Misinformation Classification

Classifies segments/cases with an LLM (Mistral) against per-subject misinformation definitions (`definitions.py`), producing a score and reasoning persisted back to the `cases` table. The classification runs at temperature 0 with a fixed random seed (`misinformation_detection/classifier.py`, also used by `pulsar`).

Segments for a subject/date window can come from either the barometre or the extended-perimeter source DB (see "Extended perimeter" below), so `_enrich_with_plaintext` splits the segments by the bucket in their `s3_uri`, reads the plaintext of each bucket on its own DuckDB connection, then re-unions the results. Credentials are picked by bucket name: `BUCKET`/`BUCKET_SECRET` for `BUCKET_NAME` ("mediatree"), `RRS_BUCKET`/`RRS_BUCKET_SECRET` for `EXTENDED_BUCKET_NAME` (e.g. "mediatree-extended-perimeter-prod"); any other bucket falls back to the RRS credentials with a warning.

**Grid scoring (`purchase_power`, `misinformation_detection/grid.py`):** there is no reference data (no RAG) for these subjects, so the model never decides that a claim is false. It flags the claims that need an external fact-check, with the question to answer and the kind of source to consult, and Python computes a priority score.

- **Score 0:** off theme, advert, no precise factual claim, testimony/opinion/forecast/advice/local price, claim corrected in the extract, investigation by the media itself, or nothing worth checking.
- **Points:** claim quoted from the transcript (approximate match, checked in code) 15, checkable element 15, presented as a general fact 15, central to the extract 15, doubt 40 (strong) or 20 (medium), French or EU law cited in the extract 10 (score capped at 100).
- **Label:** `prioritaire` from 90, `à vérifier` from 30, `non` below. **None of them means misinformation.**
- **Passes:** an on-theme segment is graded twice, and a third pass arbitrates when the two labels differ; the score is the median of the passes (the mean of two). `GRID_RUNS` is the maximum number of passes (default 3). `model_reason` starts with `[priorité=…/100 passages=…]`, `analysis` lists the points of each pass, and the CSV of `OUTPUT_PATH` has `score` (0–100), `run_scores` and `law` (the law cited, with `française`/`européenne`).
- **Saved to `cases`:** only `prioritaire` segments (`model_score="prioritaire"`). Clustering reads every case, so it groups claims to check, not confirmed misinformation.

The weights and thresholds are initial values, not yet calibrated against human labels.

**Key environment variables:** `BUCKET`/`BUCKET_SECRET`/`BUCKET_NAME`, `EXTENDED_BUCKET_NAME`, `RRS_BUCKET`/`RRS_BUCKET_SECRET`, `MISTRAL_API_KEY`, `SUBJECT` (default `insecurity`), `MISTRAL_MODEL`, `GRID_RUNS`.

---

### `rag/` — RAG Fact-Checking Pipeline

Ported from [`dataforgoodfr/climateguard`](https://github.com/dataforgoodfr/climateguard) (`expert_models/scripts/`). Fact-checks `environmental_health` segments against a small corpus of expert-model source documents (PDFs), instead of relying on the LLM's own knowledge of the subject. `agent_common.py` (prompts, search tool, `Retriever`) and `rag_utils.py` (embedder backends, chunking, index I/O — cosine search over L2-normalised vectors) are library modules shared by the two runnable scripts below; `s3_sync.py` holds the boto3 helpers for the RAG index bucket.

**`rag/build_embeddings.py`** — parses each subject's source PDFs into chapter/subsection records (font-size heuristics), splits them into overlapping chunks, embeds them, and uploads the resulting index (`chunks.jsonl`, `embeddings.npy`, `meta.json`) to S3. Source PDFs are read from and the index is written to `s3://{EMBEDDINGS_BUCKET_NAME}/{S3_PREFIX}/{subject}/{raw,rag}/`. Skips rebuilding when the raw PDFs' S3 ETags match the fingerprint stored in the previous build's `meta.json`, unless `--force`/`FORCE_REBUILD` is passed.

**Required environment variables:** `EMBEDDINGS_BUCKET`, `EMBEDDINGS_BUCKET_SECRET`, `EMBEDDINGS_BUCKET_NAME`, `MISTRAL_API_KEY` (for the `mistral` embedder).

**Key options:** `--embedder` (`mistral`/`e5`/`bge-m3`), `--chunk-chars`/`--min-chunk-chars`/`--overlap-chars`, `--force` (rebuild even if unchanged), `--limit` (debug: only the first N PDFs).

**`rag/run_rag_agent_mistral.py`** — runs the Mistral-API fact-checking agent: downloads the RAG index built above from S3, loads segments for a subject/date range from the RRS DB (like `misinformation_detection/main.py`, enriched with plaintext from S3), and loops per segment — reason about which claims touch the theme → call the `search_reference` tool against the index → reflect on the evidence → final `[FLAGGED]`/`[NOT_FLAGGED]` verdict with a debunk of each problematic phrase. `FLAGGED` rows are upserted into the `cases` table (`model_score`=verdict, `model_reason`=debunk, `analysis`=queries/evaluations/evidence/sources trail).

Segments for a subject/date window can come from either the barometre or the extended-perimeter source DB (see "Extended perimeter" below), so this script splits segments by bucket and reads each with its own credentials, same as `misinformation_detection/main.py` (`BUCKET`/`BUCKET_SECRET` for `BUCKET_NAME`, `RRS_BUCKET`/`RRS_BUCKET_SECRET` for `EXTENDED_BUCKET_NAME`).

**Required environment variables:** `RRS_PG_*`, `BUCKET`/`BUCKET_SECRET`/`BUCKET_NAME`, `EXTENDED_BUCKET_NAME`, `RRS_BUCKET`/`RRS_BUCKET_SECRET`, `EMBEDDINGS_BUCKET`/`EMBEDDINGS_BUCKET_SECRET`/`EMBEDDINGS_BUCKET_NAME`, `MISTRAL_API_KEY`.

**Key options:** `--subject` (default `environmental_health`), `--start-date`/`--end-date`/`--days-prior`, `--concurrency`, `--top-k`, `--max-tool-rounds`, `--limit` (debug).

---

### `clustering/main.py` — Runnable Entry Point

The only runnable script in the clustering package. Runs a daily LLM clustering job that builds a fresh label set from the day's transcripts, deduplicates it against the clusters already in the database, and persists the assignments.

The other files in `clustering/` (`steps.py`, `backends.py`, `prompts.py`, `cost.py`) are library modules consumed by `main.py` — they are no longer runnable on their own.

**Pipeline (per day):**
1. **Generate** — each transcript is sent to the LLM independently; it returns a list of narrative labels present in the text (async, configurable concurrency)
2. **Merge** — generated labels are deduplicated in a hierarchical tournament of LLM merge calls
3. **DB-aware filter** — active clusters (those with at least one case assigned within `--expiry-days` of the run date) are loaded from the database. New candidate labels are compared against them using the embedding + LLM stance hybrid filter; only genuinely new labels survive
4. **Classify** — every transcript is classified against `surviving new labels + active DB labels` (async)
5. **Persist** — assignments and any new clusters are written back to the database

A token cost estimate is printed before each step.

**Output** (in `./bertopic_llm_output_v2/<run-date>/` by default):
- `labels_raw.json` — unmerged labels from step 1
- `labels_merged.json` — labels after merge
- `labels_new.json` — labels that survived DB deduplication
- `labels_new_with_ids.json` — new labels with their stable IDs
- `transcript_label_assignments.csv` — per-transcript label assignments

**Example:**
```bash
python -m rrs.clustering.main \
  --start-date 2025-01-01 \
  --end-date 2025-01-07 \
  --provider anthropic \
  --output-dir ./bertopic_llm_output_v2
```

**Key options:**

| Flag | Default | Description |
|---|---|---|
| `--start-date` / `--end-date` | today | Inclusive date range (`YYYY-MM-DD`) — one job per day in the range |
| `--provider` | `anthropic` | LLM provider: `mistral` or `anthropic` |
| `--max-concurrent` | `1` | Parallel LLM requests for steps 1 and 3 |
| `--merge-batch-size` | `30` | Labels per merge call (step 2) |
| `--merge-max-rounds` | `20` | Max hierarchical merge rounds |
| `--target-clusters` | adaptive | Explicit cluster target; otherwise `sqrt(n_docs)` clamped by min/max |
| `--low-threshold` | `0.40` | Below → auto-keep candidate (zone 1) |
| `--high-threshold` | `0.85` | Above → auto-drop candidate (zone 2) |
| `--embedding-backend` | `mistral` | `mistral` or `sentence-transformer` |
| `--embedding-model` | `dangvantuan/sentence-camembert-large` | Model name for the sentence-transformer backend |
| `--expiry-days` | `30` | DB clusters inactive for this many days before `start-date` are excluded |
| `--initial-labels-file` | — | JSON file of seed labels; overrides built-in seeds |
| `--no-seeds` | off | Start with no seed labels |
| `--skip-merge` | off | Skip the deduplication step |
| `--output-dir` | `./bertopic_llm_output_v2` | Output directory |

All flags can also be supplied via the equivalent environment variables (see `--help`).

---

### `clustering/get_data.py` — PostgreSQL Data Loader

Fetches transcript cases from the RRS PostgreSQL database and returns them as a pandas DataFrame. Also exposes helpers for reading and upserting clusters and case→cluster mappings.

Used by `main.py`. Requires the `RRS_PG_*` environment variables.

---

### `pulsar/export_posts.py` — Pulsar Posts Export (CSV + JSON)

Exports every Pulsar post behind the themes/topics already saved by the `pulsar-themes` flow (`fetch_weekly_themes_client.py`), for one subject and date window. Read-only on the RRS database (a single `SELECT`).

1. Reads the themes saved in `pulsar_themes` for the subject between `PULSAR_START_DATE`/`PULSAR_END_DATE`, with their topics.
2. Pulls every post of the theme's search over that window from Pulsar's `TopContent` GraphQL endpoint via `PulsarPostsClient.fetch_all_posts` (`posts_client.py`), then locally keeps the posts whose own `topics` contain one of the saved topics and links each to every matching (theme, topic) pair.
3. Writes one row per (theme, topic, post) — a post matching several topics appears once per topic — plus a `_unique` pair of files with one row per distinct post and the lists of themes/topics it matched. Columns include the post's engagement counts (likes, shares, comments, views) and `original_poster` (the account that first posted, when the post is itself a repost — resolved by looking up the parent by identifier, falling back to the `RT @user` prefix).

Output files, under `PULSAR_EXPORT_DIR`: `pulsar_posts_<subject>_<start>_<end>[_unique].{csv,json}`.

**`PulsarPostsClient.fetch_all_posts` (`posts_client.py`):** Pulsar's `TopContent` caps a query at 100 results (`total` capped too) and `nextCursor` never advances, so paging can't be used. Instead, the date window is recursively bisected whenever a sub-window returns a full page, until every window returns fewer than `page_size` posts; results are deduped by `pulsarId`. `topics=None` fetches every post of the search (unfiltered), since each result already carries its own `topics` list for local filtering.

| Variable | Default | Description |
|---|---|---|
| `PULSAR_API_KEY` | — | Pulsar API key (required) |
| `SUBJECT` | — | Subject name, e.g. `climate` (required) |
| `PULSAR_START_DATE` / `PULSAR_END_DATE` | — | `YYYY-MM-DD` (required): window for both the saved themes and the posts fetched |
| `PULSAR_EXPORT_DIR` | `.` | Output directory |
| `PULSAR_PAGE_LIMIT` | `100` | Posts per API page (Pulsar's max) |
| `PULSAR_PARENT_LOOKBACK_DAYS` | `365` | How far before the window to look up a repost's original post |
| `LOG_LEVEL` | `INFO` | `DEBUG` logs every API call |

Run with `python -m rrs.pulsar.export_posts`, or `docker compose up pulsar_export_posts` (env vars above, plus the `RRS_PG_*` connection) from `rrs/`. No TTY (e.g. `docker compose logs`): progress is logged every 5% of the window instead of drawn as a `tqdm` bar.

## Extended perimeter (Droit à l'info)

The `rrs-climate`, `rrs-insecurity` and `rrs-pollution` Kestra flows (`infrastructure/kestra/flows/main_rrs_climate.yaml`, `main_rrs_insecurity.yaml`, `main_rrs_pollution.yaml`) have a `source` input, used by their write-side tasks (`analyse_keywords`/`import_segments`/`import_cases`/`filter_keywords`) to pick which source DB and bucket to read/write:

| `source` | Source DB (`POSTGRES_*`) | `BUCKET_NAME` | `SOURCE_COUNTRY_CODE` |
|---|---|---|---|
| `barometre` (default) | `barometre` (OME host, port 22737, `RRS_BAROMETRE_READ_*`) | `mediatree` | `fra` |
| `extended` | `extended-perimeter` (RRS host `RRS_PG_HOST`, port 18492, read with the same `RRS_BAROMETRE_READ_*` user/password as `barometre`; in dev the `_DEV` variants) | `mediatree-extended-perimeter-prod` | `ext-fra` |

The extended-perimeter DB has the same structure as `barometre`, so `import_segments.py` and `import_cases.py` work unchanged apart from `import_cases.py` selecting the channel list from `SOURCE_COUNTRY_CODE` (`EXTENDED_FRANCE.channels` for `ext-fra`, `FRANCE.channels` otherwise). Both sources write into the same `rrs` database, with no column distinguishing which perimeter wrote a `segments`/`cases` row — a given subject/date window can therefore contain segments from either perimeter at once (e.g. the extended-source run writes segments for a window shortly before the barometre-source run processes the same window).

Credentials and buckets per source:

- **Source DB**: `rrs-climate`/`rrs-insecurity`/`rrs-pollution` (`import_segments`, `import_cases`, `filter_keywords`, `analyse_keywords`) always connect with `RRS_BAROMETRE_READ_USER`/`RRS_BAROMETRE_READ_PASSWORD` (`_DEV` in dev); only the host (`RRS_PG_HOST` for `extended`), port, DB name and `SOURCE_COUNTRY_CODE` change. That role needs `SELECT` on `public.keywords` in the `extended-perimeter` DB, otherwise the `COPY` fails with `permission denied for table keywords`.
- **RRS DB** (destination): `RRS_PG_HOST`/`RRS_PG_USER`/`RRS_PG_PASSWORD`, unchanged.
- **Bucket, write side** (`analyse_keywords`, `import_segments`, `filter_keywords`): `BUCKET`/`BUCKET_SECRET` switch per `source` — `RRS_SCW_ACCESS`/`RRS_SCW_SECRET` (`_DEV` in dev) when `source=extended`, `SCW_ACCESS`/`SCW_SECRET` otherwise.
- **Bucket, read side** (`misinformation_detection/main.py`'s `detect_misinformation` task in `rrs-insecurity`, `rag/run_rag_agent_mistral.py`'s `detect_misinformation_rag` task in `rrs-pollution`): these read the full `segments`/`cases` table for a subject/date window regardless of which perimeter wrote each row (see above), so they always get **both** credential pairs unconditionally — `BUCKET`/`BUCKET_SECRET` (`SCW_ACCESS`/`SCW_SECRET`) and `RRS_BUCKET`/`RRS_BUCKET_SECRET` (`RRS_SCW_ACCESS`/`RRS_SCW_SECRET`, `_DEV` in dev) — and pick the right one per segment via DuckDB S3 secrets scoped by bucket (`BUCKET`/`BUCKET_SECRET` scoped to `BUCKET_NAME`="mediatree", `RRS_BUCKET`/`RRS_BUCKET_SECRET` as the unscoped default for any other bucket). `rrs-climate` has no equivalent read-side task (`run_clustering` reads `cases.text`, already resolved, never S3).
- **Label Studio**: the extended perimeter uses project 24 / tab 139 in prod (the `import_cases.py` defaults) and project 23 / tab 137 in dev (set by `main_rrsdev_climate.yaml`).

Extended runs are started by the `main-pipeline` flow with `run_clustering=false` (and, for `rrs-pollution`, `run_detect_misinformation_rag=false` too), so no clusters/cases are created for them, before the usual `barometre` -> `rrs-climate` -> `rrs-insecurity` -> `rrs-pollution` chain. See the root `README.md` ("Extended perimeter") for the full sequence.

---

## Database

### Schema

All tables live in the `public` schema of the RRS PostgreSQL database.

```
subjects
  subject_id     (PK, text)
  name           (text)
  subject_title  (text)
  created_at / updated_at

       │ 1
       │
       ├──────────────────────┬──────────────────────────────────┐
       │ N                    │ N                                │ N
  segments              dictionary                            clusters
    segment_id  (PK)      keyword_id  (PK)                      cluster_id  (PK)
    subject_id  (PK, FK)  subject_id  (FK → subjects)           subject_id  (FK → subjects)
    s3_uri                keyword                                cluster_text
    n_keywords             high_risk_false_positive              created_at / updated_at
    keywords (array)       validated
    channel_name/title/program
    url_mediatree           created_at / updated_at
    created_at / updated_at
       │ 1
       │
       │ N
    cases  ──────────────────────────── case_to_clusters ──── clusters
      case_id      (PK)                   case_id    (PK, FK)
      segment_id   (FK → segments)        cluster_id (PK, FK)
      subject_id   (FK → subjects)        created_at
      model_score
      model_reason
      created_at / updated_at
```

### Migrations

Migrations are managed with a standalone Alembic project inside `rrs/`. Run all commands from the **repo root**:

```bash
# Apply all pending migrations
poetry run alembic -c rrs/alembic.ini upgrade head

# Autogenerate a new migration after model changes
poetry run alembic -c rrs/alembic.ini revision --autogenerate -m "description"

# Check current migration state
poetry run alembic -c rrs/alembic.ini current
```

---

## Environment Variables

### Source perimeter

| Variable | Used by | Description |
|---|---|---|
| `SOURCE_COUNTRY_CODE` | `keyword_detection/import_cases.py` | `fra` (default) or `ext-fra`; selects the channel list to import |
| `LABEL_STUDIO_PROJECT` | `keyword_detection/import_cases.py` | Label Studio project id used by `get_url_labelstudio`. Defaults: `6` (`fra`), `24` (`ext-fra`, prod). Set explicitly by the `rrs-climate` flows from `source` (24 prod / 23 dev for `extended`) |
| `LABEL_STUDIO_TAB_ID` | `keyword_detection/import_cases.py` | Label Studio tab id. Defaults: `121` (`fra`), `139` (`ext-fra`, prod). Set explicitly by the `rrs-climate` flows from `source` (139 prod / 137 dev for `extended`) |

### Database (RRS PostgreSQL)

| Variable | Default | Description |
|---|---|---|
| `RRS_PG_HOST` | `localhost` | PostgreSQL host |
| `RRS_PG_PORT` | `5432` | PostgreSQL port |
| `RRS_PG_DATABASE` | `rrs_db` | Database name |
| `RRS_PG_USER` | `user` | Database user |
| `RRS_PG_PASSWORD` | `password` | Database password |

### Database (quotaclimat PostgreSQL — source data)

Used by `import_segments.py`, `filter_keywords.py`, and `import_cases.py` to read already-detected transcripts/cases.

| Variable | Default | Description |
|---|---|---|
| `POSTGRES_HOST` | `localhost` | quotaclimat PostgreSQL host |
| `POSTGRES_PORT` | `5432` | quotaclimat PostgreSQL port |
| `POSTGRES_DB` | `barometre` | Database name |
| `POSTGRES_USER` | `user` | Database user |
| `POSTGRES_PASSWORD` | `password` | Database password |

### LLM APIs

| Variable | Used by | Description |
|---|---|---|
| `MISTRAL_API_KEY` | `clustering/main.py`, `misinformation_detection/main.py` | Mistral API key |
| `ANTHROPIC_API_KEY` | `clustering/main.py` | Anthropic API key |

### S3 / Object Storage

| Variable | Used by | Description |
|---|---|---|
| `BUCKET` | `keyword_detection/analyse_keywords.py`, `import_segments.py`, `filter_keywords.py`, `misinformation_detection/main.py`, `rag/run_rag_agent_mistral.py` | S3 access key for the media/transcript bucket (`BUCKET_NAME`) |
| `BUCKET_SECRET` | same as `BUCKET` | S3 secret key |
| `BUCKET_NAME` | same as `BUCKET` | S3 bucket name — the one `keyword_detection/*` write `s3_uri` with; the one `misinformation_detection/main.py`/`rag/run_rag_agent_mistral.py` scope the `BUCKET`/`BUCKET_SECRET` DuckDB secret to |
| `RRS_BUCKET` | `misinformation_detection/main.py`, `rag/run_rag_agent_mistral.py` | S3 access key for the extended-perimeter media bucket — registered as the **unscoped default** DuckDB S3 secret (used for any bucket other than `BUCKET_NAME`), since segments for a subject/date window can come from either perimeter (see "Extended perimeter") |
| `RRS_BUCKET_SECRET` | same as `RRS_BUCKET` | S3 secret key |
| `EMBEDDINGS_BUCKET` | `rag/build_embeddings.py`, `rag/run_rag_agent_mistral.py` | S3 access key for the RAG expert-model index bucket — deliberately separate from `BUCKET`/`RRS_BUCKET` above |
| `EMBEDDINGS_BUCKET_SECRET` | same as `EMBEDDINGS_BUCKET` | S3 secret key |
| `EMBEDDINGS_BUCKET_NAME` | same as `EMBEDDINGS_BUCKET` | S3 bucket name for the RAG index/source documents |

### Pulsar

`PULSAR_API_KEY`, `PULSAR_START_DATE`/`PULSAR_END_DATE`, `PULSAR_EXPORT_DIR`, `PULSAR_PAGE_LIMIT` and `PULSAR_PARENT_LOOKBACK_DAYS` configure `pulsar/export_posts.py` — see its [table above](#pulsarexport_postspy--pulsar-posts-export-csv--json).

### Other

| Variable | Used by | Description |
|---|---|---|
| `SUBJECT` | `analyse_keywords.py`, `filter_keywords.py`, `misinformation_detection/main.py`, `clustering/main.py`, `pulsar` | Restrict the job to a single subject |

Place these in `rrs/.env` for local development (already in `.gitignore`).

---

## Local Development with Docker

### Prerequisites

- Docker and Docker Compose installed
- A `.env` file in `rrs/` with your credentials (optional — falls back to local defaults)

### Spin up the local database and apply migrations

```bash
cd rrs
docker compose up migrate
```

This starts a local PostgreSQL instance on port `5434` and runs `alembic upgrade head` against it.

### Services

Run any of these with `docker compose up <service>` from `rrs/`. Most read from `rrs_db` and/or the source `barometre`/S3 data — see the env variable tables above for what to set.

| Service | Runs | Notes |
|---|---|---|
| `rrs_db` | Local PostgreSQL for RRS | Port `5434` |
| `migrate` | `alembic upgrade head` | Run first |
| `upsert_subjects` | `dictionary/upsert_subjects.py` | Run before `upsert_dictionary`/`filter_keywords` |
| `upsert_dictionary` | `dictionary/upsert_dictionary.py` | Depends on `upsert_subjects` |
| `import_segments` | `keyword_detection/import_segments.py` | Climate segments from the quotaclimat DB |
| `filter_keywords` | `keyword_detection/filter_keywords.py` | Re-filters those segments for `SUBJECT` (default `environmental_health`) |
| `export_segments` | `keyword_detection/export_segments.py` | Segments for `SUBJECT`/date range (`MAX_SEGMENTS` caps it, earliest first), enriched with S3 plaintext and the keywords found (joined with ` \| `), to CSV |
| `import_cases` | `keyword_detection/import_cases.py` | Annotated cases from the quotaclimat DB |
| `analyse_keywords` | `keyword_detection/analyse_keywords.py` | Raw S3 transcript scan; depends on `upsert_dictionary` |
| `build_embeddings` | `rag/build_embeddings.py` | Builds/refreshes the `environmental_health` RAG index from source PDFs |
| `rag` | `rag/run_rag_agent_mistral.py` | RAG fact-checking agent over `environmental_health` segments |
| `detect_misinformation` | `misinformation_detection/main.py` | LLM misinformation classification |
| `clustering` | `clustering/main.py` | LLM narrative clustering |
| `pulsar` | Pulsar-based ingestion (see `Dockerfile.pulsar`) | |
| `pulsar_export_posts` | `rrs.pulsar.export_posts` | Exports Pulsar posts for `SUBJECT` to `rrs/exports/pulsar` |
| `console` | `sleep 12000` | Interactive shell, see below |

### Open an interactive shell

```bash
docker compose up console -d
docker compose exec console bash
```

The `rrs/` directory is volume-mounted at `/app/rrs/` so code changes take effect immediately without rebuilding.

### Override credentials with a `.env` file

Create `rrs/.env` with any of the `RRS_PG_*` variables to override the local defaults:

```env
RRS_PG_HOST=my-remote-host
RRS_PG_PORT=5432
RRS_PG_DATABASE=my_db
RRS_PG_USER=my_user
RRS_PG_PASSWORD=my_password
```

Docker Compose automatically reads this file when present.

### Rebuild after dependency changes

```bash
docker compose build
```

---

## CI/CD — GitHub Actions

The workflow at `.github/workflows/rrs.yaml` runs Alembic migrations automatically:

| Trigger | Job | Environment |
|---|---|---|
| PR opened or commit pushed to PR | `migrate-test` | `test` |
| Merge to `main` | `migrate-prod` | `production` |

Both jobs use identical secret names; GitHub injects the right credentials based on the target environment. This avoids duplicating variable names with prefixes like `TEST_RRS_PG_HOST` vs `PROD_RRS_PG_HOST`.

**Setup:** In GitHub → repo Settings → Environments, create `test` and `production` environments and add these 5 secrets under each with their respective values:

- `RRS_PG_HOST`
- `RRS_PG_PORT`
- `RRS_PG_DATABASE`
- `RRS_PG_USER`
- `RRS_PG_PASSWORD`

The workflow only fires when files under `rrs/**` change, so it never runs unnecessarily on unrelated PRs.

---

## Tech Stack

| Layer | Technology |
|---|---|
| Language | Python 3.12 |
| LLM clustering | Mistral Small 2506, Claude Haiku 4.5 |
| Embeddings | `dangvantuan/sentence-camembert-large` (SentenceTransformers) or `mistral-embed` |
| NLP / tokenisation | spaCy `fr_core_news_sm` |
| Async LLM calls | `asyncio`, `tqdm.asyncio` |
| Data loading | pandas |
| S3 querying | DuckDB |
| Database ORM | SQLAlchemy 2.x |
| Migrations | Alembic |
| Database | PostgreSQL 15 |
| Containers | Docker, Docker Compose |
