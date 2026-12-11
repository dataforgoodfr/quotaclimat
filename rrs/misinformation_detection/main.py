import argparse
import asyncio
import logging
import os
from datetime import date, datetime, timedelta, timezone
from typing import Optional
from urllib.parse import quote

import duckdb
import pandas as pd
import psycopg
from dotenv import load_dotenv

from mistralai.client import Mistral
from rrs.dictionary.upsert_subjects import subject_id as make_subject_id
from rrs.misinformation_detection.classifier import PRICING, MisinfoResult, classify_one
from rrs.misinformation_detection.definitions import build_grid_prompt, build_system_prompt
from rrs.misinformation_detection.grid import (
    DEFAULT_GRID_RUNS,
    GRID_SUBJECTS,
    LABEL_PRIORITY,
    classify_with_grid,
)
from rrs.utils.generate_id import get_consistent_hash

load_dotenv(os.path.join(os.path.dirname(__file__), "..", ".env"))

logging.basicConfig(level=logging.INFO)

# ── S3 config ────────────────────────────────────────────────────────────────
# Segments loaded for a given subject/date range can come from either the
# barometre DB (bucket BUCKET_NAME, "mediatree") or the extended-perimeter DB
# (any other bucket). Segments are split by bucket in _enrich_with_plaintext:
# BUCKET/BUCKET_SECRET are used for BUCKET_NAME, RRS_BUCKET/RRS_BUCKET_SECRET
# for everything else.

REGION = "fr-par"
BUCKET_NAME = os.environ.get("BUCKET_NAME")
EXTENDED_BUCKET_NAME = os.environ.get("EXTENDED_BUCKET_NAME")


def _get_secret(name: str) -> str:
    value = os.environ.get(name, "")
    if value and os.path.exists(value):
        with open(value) as f:
            return f.read().strip()
    return value


# ── DB helpers ────────────────────────────────────────────────────────────────

def _rrs_conninfo() -> str:
    return (
        f"host={os.getenv('RRS_PG_HOST', 'localhost')} "
        f"port={os.getenv('RRS_PG_PORT', 5432)} "
        f"dbname={os.getenv('RRS_PG_DATABASE', 'rrs_db')} "
        f"user={os.getenv('RRS_PG_USER', 'user')} "
        f"password={os.getenv('RRS_PG_PASSWORD', 'password')}"
    )


def _rrs_dsn() -> str:
    user = quote(os.getenv("RRS_PG_USER", "user"), safe="")
    password = quote(os.getenv("RRS_PG_PASSWORD", "password"), safe="")
    host = os.getenv("RRS_PG_HOST", "localhost")
    port = os.getenv("RRS_PG_PORT", "5432")
    database = os.getenv("RRS_PG_DATABASE", "rrs_db")
    return f"postgresql://{user}:{password}@{host}:{port}/{database}"


# ── Segment loading ───────────────────────────────────────────────────────────

def load_segments(
    subject: str,
    start_date: date,
    end_date: date,
) -> pd.DataFrame:
    """Load segments from the RRS DB and enrich them with plaintext from S3."""
    sid = make_subject_id(subject)

    with psycopg.connect(_rrs_conninfo()) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT segment_id, channel_name, channel_title, channel_program,
                       start, s3_uri, n_keywords, keywords, url_mediatree
                FROM segments
                WHERE subject_id = %s
                  AND start >= %s
                  AND start < %s
                ORDER BY start
                """,
                (sid, start_date, end_date + timedelta(days=1)),
            )
            rows = cur.fetchall()
            cols = [desc[0] for desc in cur.description]

    if not rows:
        logging.warning(f"No segments found for subject '{subject}' in {start_date} – {end_date}.")
        return pd.DataFrame()

    segments = pd.DataFrame(rows, columns=cols)
    logging.info(f"Loaded {len(segments)} segment(s) from DB.")

    segments = _enrich_with_plaintext(segments)
    return segments


def _bucket_of(uri: str) -> str:
    return uri.removeprefix("s3://").split("/", 1)[0]


def _configure_s3(con: duckdb.DuckDBPyConnection, bucket: str) -> None:
    """Register a single (unscoped) S3 secret for `bucket`: the barometre
    credentials (BUCKET/BUCKET_SECRET) for BUCKET_NAME, the RRS credentials
    (RRS_BUCKET/RRS_BUCKET_SECRET) for EXTENDED_BUCKET_NAME. One connection per bucket avoids relying on
    DuckDB's prefix-based secret scope matching, which let "s3://mediatree"
    also match "s3://mediatree-extended-perimeter-prod"."""
    con.execute("INSTALL httpfs; LOAD httpfs;")

    if bucket == BUCKET_NAME:
        prefix = "BUCKET"
    elif bucket == EXTENDED_BUCKET_NAME:
        prefix = "RRS_BUCKET"
    else:
        logging.warning(
            f"Bucket '{bucket}' matches neither BUCKET_NAME nor EXTENDED_BUCKET_NAME; "
            "using the RRS credentials."
        )
        prefix = "RRS_BUCKET"
    access_key = _get_secret(prefix)
    secret_key = _get_secret(f"{prefix}_SECRET")
    con.execute(f"""
        CREATE OR REPLACE SECRET s3_bucket (
            TYPE S3,
            KEY_ID '{access_key}',
            SECRET '{secret_key}',
            REGION '{REGION}',
            ENDPOINT 's3.{REGION}.scw.cloud',
            URL_STYLE 'path'
        );
    """)


def _fetch_plaintext(bucket: str, uris: list, segments: pd.DataFrame) -> pd.DataFrame:
    """Read plaintext for the segments stored in one bucket."""
    con = duckdb.connect()
    try:
        _configure_s3(con, bucket)

        globs = [uri.rstrip("/") + "/*.parquet" for uri in uris]
        existing = con.sql(
            f"SELECT file FROM glob([{', '.join(repr(g) for g in globs)}])"
        ).fetchall()
        existing_files = [row[0] for row in existing]

        if not existing_files:
            logging.warning(f"No parquet files found in bucket '{bucket}' for the loaded segments.")
            return pd.DataFrame(columns=["segment_id", "plaintext"])

        file_list = ", ".join(repr(f) for f in existing_files)
        con.sql(
            f"CREATE OR REPLACE VIEW parquet_source AS "
            f"SELECT * FROM read_parquet([{file_list}], union_by_name=true)"
        )

        con.register("segments_lookup", segments[["segment_id", "channel_name", "start"]])
        return con.sql("""
            SELECT s.segment_id, p.plaintext
            FROM segments_lookup s
            JOIN parquet_source p
              ON p.channel_name = s.channel_name
             AND p.start = s.start
        """).df()
    finally:
        con.close()


def _enrich_with_plaintext(segments: pd.DataFrame) -> pd.DataFrame:
    """Join segments with S3 parquet files to retrieve plaintext for each segment.

    Segments can live in different buckets (barometre and extended perimeter):
    they are split by bucket, the text is read from each with its own
    credentials, then the results are re-unioned."""
    buckets = segments["s3_uri"].dropna().map(_bucket_of)
    if buckets.empty:
        segments["plaintext"] = None
        return segments

    texts = []
    for bucket in buckets.unique():
        in_bucket = segments["s3_uri"].map(
            lambda u: isinstance(u, str) and _bucket_of(u) == bucket
        )
        part = segments[in_bucket]
        logging.info(f"Reading plaintext for {len(part)} segment(s) from bucket '{bucket}'.")
        texts.append(
            _fetch_plaintext(bucket, part["s3_uri"].unique().tolist(), part)
        )

    texts = pd.concat(texts, ignore_index=True)
    # The parquet files can hold the same (channel, start) more than once: keep one
    # text per segment so that no segment is classified (and saved) twice
    n_texts = len(texts)
    texts = texts.drop_duplicates(subset="segment_id")
    if n_texts > len(texts):
        logging.info(f"Dropped {n_texts - len(texts)} duplicated text row(s) from S3.")
    enriched = segments.merge(texts, on="segment_id", how="left")
    missing = enriched["plaintext"].isna().sum()
    if missing:
        logging.warning(f"{missing} segment(s) had no matching plaintext in S3.")
    return enriched


# ── LLM classification ────────────────────────────────────────────────────────

async def classify_segments(
    df: pd.DataFrame,
    subject: str,
    model: str,
    concurrency: int,
) -> pd.DataFrame:
    api_key = os.environ.get("MISTRAL_API_KEY")
    if not api_key:
        raise EnvironmentError("MISTRAL_API_KEY environment variable is not set")

    use_grid = subject in GRID_SUBJECTS
    system_prompt = build_grid_prompt(subject) if use_grid else build_system_prompt(subject)
    grid_runs = int(os.getenv("GRID_RUNS") or DEFAULT_GRID_RUNS)
    client = Mistral(api_key=api_key)
    semaphore = asyncio.Semaphore(concurrency)

    async def _skip():
        return None

    texts = df["plaintext"].tolist()
    def classify(i, text):
        if use_grid:
            return classify_with_grid(
                client, semaphore, system_prompt, i, len(df), text, model, runs=grid_runs
            )
        return classify_one(client, semaphore, system_prompt, i, len(df), text, model)

    tasks = [
        classify(i, str(t))
        if not (pd.isna(t) or str(t).strip() == "")
        else _skip()
        for i, t in enumerate(texts)
    ]

    results = await asyncio.gather(*tasks, return_exceptions=True)

    labels, scores, justifications, analyses, run_scores, laws = [], [], [], [], [], []
    total_input = total_output = 0
    for i, result in enumerate(results):
        if result is None:
            labels.append(None)
            scores.append(None)
            justifications.append(None)
            analyses.append(None)
            run_scores.append(None)
            laws.append(None)
        elif isinstance(result, Exception):
            logging.error(f"  Error on row {i}: {result}")
            labels.append("error")
            scores.append(None)
            justifications.append(str(result))
            analyses.append(None)
            run_scores.append(None)
            laws.append(None)
        else:
            misinfo, in_tok, out_tok = result
            labels.append(misinfo.label)
            scores.append(misinfo.score)
            justifications.append(misinfo.justification)
            analyses.append(misinfo.analysis)
            run_scores.append(
                "|".join(map(str, misinfo.run_scores)) if use_grid else None
            )
            laws.append(misinfo.law if use_grid else None)
            total_input += in_tok
            total_output += out_tok

    price_in, price_out = PRICING.get(model, (0.0, 0.0))
    cost = (total_input * price_in + total_output * price_out) / 1_000_000
    if price_in:
        logging.info(
            f"Tokens (estimated) — input: {total_input}, output: {total_output} | "
            f"Estimated cost: ${cost:.4f} USD"
        )
    else:
        logging.info(
            f"Tokens (estimated) — input: {total_input}, output: {total_output} "
            f"(no pricing data for '{model}')"
        )

    out = df[["segment_id", "plaintext", "channel_name", "channel_title", "start"]].copy()
    out["subject_id"] = get_consistent_hash(subject)
    out["label"] = labels
    out["score"] = scores
    out["justification"] = justifications
    out["analysis"] = analyses
    if use_grid:
        out["run_scores"] = run_scores
        out["law"] = laws
    return out


# ── DB persistence ───────────────────────────────────────────────────────────

def _model_reason(row: pd.Series) -> str:
    """Justification prefixed by the grid score, or by the model's confidence."""
    if pd.isna(row["score"]):
        return row["justification"]
    if isinstance(row.get("run_scores"), str):
        prefix = f"[priorité={row['score']:.0f}/100 passages={row['run_scores']}]"
    else:
        prefix = f"[confidence={row['score']:.2f}]"
    return f"{prefix} {row['justification']}"


def save_cases_to_db(result: pd.DataFrame) -> None:
    """Upsert misinformation classification results into the RRS cases table."""
    if result.empty:
        return

    cases = result.copy()
    cases["case_id"] = cases.apply(
        lambda r: get_consistent_hash(f"{r['segment_id']}_{r['subject_id']}"), axis=1
    )
    cases["model_score"] = cases["label"]
    cases["model_reason"] = cases.apply(_model_reason, axis=1)
    cases["text"] = cases["plaintext"]
    cases["url_labelstudio"] = None
    cases["is_labeled"] = False
    cases["mesinfo_choice"] = None

    batch = cases[
        [
            "case_id",
            "segment_id",
            "subject_id",
            "start",
            "model_score",
            "model_reason",
            "text",
            "url_labelstudio",
            "is_labeled",
            "mesinfo_choice",
            "analysis",
        ]
    ]

    con = duckdb.connect()
    con.execute("INSTALL postgres; LOAD postgres;")
    con.execute(f"ATTACH '{_rrs_dsn()}' AS rrs (TYPE POSTGRES);")
    con.register("cases_batch", batch)
    con.execute("""
        INSERT INTO rrs.cases (
            case_id, segment_id, subject_id, start,
            model_score, model_reason, text,
            url_labelstudio, is_labeled, mesinfo_choice, analysis,
            created_at, updated_at
        )
        SELECT
            case_id, segment_id, subject_id, start,
            model_score, model_reason, text,
            url_labelstudio, is_labeled, mesinfo_choice, analysis,
            now() AT TIME ZONE 'utc',
            now() AT TIME ZONE 'utc'
        FROM cases_batch
        ON CONFLICT (case_id, segment_id, subject_id) DO UPDATE SET
            model_score     = EXCLUDED.model_score,
            model_reason    = EXCLUDED.model_reason,
            text            = EXCLUDED.text,
            is_labeled      = EXCLUDED.is_labeled,
            mesinfo_choice  = EXCLUDED.mesinfo_choice,
            analysis        = EXCLUDED.analysis,
            updated_at      = now() AT TIME ZONE 'utc'
    """)
    con.close()
    logging.info(f"  {len(batch)} case(s) upserted into DB.")


# ── Entry point ───────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(
        description="Run misinformation detection on segments loaded from the RRS DB."
    )
    parser.add_argument(
        "--subject",
        default=os.getenv("SUBJECT", "insecurity"),
        help="Subject name to analyse (default: insecurity, env: SUBJECT)",
    )
    parser.add_argument(
        "--days-prior",
        type=int,
        default=int(os.getenv("DAYS_PRIOR", "1")),
        help="Number of days before end-date to use as start-date (default: 1, env: DAYS_PRIOR)",
    )
    parser.add_argument(
        "--start-date",
        default=os.getenv("START_DATE"),
        metavar="YYYY-MM-DD",
        help="Start date inclusive — overrides --days-prior if set (env: START_DATE)",
    )
    parser.add_argument(
        "--end-date",
        default=os.getenv("END_DATE") or None,
        metavar="YYYY-MM-DD",
        help="End date inclusive (default: today, env: END_DATE)",
    )
    parser.add_argument(
        "--output",
        default=os.getenv("OUTPUT_PATH"),
        help="Optional path to also save results as CSV (env: OUTPUT_PATH)",
    )
    parser.add_argument(
        "--model",
        default=os.getenv("MISTRAL_MODEL", "mistral-small-2603"),
        help="Mistral model ID (default: mistral-small-2603, env: MISTRAL_MODEL)",
    )
    parser.add_argument(
        "--concurrency",
        type=int,
        default=int(os.getenv("CONCURRENCY", "5")),
        help="Max concurrent API calls (default: 5, env: CONCURRENCY)",
    )
    args = parser.parse_args()

    end = date.fromisoformat(args.end_date) if args.end_date else date.today()
    start = (
        date.fromisoformat(args.start_date)
        if args.start_date
        else end - timedelta(days=args.days_prior)
    )

    segments = load_segments(subject=args.subject, start_date=start, end_date=end)
    if segments.empty:
        logging.warning("Nothing to process.")
        return

    result = asyncio.run(
        classify_segments(
            df=segments,
            subject=args.subject,
            model=args.model,
            concurrency=args.concurrency,
        )
    )

    # Grid subjects have no misinformation verdict: only the top priority claims to
    # fact-check are saved, the "à vérifier" ones stay in the CSV
    saved_label = LABEL_PRIORITY if args.subject in GRID_SUBJECTS else "oui"
    misinfo = result[result["label"] == saved_label].copy()
    logging.info(f"Labels: {result['label'].value_counts().to_dict()}")
    logging.info(f"{len(misinfo)}/{len(result)} segment(s) labelled '{saved_label}' — saving to DB.")
    save_cases_to_db(misinfo)

    if args.output:
        result.to_csv(args.output, index=False)
        logging.info(f"Results also saved to {args.output}")


if __name__ == "__main__":
    main()

