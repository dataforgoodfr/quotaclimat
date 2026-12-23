"""
Import cases from the analytics.task_global_completion table into the RRS cases table.

Reads from the quotaclimat PostgreSQL DB (POSTGRES_* env vars) and upserts into
the RRS PostgreSQL DB (RRS_PG_* env vars).

Usage:
    poetry run python -m rrs.keyword_detection.import_cases
    poetry run python -m rrs.keyword_detection.import_cases --start-date 2024-01-01 --end-date 2024-03-31
"""

import argparse
import contextlib
import logging
import os
import re
from datetime import date, timedelta
from typing import Optional
from urllib.parse import quote

import duckdb
import psycopg
from dotenv import load_dotenv
from quotaclimat.data_processing.mediatree.i8n.country import EXTENDED_FRANCE, FRANCE
from rrs.utils.generate_id import get_consistent_hash

load_dotenv(os.path.join(os.path.dirname(__file__), "..", ".env"))

logging.basicConfig(level=logging.INFO)

SUBJECT_NAME = "climate"

_DSN_PASSWORD_RE = re.compile(r"(postgresql://[^:]+:)[^@]+(@)")


def _redact_dsn(msg: str) -> str:
    return _DSN_PASSWORD_RE.sub(r"\1***\2", msg)


@contextlib.contextmanager
def _masked_db_errors():
    try:
        yield
    except Exception as exc:
        raise type(exc)(_redact_dsn(str(exc))) from None


def _dsn(host, port, db, user, password) -> str:
    return f"postgresql://{quote(user, safe='')}:{quote(password, safe='')}@{host}:{port}/{db}"


def source_dsn() -> str:
    return _dsn(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        db=os.getenv("POSTGRES_DB", "barometre"),
        user=os.getenv("POSTGRES_USER", "user"),
        password=os.getenv("POSTGRES_PASSWORD", "password"),
    )


def rrs_dsn() -> str:
    return _dsn(
        host=os.getenv("RRS_PG_HOST", "localhost"),
        port=os.getenv("RRS_PG_PORT", "5432"),
        db=os.getenv("RRS_PG_DATABASE", "rrs_db"),
        user=os.getenv("RRS_PG_USER", "user"),
        password=os.getenv("RRS_PG_PASSWORD", "password"),
    )


def _rrs_conninfo() -> str:
    return (
        f"host={os.getenv('RRS_PG_HOST', 'localhost')} "
        f"port={os.getenv('RRS_PG_PORT', 5432)} "
        f"dbname={os.getenv('RRS_PG_DATABASE', 'rrs_db')} "
        f"user={os.getenv('RRS_PG_USER', 'user')} "
        f"password={os.getenv('RRS_PG_PASSWORD', 'supersecret')}"
    )


def _get_auto_date_range() -> tuple[Optional[date], Optional[date]]:
    """Return (max cases.start date, max segments.start date) from the RRS DB."""
    with psycopg.connect(_rrs_conninfo()) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT MAX(start::date) FROM cases")
            max_cases: Optional[date] = cur.fetchone()[0]
            cur.execute("SELECT MAX(start::date) FROM segments")
            max_segments: Optional[date] = cur.fetchone()[0]
    return max_cases, max_segments


def _get_existing_segment_ids(segment_ids: list[str], subject_id: str) -> set[str]:
    """Return the ids among segment_ids that are in the RRS segments table for this subject."""
    with psycopg.connect(_rrs_conninfo()) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT segment_id FROM segments WHERE subject_id = %s AND segment_id = ANY(%s)",
                (subject_id, segment_ids),
            )
            return {row[0] for row in cur.fetchall()}


# (project id, tab id) of the Label Studio project per source perimeter
LABEL_STUDIO_DEFAULTS = {"fra": (6, 121), "ext-fra": (24, 139)}


def get_url_labelstudio(task_id, project_id=None, tab_id=None):
    default_project, default_tab = LABEL_STUDIO_DEFAULTS.get(
        os.getenv("SOURCE_COUNTRY_CODE", FRANCE.code), LABEL_STUDIO_DEFAULTS["fra"]
    )
    project_id = project_id or os.getenv("LABEL_STUDIO_PROJECT", default_project)
    tab_id = tab_id or os.getenv("LABEL_STUDIO_TAB_ID", default_tab)
    return (
        "https://barometre7kfudatm-labelstudio.functions.fnc.fr-par.scw.cloud/"
        f"projects/{project_id}/data?tab={tab_id}&task={task_id}"
    )


def _source_channels() -> list[str]:
    """Channels of the source perimeter (SOURCE_COUNTRY_CODE: fra | ext-fra)."""
    code = os.getenv("SOURCE_COUNTRY_CODE", FRANCE.code)
    if code == EXTENDED_FRANCE.code:
        return EXTENDED_FRANCE.channels
    return FRANCE.channels


def import_cases(start_date: date = None, end_date: date = None) -> None:
    if start_date is None:
        logging.info("No start date provided — querying RRS DB for date range...")
        max_cases, max_segments = _get_auto_date_range()
        if max_segments is None:
            logging.info("No segments found in RRS DB — nothing to import.")
            return
        start_date = max_cases
        # end_date filter is exclusive, so add one day to include max_segments date
        end_date = max_segments + timedelta(days=1)
        logging.info(f"  Auto range: {start_date} → {max_segments} (end_date exclusive: {end_date})")

    subject_id = get_consistent_hash(SUBJECT_NAME)

    con = duckdb.connect()
    con.execute("INSTALL postgres; LOAD postgres;")
    with _masked_db_errors():
        con.execute(f"ATTACH '{source_dsn()}' AS barometre (TYPE POSTGRES, READ_ONLY);")

    date_filter = ""
    params = {}
    if start_date is not None:
        date_filter += " AND data_item_start >= $start_date"
        params["start_date"] = start_date
    if end_date is not None:
        date_filter += " AND data_item_start < $end_date"
        params["end_date"] = end_date

    logging.info("Fetching rows from analytics.task_global_completion...")
    df = con.execute(
        f"""
        SELECT
            task_aggregate_id,
            task_id,
            data_item_id,
            data_item_start,
            data_item_model_result,
            data_item_model_reason,
            data_item_plaintext_whisper,
            is_labeled,
            mesinfo_choice
        FROM barometre.analytics.task_global_completion
        WHERE country = 'france'
        AND data_item_channel in ({", ".join([f"'{c}'" for c in _source_channels()])})
        {date_filter}
        """,
        params if params else {},
    ).df()

    logging.info(f"  {len(df)} row(s) fetched.")
    if df.empty:
        logging.info("Nothing to upsert.")
        return

    df["case_id"] = df["task_aggregate_id"]
    df["segment_id"] = df["data_item_id"]
    df["subject_id"] = subject_id
    df["start"] = df["data_item_start"]
    df["model_score"] = df["data_item_model_result"]
    df["model_reason"] = df["data_item_model_reason"]
    df["text"] = df["data_item_plaintext_whisper"]
    df["url_labelstudio"] = df.apply(lambda r: get_url_labelstudio(r["task_id"]), axis=1)

    cases = df[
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
        ]
    ]

    # A Label Studio task can point to a segment that import_segments leaves out: it only takes
    # number_of_keywords_climat > 0. label_misinformation uses the same filter, but older tasks of the
    # extended perimeter were created on every number_of_keywords > 0, and the count can drop to 0 when
    # keywords are reprocessed. Such a case would break the cases -> segments foreign key: skip it.
    existing_ids = _get_existing_segment_ids(cases["segment_id"].dropna().unique().tolist(), subject_id)
    is_orphan = cases["segment_id"].notna() & ~cases["segment_id"].isin(existing_ids)
    if is_orphan.any():
        orphans = cases.loc[is_orphan, ["case_id", "segment_id"]].to_dict("records")
        logging.warning(
            f"  {len(orphans)} case(s) skipped, their segment is not in the RRS segments table "
            f"(subject: {SUBJECT_NAME!r}): {orphans}"
        )
        cases = cases[~is_orphan]
    if cases.empty:
        logging.info("Nothing to upsert.")
        return

    con.register("cases_batch", cases)
    with _masked_db_errors():
        con.execute(f"ATTACH '{rrs_dsn()}' AS rrs (TYPE POSTGRES);")

    con.execute("""
        INSERT INTO rrs.cases (case_id, segment_id, subject_id, start, model_score, model_reason, text, url_labelstudio, is_labeled, mesinfo_choice, created_at, updated_at)
        SELECT case_id, segment_id, subject_id, start, model_score, model_reason, text, url_labelstudio, is_labeled, mesinfo_choice, now() AT TIME ZONE 'utc', now() AT TIME ZONE 'utc'
        FROM cases_batch
        ON CONFLICT (case_id, segment_id, subject_id) DO UPDATE SET
            start           = EXCLUDED.start,
            model_score     = EXCLUDED.model_score,
            model_reason    = EXCLUDED.model_reason,
            text            = EXCLUDED.text,
            url_labelstudio = EXCLUDED.url_labelstudio,
            is_labeled      = EXCLUDED.is_labeled,
            mesinfo_choice  = EXCLUDED.mesinfo_choice,
            created_at      = CASE WHEN cases.created_at IS NULL THEN now() AT TIME ZONE 'utc' ELSE cases.created_at END,
            updated_at      = now() AT TIME ZONE 'utc'
    """)

    logging.info(f"  {len(cases)} case(s) upserted (subject: {SUBJECT_NAME!r}).")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Import cases from analytics.task_global_completion into RRS DB."
    )
    parser.add_argument(
        "--start-date",
        metavar="YYYY-MM-DD",
        default=os.getenv("START_DATE"),
        help="Import rows with data_item_start >= this date.",
    )
    parser.add_argument(
        "--end-date",
        metavar="YYYY-MM-DD",
        default=os.getenv("END_DATE"),
        help="Import rows with data_item_start < this date.",
    )
    args = parser.parse_args()

    import_cases(
        start_date=date.fromisoformat(args.start_date) if args.start_date else None,
        end_date=date.fromisoformat(args.end_date) if args.end_date else None,
    )
