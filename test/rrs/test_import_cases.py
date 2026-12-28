"""import_cases against a real Postgres: a case without its segment must not fail the import."""

import os
from datetime import date

import pytest

# psycopg lives in an optional poetry group the default CI test jobs don't install.
psycopg = pytest.importorskip("psycopg")
pytest.importorskip("duckdb")

from rrs.keyword_detection import import_cases as import_cases_mod  # noqa: E402
from rrs.utils.generate_id import get_consistent_hash  # noqa: E402

CLIMATE_ID = get_consistent_hash("climate")
SOURCE_DB = "test_import_cases_source"
RRS_DB = "test_import_cases_rrs"


def _connect(dbname, autocommit=True):
    return psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        user=os.getenv("POSTGRES_USER", "user"),
        password=os.getenv("POSTGRES_PASSWORD", "password"),
        dbname=dbname,
        autocommit=autocommit,
    )


@pytest.fixture
def databases(monkeypatch):
    """A source DB (task_global_completion) and an RRS DB with the production foreign key."""
    admin_db = os.getenv("POSTGRES_DB", "barometre")
    with _connect(admin_db) as admin:
        for name in (SOURCE_DB, RRS_DB):
            admin.execute(f"DROP DATABASE IF EXISTS {name}")
            admin.execute(f"CREATE DATABASE {name}")

    with _connect(SOURCE_DB) as source:
        source.execute("CREATE SCHEMA analytics")
        source.execute(
            """
            CREATE TABLE analytics.task_global_completion (
                task_aggregate_id text, task_id int, data_item_id text, data_item_start timestamp,
                data_item_model_result numeric, data_item_model_reason text,
                data_item_plaintext_whisper text, is_labeled boolean, mesinfo_choice text,
                country text, data_item_channel text
            )
            """
        )
    with _connect(RRS_DB) as rrs:
        rrs.execute(
            """
            CREATE TABLE segments (segment_id text, subject_id text, PRIMARY KEY (segment_id, subject_id));
            CREATE TABLE cases (
                case_id text PRIMARY KEY, segment_id text, subject_id text, model_score text, model_reason text,
                start timestamptz, text text, url_labelstudio text, is_labeled boolean, mesinfo_choice text,
                created_at timestamptz, updated_at timestamp,
                CONSTRAINT uq_cases_case_segment_subject UNIQUE (case_id, segment_id, subject_id),
                CONSTRAINT cases_segment_id_subject_id_fkey FOREIGN KEY (segment_id, subject_id)
                    REFERENCES segments (segment_id, subject_id)
            );
            """
        )

    monkeypatch.setenv("SOURCE_COUNTRY_CODE", "ext-fra")
    monkeypatch.setenv("RRS_PG_HOST", os.getenv("POSTGRES_HOST", "localhost"))
    monkeypatch.setenv("RRS_PG_PORT", os.getenv("POSTGRES_PORT", "5432"))
    monkeypatch.setenv("RRS_PG_USER", os.getenv("POSTGRES_USER", "user"))
    monkeypatch.setenv("RRS_PG_PASSWORD", os.getenv("POSTGRES_PASSWORD", "password"))
    monkeypatch.setenv("RRS_PG_DATABASE", RRS_DB)
    monkeypatch.setenv("POSTGRES_DB", SOURCE_DB)
    yield
    with _connect(admin_db) as admin:
        for name in (SOURCE_DB, RRS_DB):
            admin.execute(f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")


def _add_task(task_id, segment_id):
    with _connect(SOURCE_DB) as source:
        source.execute(
            "INSERT INTO analytics.task_global_completion VALUES "
            "(%s, %s, %s, '2026-12-22 06:52', 10, 'reason', 'text', false, NULL, 'france', 'lcp')",
            (f"case-{task_id}", task_id, segment_id),
        )


def _add_segment(segment_id, subject_id=CLIMATE_ID):
    with _connect(RRS_DB) as rrs:
        rrs.execute("INSERT INTO segments VALUES (%s, %s)", (segment_id, subject_id))


def _run_and_get_cases():
    import_cases_mod.import_cases(date(2026, 12, 21), date(2026, 12, 23))
    with _connect(RRS_DB) as rrs:
        return rrs.execute("SELECT case_id, segment_id FROM cases ORDER BY case_id").fetchall()


def test_case_without_segment_is_skipped_and_the_others_imported(databases, caplog):
    _add_segment("seg-climate")
    # the same chunk imported for another subject only does not satisfy the foreign key
    _add_segment("seg-biodiversity", subject_id="another-subject")
    _add_task(1, "seg-climate")
    _add_task(2, "seg-biodiversity")

    assert _run_and_get_cases() == [("case-1", "seg-climate")]
    assert "1 case(s) skipped" in caplog.text
    assert "seg-biodiversity" in caplog.text


def test_only_case_without_segment_does_not_fail(databases):
    _add_task(1, "seg-biodiversity")

    assert _run_and_get_cases() == []


def test_skipped_case_is_imported_once_its_segment_exists(databases):
    _add_task(1, "seg-late")
    assert _run_and_get_cases() == []

    _add_segment("seg-late")
    assert _run_and_get_cases() == [("case-1", "seg-late")]
    assert _run_and_get_cases() == [("case-1", "seg-late")]
