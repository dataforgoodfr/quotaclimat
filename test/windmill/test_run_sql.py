"""f/database/run_sql (Windmill): trace on S3 and execution of the query.

The execution tests need psycopg 3 (not in the default Poetry groups: `pip install "psycopg[binary]"`) and the test
Postgres; without them they are skipped. The trace tests run everywhere, on a fake S3.
"""

import importlib.util
import os
import sys
import types
from datetime import date
from pathlib import Path

import pytest
from botocore.exceptions import ClientError

FLOW = Path("infrastructure/windmill/f/database/run_sql__flow")
REQUEST = {
    "sql": "DELETE FROM t",
    "context": "Test",
    "environment": "dev",
    "approvers": ["giuseppe"],
    "requested_at": "2026-12-22T14:00:00+00:00",
}


def load(name):
    spec = importlib.util.spec_from_file_location(name, FLOW / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class FakeS3:
    def __init__(self):
        self.versions = []
        self.fail_from = None

    def head_object(self, Bucket, Key):
        if not any(key == Key for key, _ in self.versions):
            raise ClientError({"Error": {"Code": "404"}, "ResponseMetadata": {"HTTPStatusCode": 404}}, "HeadObject")

    def put_object(self, Bucket, Key, Body, ContentType):
        if self.fail_from is not None and len(self.versions) >= self.fail_from:
            raise ConnectionError("S3 is down")
        self.versions.append((Key, Body.decode()))


@pytest.fixture
def s3():
    return FakeS3()


@pytest.fixture
def run_sql(monkeypatch, s3):
    wmill = types.ModuleType("wmill")
    wmill.get_variable = lambda path: f"value of {path}"
    monkeypatch.setitem(sys.modules, "wmill", wmill)
    try:
        import psycopg  # noqa: F401
    except ImportError:
        monkeypatch.setitem(sys.modules, "psycopg", types.ModuleType("psycopg"))
    module = load("run_sql")
    monkeypatch.setattr(module.boto3, "client", lambda *args, **kwargs: s3)
    monkeypatch.setattr(module.signal, "signal", lambda *args: None)
    monkeypatch.setenv("WM_USERNAME", "alice")
    monkeypatch.setenv("WM_ROOT_FLOW_JOB_ID", "run-1")
    return module


def test_trace_is_written_before_and_after_the_query(run_sql, s3, monkeypatch):
    def execute(conninfo, sql, notices):
        assert len(s3.versions) == 1 and "Status: STARTED" in s3.versions[0][1]
        assert conninfo["host"] == "value of f/secrets/POSTGRES_HOST_DEV" and conninfo["port"] == 17975
        notices.append("NOTICE: hello")
        return [
            {"status": "DELETE 2"},
            {
                "status": "SELECT 3",
                "columns": ["a", "b"],
                "rows": [(1, "x,y"), ([date(2026, 1, 2)], None)],
                "row_count": 3,
            },
        ]

    monkeypatch.setattr(run_sql, "execute", execute)
    result = run_sql.main(**REQUEST)

    (key, _), (last_key, text) = s3.versions
    assert key == last_key == "dev/2026/12/2026-12-22_14-00-00_alice_run-1.txt"
    for expected in (
        "Requested by: alice, 2026-12-22 14:00:00 UTC",
        "Approved by: giuseppe",
        "Status: SUCCEEDED",
        "===== CONTEXT =====\nTest\n",
        "===== QUERY =====\nDELETE FROM t\n",
        "NOTICE: hello",
        '[1] DELETE 2\n\n[2] SELECT 3\na,b\n1,"x,y"\n"[datetime.date(2026, 1, 2)]",\n(first 2 rows of 3)\n',
    ):
        assert expected in text
    assert result["trace"] == f"s3://quotaclimat-sql-requests/{key}"
    assert result["statements"][1]["rows"] == [{"a": 1, "b": "x,y"}, {"a": ["2026-01-02"], "b": None}]


def test_failed_query_is_traced(run_sql, s3, monkeypatch):
    def execute(*args):
        raise ValueError("relation t does not exist")

    monkeypatch.setattr(run_sql, "execute", execute)
    with pytest.raises(ValueError):
        run_sql.main(**REQUEST)
    assert "Status: FAILED" in s3.versions[-1][1]
    assert "relation t does not exist" in s3.versions[-1][1]


def test_no_query_without_trace(run_sql, s3, monkeypatch):
    s3.fail_from = 0
    monkeypatch.setattr(run_sql, "execute", lambda *args: pytest.fail("the query was run without a trace"))
    with pytest.raises(ConnectionError):
        run_sql.main(**REQUEST)


def test_result_not_written_says_the_query_was_run(run_sql, s3, monkeypatch):
    s3.fail_from = 1
    monkeypatch.setattr(run_sql, "execute", lambda *args: [{"status": "DELETE 2"}])
    with pytest.raises(RuntimeError, match=r"WAS run \(DELETE 2\)"):
        run_sql.main(**REQUEST)


def test_same_request_is_never_run_twice(run_sql, monkeypatch):
    monkeypatch.setattr(run_sql, "execute", lambda *args: [{"status": "DELETE 2"}])
    run_sql.main(**REQUEST)
    with pytest.raises(RuntimeError, match="already started"):
        run_sql.main(**REQUEST)


def test_approval_shows_the_whole_query_and_no_approval_url():
    request_approval = load("request_approval")
    sql = "SELECT 1; -- ```\n# not a title"
    result = request_approval.main(sql, "Why", "prod")
    assert set(result) == {"requested_at", "description"}
    markdown = result["description"]["markdown"]
    assert f"````sql\n{sql}\n````" in markdown and "Why" in markdown and "prod" in markdown


@pytest.mark.parametrize("sql, context", [(" ", "Why"), ("SELECT 1", ""), (None, "Why")])
def test_approval_refuses_an_empty_query_or_context(sql, context):
    with pytest.raises(ValueError):
        load("request_approval").main(sql, context, "prod")


# --- Execution on the test Postgres ---


@pytest.fixture
def database(run_sql):
    pytest.importorskip("psycopg.pq")  # not "psycopg": run_sql may have put its stub there
    import psycopg

    conninfo = {
        "host": os.environ.get("POSTGRES_HOST", "localhost"),
        "port": int(os.environ.get("POSTGRES_PORT", 5432)),
        "dbname": os.environ.get("POSTGRES_DB", "barometre"),
        "user": os.environ.get("POSTGRES_USER", "user"),
        "password": os.environ.get("POSTGRES_PASSWORD", "password"),
    }
    run_sql.execute(
        conninfo,
        "DROP TABLE IF EXISTS run_sql_test; CREATE TABLE run_sql_test AS SELECT generate_series(1, 5) AS id",
        [],
    )
    yield lambda sql, notices=None: run_sql.execute(conninfo, sql, [] if notices is None else notices)
    with psycopg.connect(**conninfo, autocommit=True) as conn:
        conn.execute("DROP TABLE IF EXISTS run_sql_test")


COUNT = "SELECT count(*) FROM run_sql_test"


def test_each_statement_has_its_result(database):
    statements = database(f"DELETE FROM run_sql_test WHERE id > 3; {COUNT}; SELECT '100%' AS label")
    assert [statement["status"] for statement in statements] == ["DELETE 2", "SELECT 1", "SELECT 1"]
    assert statements[1]["rows"] == [(3,)]
    assert statements[2]["columns"] == ["label"] and statements[2]["rows"] == [("100%",)]


def test_statements_are_all_or_nothing(database):
    with pytest.raises(Exception, match="does not exist"):
        database("DELETE FROM run_sql_test; SELECT * FROM run_sql_missing")
    assert database(COUNT)[0]["rows"] == [(5,)]


def test_transaction_left_open_is_an_error(database):
    with pytest.raises(RuntimeError, match="without COMMIT"):
        database("BEGIN; DELETE FROM run_sql_test")
    assert database(COUNT)[0]["rows"] == [(5,)]


def test_drop_and_vacuum_are_allowed(database):
    assert database("VACUUM run_sql_test")[0]["status"] == "VACUUM"
    notices = []
    assert database("DROP TABLE run_sql_test; DROP TABLE IF EXISTS run_sql_test", notices)[1]["status"] == "DROP TABLE"
    assert notices and "does not exist" in notices[0]
