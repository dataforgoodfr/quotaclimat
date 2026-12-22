"""Runs an approved SQL query on the barometre database and keeps a trace of it in a text file on S3.

The file is written twice: before the query (without it, the query is not run), then with its result or its error.
"""

import csv
import datetime
import io
import json
import os
import signal

import boto3
import psycopg
import wmill
from botocore.exceptions import ClientError

DATABASES = {
    "prod": {"port": 22737, "suffix": ""},
    "dev": {"port": 17975, "suffix": "_DEV"},
}
BUCKET = "quotaclimat-sql-requests"
FILE_ROWS = 10_000  # rows of each statement kept in the file
RESULT_ROWS = 100  # rows of each statement shown in Windmill
# A query waiting for a lock (DROP, ALTER...) blocks every later reader of the table: give up after a minute
SESSION_OPTIONS = "-c lock_timeout=60s -c statement_timeout=1h"


def execute(conninfo: dict, sql: str, notices: list) -> list[dict]:
    """Runs the query, one or several statements, and returns the status and the rows of each statement.

    autocommit sends the text as it is: Postgres runs several statements in one transaction (all or nothing), and
    a single statement can be one that refuses transactions (VACUUM, CREATE INDEX CONCURRENTLY).
    """
    with psycopg.connect(**conninfo, options=SESSION_OPTIONS, autocommit=True) as conn:
        conn.add_notice_handler(lambda notice: notices.append(f"{notice.severity}: {notice.message_primary}"))
        cursor = conn.execute(sql)
        statements = []
        while True:
            statement = {"status": cursor.statusmessage}
            if cursor.description:
                statement["columns"] = [column.name for column in cursor.description]
                statement["rows"] = cursor.fetchmany(FILE_ROWS)
                statement["row_count"] = cursor.rowcount
            statements.append(statement)
            if not cursor.nextset():
                break
        if conn.info.transaction_status != psycopg.pq.TransactionStatus.IDLE:
            conn.rollback()
            raise RuntimeError("The query opens a transaction (BEGIN) without COMMIT: it was rolled back")
    return statements


def format_statements(statements: list[dict]) -> str:
    parts = []
    for number, statement in enumerate(statements, 1):
        text = io.StringIO()
        text.write(f"[{number}] {statement['status']}\n")
        if "columns" in statement:
            writer = csv.writer(text, lineterminator="\n")
            writer.writerow(statement["columns"])
            writer.writerows(statement["rows"])
            if statement["row_count"] > len(statement["rows"]):
                text.write(f"(first {len(statement['rows'])} rows of {statement['row_count']})\n")
        parts.append(text.getvalue())
    return "\n".join(parts)


def format_file(header: dict, context: str, sql: str, status: str, notices: list, result: str) -> str:
    lines = [f"{key}: {value}" for key, value in {**header, "Status": status}.items()]
    sections = [("CONTEXT", context), ("QUERY", sql), ("MESSAGES", "\n".join(notices)), ("RESULT", result)]
    return "\n".join(lines) + "\n" + "".join(f"\n===== {title} =====\n{text}\n" for title, text in sections if text)


def exists(s3, key: str) -> bool:
    try:
        s3.head_object(Bucket=BUCKET, Key=key)
        return True
    except ClientError as error:
        if error.response["ResponseMetadata"]["HTTPStatusCode"] == 404:
            return False
        raise


def main(sql: str, context: str, environment: str, approvers: list[str], requested_at: str):
    database = DATABASES[environment]
    suffix = database["suffix"]
    conninfo = {
        "host": wmill.get_variable(f"f/secrets/POSTGRES_HOST{suffix}"),
        "port": database["port"],
        "dbname": "barometre",
        "user": wmill.get_variable(f"f/secrets/POSTGRES_USER{suffix}"),
        "password": wmill.get_variable(f"f/secrets/POSTGRES_PASSWORD{suffix}"),
    }
    # Recent boto3 versions add checksums that only AWS is sure to accept
    os.environ["AWS_REQUEST_CHECKSUM_CALCULATION"] = "when_required"
    os.environ["AWS_RESPONSE_CHECKSUM_VALIDATION"] = "when_required"
    s3 = boto3.client(
        "s3",
        region_name="fr-par",
        endpoint_url="https://s3.fr-par.scw.cloud",
        aws_access_key_id=wmill.get_variable("f/secrets/SCW_ACCESS"),
        aws_secret_access_key=wmill.get_variable("f/secrets/SCW_SECRET"),
    )

    start = datetime.datetime.now(datetime.timezone.utc)
    requested = datetime.datetime.fromisoformat(requested_at)
    user = os.environ.get("WM_USERNAME", "unknown")
    run_id = os.environ.get("WM_ROOT_FLOW_JOB_ID") or os.environ.get("WM_JOB_ID", "local")
    header = {
        "Run on": f"{start:%Y-%m-%d %H:%M:%S} UTC",
        "Database": f"barometre ({environment})",
        "Requested by": f"{user}, {requested:%Y-%m-%d %H:%M:%S} UTC",
        "Approved by": ", ".join(approvers or []) or "unknown",
        "Windmill run": f"{os.environ.get('WM_BASE_URL', '').rstrip('/')}/run/{run_id}?workspace={os.environ.get('WM_WORKSPACE', '')}",
    }
    key = f"{environment}/{requested:%Y/%m}/{requested:%Y-%m-%d_%H-%M-%S}_{user}_{run_id}.txt"
    trace = f"s3://{BUCKET}/{key}"
    notices = []

    def save(status, result=""):
        body = format_file(header, context, sql, status, notices, result)
        s3.put_object(Bucket=BUCKET, Key=key, Body=body.encode(), ContentType="text/plain; charset=utf-8")

    # Cancelling the run in Windmill cancels the query in Postgres (psycopg does it on KeyboardInterrupt)
    def on_cancel(_signum, _frame):
        raise KeyboardInterrupt("run cancelled in Windmill")

    signal.signal(signal.SIGTERM, on_cancel)

    # Windmill restarts a job whose worker died: never run the same request twice
    if exists(s3, key):
        raise RuntimeError(f"This request was already started, see {trace}: check the database, then make a new one")
    save("STARTED (if it stays so, the job was killed: check the database)")
    print(f"Trace: {trace}", flush=True)
    try:
        statements = execute(conninfo, sql, notices)
    except BaseException as error:
        save("FAILED", f"{type(error).__name__}: {error}")
        raise

    duration = (datetime.datetime.now(datetime.timezone.utc) - start).total_seconds()
    summary = "; ".join(statement["status"] or "" for statement in statements)
    print(f"Done in {duration:.1f} s: {summary}", flush=True)
    try:
        save(f"SUCCEEDED in {duration:.1f} s", format_statements(statements))
    except Exception as error:
        raise RuntimeError(f"The query WAS run ({summary}), but its result could not be written to {trace}") from error

    return {
        "trace": trace,
        "statements": [
            {
                "status": statement["status"],
                **(
                    {
                        "row_count": statement["row_count"],
                        "rows": [
                            {name: _json(value) for name, value in zip(statement["columns"], row)}
                            for row in statement["rows"][:RESULT_ROWS]
                        ],
                    }
                    if "columns" in statement
                    else {}
                ),
            }
            for statement in statements
        ],
        "messages": notices,
    }


def _json(value):
    return json.loads(json.dumps(value, default=str))
