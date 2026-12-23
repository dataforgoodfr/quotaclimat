import io
import json
import logging
import os
import time
from collections import defaultdict
from datetime import date, datetime, timedelta
from pathlib import Path
from urllib.parse import quote

import boto3
import pyarrow as pa
import pyarrow.parquet as pq

from .e01_check_partition_cover import tz_paris
from .tools.common_objects import Chunk, Fragment
from .tools.memory import MemoryPeak
from .tools.visualizer.weekly_viewer import generate_weekly_viewer

logger = logging.getLogger(__name__)

ACCESS_KEY = os.environ.get("BUCKET")
SECRET_KEY = os.environ.get("BUCKET_SECRET")
BUCKET_NAME = os.environ.get("ADVERTISING_BUCKET_NAME")
REGION = os.environ.get("ADVERTISING_BUCKET_REGION", "fr-par")
ENDPOINT_URL = f"https://s3.{REGION}.scw.cloud"
REPORTS_S3_PREFIX = "reports"
# Hive-partitioned Parquet dataset. The runs before it wrote one JSON per week and channel in GLACIER, under
# raw_chunks/: another prefix, so that a glob on this one never meets an archived or a JSON file.
CHUNKS_S3_PREFIX = "chunks"
CHUNKS_SCHEMA = pa.schema(
    [
        ("week_start", pa.date32()),
        ("start_at", pa.timestamp("ms", tz="UTC")),
        ("start_sec", pa.float64()),
        ("end_sec", pa.float64()),
        ("duration_sec", pa.float64()),
        ("energy_mean", pa.float64()),
        ("spectral_centroid", pa.float64()),
        ("zcr_mean", pa.float64()),
        (
            "peaks",
            pa.list_(
                pa.struct(
                    [("t", pa.int32()), ("f", pa.int32()), ("amplitude", pa.float32())]
                )
            ),
        ),
        (
            "pairs",
            pa.list_(
                pa.struct(
                    [
                        ("f1", pa.int32()),
                        ("f2", pa.int32()),
                        ("dt", pa.int32()),
                        ("t1", pa.int32()),
                        ("amplitude", pa.int32()),
                    ]
                )
            ),
        ),
        ("fingerprint_hash", pa.string()),
        ("chunk_creator_hash", pa.string()),
    ]
)
S3_FOLDER_ACCESS_URL = os.environ.get(
    "S3_FOLDER_ACCESS_URL",
    "https://console.scaleway.com/object-storage/buckets/{REGION}/{BUCKET_NAME}/files/{ENCODED_KEY}/",
)


def _s3_folder_url(s3_key: str) -> str:
    encoded_key = quote(s3_key, safe="/")

    return S3_FOLDER_ACCESS_URL.format(
        REGION=REGION,
        BUCKET_NAME=BUCKET_NAME,
        ENCODED_KEY=encoded_key,
    )


class Timer:
    def __init__(self, timings: dict[str, float], key: str):
        self.timings = timings
        self.key = key

    def __enter__(self):
        # Logged so that the job's logs show which step is running, for how long, and
        # the memory it took (to find the step that brings the job near its limit)
        self.memory = MemoryPeak()
        self.memory.__enter__()
        logger.info(f"Step {self.key}: start (memory: {self.memory.summary()})")
        self.t0 = time.monotonic()

    def __exit__(self, exc_type, exc_value, exc_traceback):
        self.timings[self.key] = time.monotonic() - self.t0
        self.memory.__exit__(exc_type, exc_value, exc_traceback)
        outcome = "done" if exc_type is None else f"failed ({exc_type.__name__})"
        logger.info(
            f"Step {self.key}: {outcome} in {self.timings[self.key]:.0f}s "
            f"(memory peak: {self.memory.summary()})"
        )


class TimingCollector:
    def __init__(self):
        self.timings: dict[str, float] = {}

    def measure(self, key):
        return Timer(self.timings, key)

    @property
    def durations(self) -> list[tuple[str, float]]:
        return self.timings.items()


def get_s3_client():
    return boto3.client(
        service_name="s3",
        region_name=REGION,
        aws_access_key_id=ACCESS_KEY,
        aws_secret_access_key=SECRET_KEY,
        endpoint_url=ENDPOINT_URL,
    )


def upload_to_s3(local_path: Path, s3_key: str, s3_client):
    try:
        s3_client.upload_file(
            str(local_path),
            BUCKET_NAME,
            s3_key,
            {"StorageClass": "ONEZONE_IA"},
        )
        logger.info(f"Uploaded {_s3_folder_url(s3_key)}")
    except Exception as e:
        logger.error(f"Failed to upload {local_path} to S3: {e}")


class Report:
    def __init__(
        self,
        reports_name: str,
        params: dict,
        local_path: str,
    ):
        self.params = params
        self.reports_name = reports_name

        self.html_report_path = local_path / f"{self.reports_name}.html"
        self.text_report_path = local_path / f"{self.reports_name}.txt"

    def generate(
        self,
        fragments: list[Fragment],
        timings: TimingCollector,
        annotations: list[dict] | None = None,
        missing_segments: str | None = None,
        chunks: list[Chunk] | None = None,
    ):
        html_report = generate_weekly_viewer(
            fragments=fragments,
            annotations=annotations,
            params_summary=self.params,
            chunks=chunks,
        )

        with open(self.html_report_path, "w", encoding="utf-8") as f:
            f.write(html_report)

        with open(self.text_report_path, "w", encoding="utf-8") as f:
            f.write("Timing report for:\n")
            f.write(json.dumps(self.params))
            f.write("\n\n")

            for step, duration in timings.durations:
                f.write(f"  {step:<30} {duration:>8.2f}s\n")
            f.write("\n\n")

            if missing_segments:
                f.write("Missing segments:\n")
                f.write(missing_segments)
                f.write("\n\n")

    def save_to_s3(self, report_folder: str):
        s3_client = get_s3_client()
        s3_folder = f"{REPORTS_S3_PREFIX}/{report_folder}"

        s3_client.upload_file(
            str(self.html_report_path),
            BUCKET_NAME,
            f"{s3_folder}/{self.reports_name}.html",
            {"StorageClass": "ONEZONE_IA"},
        )
        s3_client.upload_file(
            str(self.text_report_path),
            BUCKET_NAME,
            f"{s3_folder}/{self.reports_name}.txt",
            {"StorageClass": "ONEZONE_IA"},
        )

        logger.info(f"Reports uploaded in folder: {_s3_folder_url(s3_folder)}")


def chunks_to_table(
    chunks: list[Chunk],
    week_start: date,
    fingerprint_hash: str,
    chunk_creator_hash: str,
) -> pa.Table:
    """One row per chunk, without the partition columns (year, month, day, channel): they are in the path."""
    peak_fields = ("t", "f", "amplitude")
    pair_fields = ("f1", "f2", "dt", "t1", "amplitude")
    return pa.Table.from_pylist(
        [
            {
                "week_start": week_start,
                "start_at": datetime.fromtimestamp(c.start_sec, tz=tz_paris),
                "start_sec": c.start_sec,
                "end_sec": c.end_sec,
                "duration_sec": c.fingerprint.duration_sec,
                "energy_mean": c.fingerprint.energy_mean,
                "spectral_centroid": c.fingerprint.spectral_centroid,
                "zcr_mean": c.fingerprint.zcr_mean,
                "peaks": [dict(zip(peak_fields, p)) for p in c.fingerprint.peaks or []],
                "pairs": [dict(zip(pair_fields, p)) for p in c.fingerprint.pairs or []],
                "fingerprint_hash": fingerprint_hash,
                "chunk_creator_hash": chunk_creator_hash,
            }
            for c in chunks
        ],
        schema=CHUNKS_SCHEMA,
    )


def chunks_s3_key(day: date, channel: str, week_start: date) -> str:
    # month and day without leading zero, like the other hive buckets (mediatree transcripts).
    # The week is in the file name: the margins of a week overflow on the Sunday before and the Monday after,
    # whose folders also hold the file of the neighbouring week.
    return (
        f"{CHUNKS_S3_PREFIX}/year={day.year}/month={day.month}/day={day.day}/channel={channel}/"
        f"week_{week_start.isoformat()}.parquet"
    )


def export_chunks_to_s3(
    chunks: list[Chunk],
    channel: str,
    week_start: date,
    fingerprint_hash: str,
    chunk_creator_hash: str,
):
    """Write the chunks of the week, one Parquet file per Paris day they start on."""
    # The 7 days are always written, even empty: a new run of the week replaces every file of the previous one
    chunks_by_day: dict[date, list[Chunk]] = defaultdict(list)
    for offset in range(7):
        chunks_by_day[week_start + timedelta(days=offset)] = []
    for chunk in chunks:
        chunks_by_day[
            datetime.fromtimestamp(chunk.start_sec, tz=tz_paris).date()
        ].append(chunk)

    s3_client = get_s3_client()
    for day, day_chunks in chunks_by_day.items():
        buffer = io.BytesIO()
        pq.write_table(
            chunks_to_table(
                day_chunks, week_start, fingerprint_hash, chunk_creator_hash
            ),
            buffer,
            compression="zstd",
        )
        s3_client.put_object(
            Body=buffer.getvalue(),
            Bucket=BUCKET_NAME,
            Key=chunks_s3_key(day, channel, week_start),
            # not GLACIER: an archived object can't be read before it is restored
            StorageClass="ONEZONE_IA",
        )
    logger.info(f"{len(chunks)} chunks exported in {len(chunks_by_day)} Parquet files")
