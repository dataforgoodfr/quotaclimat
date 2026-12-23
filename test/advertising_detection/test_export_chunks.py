from datetime import date, datetime
from unittest.mock import MagicMock, patch
from zoneinfo import ZoneInfo

import duckdb

from quotaclimat.data_ingestion.advertising.s01_detection import e07_export_raw_data
from quotaclimat.data_ingestion.advertising.s01_detection.tools.common_objects import (
    Chunk,
)
from quotaclimat.data_ingestion.advertising.tools.fingerprint_tools.fingerprint import (
    Fingerprint,
)

PARIS = ZoneInfo("Europe/Paris")
WEEK = date(2026, 2, 2)


def chunk(*paris_time) -> Chunk:
    start = datetime(*paris_time, tzinfo=PARIS).timestamp()
    return Chunk(
        start_sec=start,
        end_sec=start + 4.5,
        channel="tf1",
        fingerprint=Fingerprint(
            duration_sec=4.5,
            energy_mean=0.1,
            spectral_centroid=1500.25,
            zcr_mean=0.05,
            peaks=[[3, 120, 0.5], [7, 80, 0.25]],
            pairs=[(120, 80, 4, 3, 1)],
        ),
    )


def export(tmp_path, chunks, week=WEEK) -> list[dict]:
    """Runs the export with a client that writes in tmp_path, returns its put_object calls."""
    client = MagicMock()

    def put_object(Body, Key, **_):
        path = tmp_path / Key
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(Body)

    client.put_object.side_effect = put_object
    with patch.object(e07_export_raw_data, "get_s3_client", return_value=client):
        e07_export_raw_data.export_chunks_to_s3(chunks, "tf1", week, "fp", "cc")
    return [c.kwargs for c in client.put_object.call_args_list]


def query(tmp_path, select: str) -> list[tuple]:
    return duckdb.sql(
        f"SELECT {select} FROM read_parquet('{tmp_path}/chunks/**/*.parquet', hive_partitioning = true) "
        "ORDER BY start_sec"
    ).fetchall()


def test_chunks_are_partitioned_by_paris_day_and_channel(tmp_path):
    # 00:30 in Paris is still the day before in UTC
    export(tmp_path, [chunk(2026, 2, 3, 23, 59), chunk(2026, 2, 4, 0, 30)])

    assert query(tmp_path, "year, month, day, channel, week_start") == [
        (2026, 2, 3, "tf1", WEEK),
        (2026, 2, 4, "tf1", WEEK),
    ]


def test_fingerprint_is_kept(tmp_path):
    export(tmp_path, [chunk(2026, 2, 3, 12, 0)])

    assert query(
        tmp_path,
        "end_sec - start_sec, epoch(start_at) = start_sec, duration_sec, energy_mean, spectral_centroid, "
        "zcr_mean, peaks, pairs, fingerprint_hash, chunk_creator_hash",
    ) == [
        (
            4.5,
            True,
            4.5,
            0.1,
            1500.25,
            0.05,
            [
                {"t": 3, "f": 120, "amplitude": 0.5},
                {"t": 7, "f": 80, "amplitude": 0.25},
            ],
            [{"f1": 120, "f2": 80, "dt": 4, "t1": 3, "amplitude": 1}],
            "fp",
            "cc",
        )
    ]


def test_margins_do_not_replace_the_file_of_the_neighbouring_week(tmp_path):
    export(tmp_path, [chunk(2026, 2, 8, 20, 0)])
    # The margin before the first show of the next week starts on the Sunday
    export(tmp_path, [chunk(2026, 2, 8, 23, 50)], week=date(2026, 2, 9))

    assert query(tmp_path, "day, week_start") == [
        (8, WEEK),
        (8, date(2026, 2, 9)),
    ]
    # The filter given in the README to leave out the margins
    assert query(
        tmp_path,
        "week_start, make_date(year, month, day) BETWEEN week_start AND week_start + 6",
    ) == [(WEEK, True), (date(2026, 2, 9), False)]


def test_new_run_replaces_every_day_of_the_week(tmp_path):
    export(tmp_path, [chunk(2026, 2, 3, 12, 0), chunk(2026, 2, 5, 12, 0)])
    export(tmp_path, [chunk(2026, 2, 3, 12, 0)])

    assert query(tmp_path, "day") == [(3,)]


def test_files_are_not_archived(tmp_path):
    # DuckDB can't read an object in GLACIER
    assert {c["StorageClass"] for c in export(tmp_path, [])} == {"ONEZONE_IA"}
