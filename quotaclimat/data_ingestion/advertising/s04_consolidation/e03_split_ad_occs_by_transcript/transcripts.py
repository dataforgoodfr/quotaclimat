"""Transcripts of the broadcasts, read from the Mediatree transcripts saved by the main pipeline, stored in
advertising.occurrence_transcript.

The daily import (quotaclimat/data_processing/mediatree/s3/api_to_s3.py) saves Mediatree's answers as parquet files,
one folder per Paris day and channel: <base>/year=<y>/month=<m>/day=<d>/channel=<c>/*.parquet. Each row is a
2-minutes chunk (`start`) with its words and their time (`srt`: `cts_in_ms`, epoch milliseconds). The folder of a day
holds the shows starting that day, with their 5-minutes margins: a show crossing midnight is in the folder of the
day before, so a broadcast reads the folders of its day and of the day before.

The transcript of a broadcast is the words said between start - margin and end + margin (the time of the words is
precise to about a second). Statuses: "ok", "empty" (its chunks are there, no word: music, silence) and
"not_covered" (a chunk of [start, end] is missing: out of the program grid and its margins, or not imported).
"""

import logging
import os
from collections import OrderedDict
from collections.abc import Callable, Iterable
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
from sqlalchemy import Integer, Numeric, and_, cast, func, or_, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import Session

from postgres.schemas.advertising.models import (Ad, Ad_Occurrence,
                                                 Occurrence_Transcript)

logger = logging.getLogger(__name__)

PARIS = ZoneInfo("Europe/Paris")
UTC = ZoneInfo("UTC")
CHUNK_MS = 2 * 60 * 1000

STATUS_OK = "ok"
STATUS_EMPTY = "empty"
STATUS_NOT_COVERED = "not_covered"

# Mediatree transcripts of the barometre perimeter (the TV channels of the ads)
DEFAULT_SOURCES = "s3://mediatree"
# Folders of a channel kept in memory by a reader (a day of a news channel: about 200 000 words)
CACHE_DAYS = 4


def duration_ms_of_ad():
    """SQL: duration of the ad in milliseconds, the key of its broadcasts in occurrence_transcript. Always computed
    in SQL, so that the extraction and the joins round it the same way."""
    return cast(func.round(cast(Ad.duration_sec, Numeric) * 1000), Integer)


def to_ms(naive_utc: datetime) -> int:
    return int(naive_utc.replace(tzinfo=UTC).timestamp() * 1000)


def paris_day(naive_utc: datetime) -> date:
    return naive_utc.replace(tzinfo=UTC).astimezone(PARIS).date()


@dataclass
class DayWords:
    """Words of a channel and day folder, by time, and the start of its 2-minutes chunks (epoch ms)."""

    times_ms: np.ndarray
    words: np.ndarray
    chunk_starts_ms: np.ndarray

    @classmethod
    def empty(cls) -> "DayWords":
        return cls(
            np.array([], dtype=np.int64),
            np.array([], dtype=object),
            np.array([], dtype=np.int64),
        )


def day_words_of_table(table: pa.Table) -> DayWords:
    """DayWords of a parquet table with the columns `start` and `srt`."""
    if table.num_rows == 0:
        return DayWords.empty()
    starts = pc.cast(pc.cast(table["start"], pa.timestamp("ms", tz="UTC")), pa.int64())
    words = pc.list_flatten(table["srt"].combine_chunks())
    times = pc.struct_field(words, "cts_in_ms")
    texts = pc.struct_field(words, "text")
    keep = pc.and_(pc.is_valid(times), pc.is_valid(texts))
    times = pc.filter(times, keep).to_numpy(zero_copy_only=False).astype(np.int64)
    texts = pc.filter(texts, keep).to_numpy(zero_copy_only=False)
    order = np.argsort(times, kind="stable")
    return DayWords(
        times[order],
        texts[order],
        np.unique(starts.to_numpy(zero_copy_only=False).astype(np.int64)),
    )


def folder_glob(base: str, day: date, channel: str) -> str:
    return (
        f"{base.rstrip('/')}/year={day.year}/month={day.month}/day={day.day}/"
        f"channel={channel}/*.parquet"
    )


def connect_duckdb() -> duckdb.DuckDBPyConnection:
    """DuckDB with the S3 credentials of the job (BUCKET, BUCKET_SECRET), Scaleway fr-par."""
    con = duckdb.connect()
    key, secret = os.environ.get("BUCKET"), os.environ.get("BUCKET_SECRET")
    if key and secret:
        con.execute("INSTALL httpfs; LOAD httpfs;")

        def quote(value: str) -> str:
            return "'" + value.replace("'", "''") + "'"

        con.execute(
            "CREATE SECRET mediatree (TYPE s3, KEY_ID "
            + quote(key)
            + ", SECRET "
            + quote(secret)
            + ", REGION 'fr-par', ENDPOINT 's3.fr-par.scw.cloud', URL_STYLE 'path')"
        )
    return con


class DayReader:
    """Reads the day folders of the Mediatree transcripts, a few kept in memory."""

    def __init__(
        self, sources: list[str], con: duckdb.DuckDBPyConnection | None = None
    ):
        self.sources = sources
        self.con = con if con is not None else connect_duckdb()
        self._cache: OrderedDict[tuple[str, date], DayWords] = OrderedDict()
        self.nb_folders_read = 0

    def _read_folder(self, base: str, channel: str, day: date) -> DayWords | None:
        """None when the folder has no file."""
        try:
            table = self.con.execute(
                "SELECT start, srt FROM read_parquet(?, union_by_name = true)",
                [folder_glob(base, day, channel)],
            ).fetch_arrow_table()
        except duckdb.IOException as e:
            if "No files found" in str(e):
                return None
            raise
        self.nb_folders_read += 1
        return day_words_of_table(table)

    def day(self, channel: str, day: date) -> DayWords:
        key = (channel, day)
        if key in self._cache:
            self._cache.move_to_end(key)
            return self._cache[key]
        parts = [
            p for p in (self._read_folder(b, channel, day) for b in self.sources) if p
        ]
        if not parts:
            words = DayWords.empty()
        elif len(parts) == 1:
            words = parts[0]
        else:
            times = np.concatenate([p.times_ms for p in parts])
            texts = np.concatenate([p.words for p in parts])
            order = np.argsort(times, kind="stable")
            words = DayWords(
                times[order],
                texts[order],
                np.unique(np.concatenate([p.chunk_starts_ms for p in parts])),
            )
        self._cache[key] = words
        if len(self._cache) > CACHE_DAYS:
            self._cache.popitem(last=False)
        return words


def covered(chunk_starts_ms: np.ndarray, start_ms: int, end_ms: int) -> bool:
    """Whether the 2-minutes chunks cover the whole [start, end)."""
    if len(chunk_starts_ms) == 0 or end_ms <= start_ms:
        return False
    position = start_ms
    index = int(np.searchsorted(chunk_starts_ms, position - CHUNK_MS + 1))
    while position < end_ms:
        if index >= len(chunk_starts_ms) or chunk_starts_ms[index] > position:
            return False
        position = max(position, int(chunk_starts_ms[index]) + CHUNK_MS)
        index += 1
    return True


@dataclass(frozen=True)
class Extracted:
    transcript: str | None
    nb_words: int
    status: str


def extract(
    days: list[DayWords], start_ms: int, end_ms: int, margin_ms: int
) -> Extracted:
    """Transcript of the broadcast [start, end) from the folders that may hold it."""
    chunk_starts = (
        np.unique(np.concatenate([d.chunk_starts_ms for d in days]))
        if days
        else np.array([], dtype=np.int64)
    )
    if not covered(chunk_starts, start_ms, end_ms):
        return Extracted(None, 0, STATUS_NOT_COVERED)
    pairs = []
    for d in days:
        first = int(np.searchsorted(d.times_ms, start_ms - margin_ms))
        last = int(np.searchsorted(d.times_ms, end_ms + margin_ms, side="right"))
        pairs.extend(zip(d.times_ms[first:last].tolist(), d.words[first:last].tolist()))
    # the same chunk in two folders (shows on both sides of midnight): each word once
    words = [w for _, w in sorted(set(pairs), key=lambda p: p[0]) if str(w).strip()]
    if not words:
        return Extracted("", 0, STATUS_EMPTY)
    return Extracted(" ".join(str(w).strip() for w in words), len(words), STATUS_OK)


def days_of(start_ms: int, end_ms: int, margin_ms: int) -> list[date]:
    """Paris day folders that may hold the broadcast: its days, and the day before (a show crossing midnight is in
    the folder of the day it starts)."""
    first = datetime.fromtimestamp((start_ms - margin_ms) / 1000, tz=PARIS).date()
    last = datetime.fromtimestamp((end_ms + margin_ms) / 1000, tz=PARIS).date()
    days, day = [], first - timedelta(days=1)
    while day <= last:
        days.append(day)
        day += timedelta(days=1)
    return days


# ---------- database


@dataclass(frozen=True)
class Broadcast:
    channel_name: str
    occurrence_date: datetime  # naive UTC
    duration_ms: int


def _pending_condition(margin_ms: int, retry_not_covered: bool):
    conditions = [
        Occurrence_Transcript.channel_name.is_(None),
        Occurrence_Transcript.margin_ms != margin_ms,
    ]
    if retry_not_covered:
        conditions.append(Occurrence_Transcript.status == STATUS_NOT_COVERED)
    return or_(*conditions)


def _broadcasts_query(
    start: datetime | None,
    end: datetime | None,
    margin_ms: int,
    retry_not_covered: bool,
):
    """Live broadcasts of live ads between start and end (naive UTC) whose transcript is missing or was extracted
    with another margin."""
    duration_ms = duration_ms_of_ad()
    conditions = [Ad_Occurrence.deleted_at.is_(None), Ad.deleted_at.is_(None)]
    if start is not None:
        conditions.append(Ad_Occurrence.occurrence_date >= start)
    if end is not None:
        conditions.append(Ad_Occurrence.occurrence_date < end)
    return (
        select(
            Ad_Occurrence.channel_name,
            Ad_Occurrence.occurrence_date,
            duration_ms.label("duration_ms"),
        )
        .join(Ad, Ad.id == Ad_Occurrence.ad_id)
        .outerjoin(
            Occurrence_Transcript,
            and_(
                Occurrence_Transcript.channel_name == Ad_Occurrence.channel_name,
                Occurrence_Transcript.occurrence_date == Ad_Occurrence.occurrence_date,
                Occurrence_Transcript.duration_ms == duration_ms,
            ),
        )
        .where(*conditions, _pending_condition(margin_ms, retry_not_covered))
    )


def pending_months(
    session: Session,
    start: datetime | None,
    end: datetime | None,
    margin_ms: int,
    retry_not_covered: bool,
) -> list[tuple[str, date, int]]:
    """(channel, first day of the month UTC, number of broadcasts) to extract, the biggest first."""
    query = _broadcasts_query(start, end, margin_ms, retry_not_covered).subquery()
    month = func.date_trunc("month", query.c.occurrence_date)
    rows = session.execute(
        select(query.c.channel_name, month.label("month"), func.count())
        .group_by(query.c.channel_name, month)
        .order_by(func.count().desc())
    ).all()
    return [(channel, m.date(), n) for channel, m, n in rows]


def pending_broadcasts(
    session: Session,
    channel: str,
    start: datetime,
    end: datetime,
    margin_ms: int,
    retry_not_covered: bool,
) -> list[Broadcast]:
    rows = session.execute(
        _broadcasts_query(start, end, margin_ms, retry_not_covered)
        .where(Ad_Occurrence.channel_name == channel)
        .distinct()
        .order_by(Ad_Occurrence.occurrence_date)
    ).all()
    return [Broadcast(*row) for row in rows]


def save(session: Session, rows: list[dict]) -> None:
    """Insert or replace the transcripts (one transaction)."""
    for i in range(0, len(rows), 2000):
        statement = insert(Occurrence_Transcript).values(rows[i : i + 2000])
        session.execute(
            statement.on_conflict_do_update(
                index_elements=["channel_name", "occurrence_date", "duration_ms"],
                set_={
                    "transcript": statement.excluded.transcript,
                    "nb_words": statement.excluded.nb_words,
                    "margin_ms": statement.excluded.margin_ms,
                    "status": statement.excluded.status,
                    "updated_at": func.now(),
                },
            )
        )
    session.commit()


def extract_broadcasts(
    reader: DayReader, broadcasts: Iterable[Broadcast], margin_ms: int
) -> list[dict]:
    """Rows of occurrence_transcript for the broadcasts (in date order, so that the reader's cache serves them)."""
    rows = []
    for b in broadcasts:
        start_ms = to_ms(b.occurrence_date)
        end_ms = start_ms + b.duration_ms
        days = [
            reader.day(b.channel_name, d) for d in days_of(start_ms, end_ms, margin_ms)
        ]
        result = extract(days, start_ms, end_ms, margin_ms)
        rows.append(
            {
                "channel_name": b.channel_name,
                "occurrence_date": b.occurrence_date,
                "duration_ms": b.duration_ms,
                "transcript": result.transcript,
                "nb_words": result.nb_words,
                "margin_ms": margin_ms,
                "status": result.status,
            }
        )
    return rows


@dataclass
class ExtractionStats:
    nb_broadcasts: int = 0
    nb_folders_read: int = 0
    statuses: dict | None = None


def run_extraction(
    session_factory: Callable[[], Session],
    start: datetime | None,
    end: datetime | None,
    margin_ms: int,
    sources: list[str],
    retry_not_covered: bool = False,
    workers: int = 8,
    reader_factory: Callable[[], DayReader] | None = None,
) -> ExtractionStats:
    """Extract and save the missing transcripts of the window, one task per channel and month (UTC), in parallel."""
    with session_factory() as session:
        months = pending_months(session, start, end, margin_ms, retry_not_covered)
    total = sum(n for _, _, n in months)
    logger.info(
        f"Transcripts to extract: {total} broadcast(s) in {len(months)} channel-month(s)"
    )
    stats = ExtractionStats(statuses={})
    if not months:
        return stats

    def task(channel: str, month: date) -> tuple[int, int, dict]:
        month_start = datetime(month.year, month.month, 1)
        month_end = datetime(month.year + month.month // 12, month.month % 12 + 1, 1)
        task_start = max(month_start, start) if start else month_start
        task_end = min(month_end, end) if end else month_end
        reader = reader_factory() if reader_factory else DayReader(sources)
        counts: dict[str, int] = {}
        nb = 0
        with session_factory() as session:
            broadcasts = pending_broadcasts(
                session, channel, task_start, task_end, margin_ms, retry_not_covered
            )
            # one transaction per Paris day: a stopped run keeps the days done
            by_day: dict[date, list[Broadcast]] = OrderedDict()
            for b in broadcasts:
                by_day.setdefault(paris_day(b.occurrence_date), []).append(b)
            for day_broadcasts in by_day.values():
                rows = extract_broadcasts(reader, day_broadcasts, margin_ms)
                save(session, rows)
                nb += len(rows)
                for r in rows:
                    counts[r["status"]] = counts.get(r["status"], 0) + 1
        logger.info(
            f"Transcripts of {channel} {month:%Y-%m}: {nb} broadcast(s) {counts}"
        )
        return nb, reader.nb_folders_read, counts

    with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
        futures = [pool.submit(task, channel, month) for channel, month, _ in months]
        for future in as_completed(futures):
            nb, folders, counts = future.result()
            stats.nb_broadcasts += nb
            stats.nb_folders_read += folders
            for k, v in counts.items():
                stats.statuses[k] = stats.statuses.get(k, 0) + v
    return stats
