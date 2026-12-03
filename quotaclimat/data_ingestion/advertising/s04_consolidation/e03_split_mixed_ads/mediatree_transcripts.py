"""Transcripts of broadcasts, read from the Mediatree transcripts saved by the main pipeline.

The daily import (quotaclimat/data_processing/mediatree/s3/api_to_s3.py) saves the Mediatree API answers as parquet
files, one folder per day (Paris time) and channel: <bucket>/[country=<name>/]year=<y>/month=<m>/day=<d>/channel=<c>/.
Each row is a 2-minutes chunk (`start`) with its words and their time (`srt`: `cts_in_ms`, epoch milliseconds). The
transcript of a broadcast is the words said between its start and its end. Only the shows of the program grid are
imported: a broadcast out of them has no transcript (None, not "").
"""

import io
import logging
import os
from bisect import bisect_left
from collections import OrderedDict
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import numpy as np
import pyarrow.parquet as pq

logger = logging.getLogger(__name__)

PARIS = ZoneInfo("Europe/Paris")
CHUNK_MS = 2 * 60 * 1000
# Barometre perimeter, then extended perimeter ("Droit à l'info", fr3-idf among others)
DEFAULT_BUCKETS = "mediatree,mediatree-extended-perimeter-prod/country=france"
# Channel and days kept in memory (a day of a channel: a few MB)
CACHE_SIZE = 16


@dataclass(frozen=True)
class Source:
    bucket: str
    prefix: str = ""  # partition before year=, e.g. "country=france/"

    @classmethod
    def parse(cls, text: str) -> "Source":
        bucket, _, prefix = text.strip().strip("/").partition("/")
        return cls(bucket, f"{prefix}/" if prefix else "")

    def folder(self, day: date, channel: str) -> str:
        return (
            f"{self.bucket}/{self.prefix}year={day.year}/month={day.month}/day={day.day}/"
            f"channel={channel}"
        )


def sources_from_env() -> list[Source]:
    text = os.environ.get("TRANSCRIPT_BUCKETS") or DEFAULT_BUCKETS
    return [Source.parse(s) for s in text.split(",") if s.strip()]


@dataclass
class DayWords:
    """Words of a channel and day, by time, and the 2-minutes chunks that were transcribed."""

    times_ms: np.ndarray  # sorted
    words: list[str]
    chunk_starts_ms: set[int]
    files: list[str]

    @classmethod
    def empty(cls) -> "DayWords":
        return cls(np.array([], dtype=np.int64), [], set(), [])


def words_of_table(table) -> tuple[list[tuple[int, str]], set[int]]:
    """(time, word) of the rows of a parquet table, and the start of their chunks (epoch ms)."""
    words, chunks = [], set()
    columns = table.to_pydict()
    for start, srt in zip(columns["start"], columns["srt"]):
        if start is not None:
            if isinstance(start, datetime):
                start = start if start.tzinfo else start.replace(tzinfo=timezone.utc)
                chunks.add(int(start.timestamp() * 1000))
            else:  # epoch seconds, as the API answers
                chunks.add(int(start) * 1000)
        for word in srt or []:
            text = (word.get("text") or "").strip()
            if text and word.get("cts_in_ms") is not None:
                words.append((int(word["cts_in_ms"]), text))
    return words, chunks


class MediatreeTranscripts:
    def __init__(self, sources: list[Source] | None = None):
        self.sources = sources if sources is not None else sources_from_env()
        self._cache: OrderedDict[tuple[str, date], DayWords] = OrderedDict()

    async def _read_day(self, fs, channel: str, day: date) -> DayWords:
        words, chunks, files = [], set(), []
        for source in self.sources:
            folder = source.folder(day, channel)
            try:
                keys = [k for k in await fs._ls(folder) if k.endswith(".parquet")]
            except FileNotFoundError:
                continue
            except Exception as e:
                logger.warning(f"Transcripts of {folder} not listed: {e}")
                continue
            for key in keys:
                try:
                    data = await fs._cat_file(key)
                    table = pq.read_table(io.BytesIO(data), columns=["start", "srt"])
                except Exception as e:
                    logger.warning(f"Transcripts of {key} not read: {e}")
                    continue
                file_words, file_chunks = words_of_table(table)
                words += file_words
                chunks |= file_chunks
                files.append(key)
        # the same chunk in both perimeters: keep each word once
        words = sorted(set(words))
        return DayWords(
            np.array([t for t, _ in words], dtype=np.int64),
            [w for _, w in words],
            chunks,
            files,
        )

    async def day(self, fs, channel: str, day: date) -> DayWords:
        key = (channel, day)
        if key in self._cache:
            self._cache.move_to_end(key)
            return self._cache[key]
        words = await self._read_day(fs, channel, day)
        self._cache[key] = words
        if len(self._cache) > CACHE_SIZE:
            self._cache.popitem(last=False)
        return words

    async def transcript(
        self, fs, channel: str, start: datetime, end: datetime
    ) -> tuple[str, dict] | None:
        """Words said on the channel between start and end (UTC, aware): None when Mediatree has no transcript
        of the whole broadcast (out of the program grid, or not imported), "" when nothing was said."""
        start_ms = int(start.timestamp() * 1000)
        end_ms = int(end.timestamp() * 1000)
        days = sorted(
            {
                start.astimezone(PARIS).date(),
                (end - timedelta(milliseconds=1)).astimezone(PARIS).date(),
            }
        )
        times, words, chunks, files = np.array([], dtype=np.int64), [], set(), []
        for day in days:
            day_words = await self.day(fs, channel, day)
            times = np.concatenate([times, day_words.times_ms])
            words += day_words.words
            chunks |= day_words.chunk_starts_ms
            files += day_words.files
        if not covered(chunks, start_ms, end_ms):
            return None
        first = bisect_left(times, start_ms)
        last = bisect_left(times, end_ms)
        text = " ".join(words[first:last])
        return text, {
            "source": "mediatree",
            "nb_words": last - first,
            "files": sorted(set(files)),
            "at": datetime.now(timezone.utc).isoformat(),
        }


def covered(chunk_starts_ms: set[int], start_ms: int, end_ms: int) -> bool:
    """Whether the 2-minutes chunks cover the whole [start, end)."""
    if not chunk_starts_ms or end_ms <= start_ms:
        return False
    starts = sorted(chunk_starts_ms)
    position = start_ms
    index = bisect_left(starts, position - CHUNK_MS + 1)
    while position < end_ms:
        if index >= len(starts) or starts[index] > position:
            return False
        position = max(position, starts[index] + CHUNK_MS)
        index += 1
    return True
