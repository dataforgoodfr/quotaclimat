"""Transcripts of the split of the mixed ads, read from the Mediatree parquet files of the main pipeline (no
database, the bucket replaced)."""

import asyncio
import io
from datetime import datetime, timedelta, timezone

import pandas as pd

from quotaclimat.data_ingestion.advertising.s04_consolidation.e03_split_mixed_ads import (
    features as split_features,
)
from quotaclimat.data_ingestion.advertising.s04_consolidation.e03_split_mixed_ads.mediatree_transcripts import (
    CHUNK_MS,
    MediatreeTranscripts,
    Source,
    covered,
    sources_from_env,
)
from quotaclimat.data_ingestion.advertising.s04_consolidation.e03_split_mixed_ads.selection import (
    Occurrence,
)

UTC = timezone.utc


def ms(d: datetime) -> int:
    return int(d.timestamp() * 1000)


def parquet(chunks: list[tuple[datetime, list[tuple[datetime, str]]]]) -> bytes:
    """A parquet file as the daily import writes it: one row per 2-minutes chunk, `start` in Paris time."""
    df = pd.DataFrame(
        {
            "start": [
                pd.Timestamp(start).tz_convert("Europe/Paris") for start, _ in chunks
            ],
            "srt": [
                [
                    {"duration_ms": 300, "cts_in_ms": ms(t), "text": text}
                    for t, text in words
                ]
                for _, words in chunks
            ],
            "plaintext": [" ".join(w for _, w in words) for _, words in chunks],
            "channel_name": ["tf1"] * len(chunks),
        }
    )
    buffer = io.BytesIO()
    df.to_parquet(buffer, compression="gzip")
    return buffer.getvalue()


class FakeBucket:
    def __init__(self, files: dict[str, bytes]):
        self.files = files
        self.listed = []

    async def _ls(self, folder):
        self.listed.append(folder)
        keys = [k for k in self.files if k.startswith(folder + "/")]
        if not keys:
            raise FileNotFoundError(folder)
        return keys

    async def _cat_file(self, key):
        return self.files[key]


# 2026-03-10 20:00 UTC = 21:00 in Paris
CHUNK = datetime(2026, 3, 10, 20, 0, tzinfo=UTC)
AD_START = CHUNK + timedelta(seconds=30)


def words_every_second(start: datetime, text: str) -> list[tuple[datetime, str]]:
    return [(start + timedelta(seconds=i), w) for i, w in enumerate(text.split())]


def test_sources():
    assert Source.parse("mediatree") == Source("mediatree", "")
    source = Source.parse("mediatree-extended-perimeter-prod/country=france")
    assert source.folder(datetime(2026, 3, 1).date(), "fr3-idf") == (
        "mediatree-extended-perimeter-prod/country=france/year=2026/month=3/day=1/channel=fr3-idf"
    )
    assert [s.bucket for s in sources_from_env()] == [
        "mediatree",
        "mediatree-extended-perimeter-prod",
    ]


def test_covered():
    chunks = {ms(CHUNK), ms(CHUNK) + CHUNK_MS}
    assert covered(chunks, ms(AD_START), ms(AD_START) + 20_000)
    # over two chunks
    assert covered(chunks, ms(CHUNK) + 110_000, ms(CHUNK) + 130_000)
    # beyond the last chunk, or before the first one
    assert not covered(chunks, ms(CHUNK) + 230_000, ms(CHUNK) + 250_000)
    assert not covered(chunks, ms(CHUNK) - 10_000, ms(CHUNK) + 10_000)
    # a missing chunk in the middle
    assert not covered(
        {ms(CHUNK), ms(CHUNK) + 2 * CHUNK_MS},
        ms(CHUNK) + 110_000,
        ms(CHUNK) + 250_000,
    )
    assert not covered(set(), 0, 1)


def test_transcript_of_a_broadcast():
    words = (
        words_every_second(CHUNK, "fin du journal")
        + words_every_second(AD_START, "renault clio a partir de 199 euros")
        + words_every_second(AD_START + timedelta(seconds=20), "la suite du programme")
    )
    folder = "mediatree/year=2026/month=3/day=10/channel=tf1"
    fs = FakeBucket({f"{folder}/part-0.parquet": parquet([(CHUNK, words)])})
    reader = MediatreeTranscripts([Source("mediatree")])

    text, details = asyncio.run(
        reader.transcript(fs, "tf1", AD_START, AD_START + timedelta(seconds=20))
    )
    assert text == "renault clio a partir de 199 euros"
    assert details["source"] == "mediatree" and details["nb_words"] == 7

    # nothing said in a transcribed chunk: "" (music only), not None
    text, _ = asyncio.run(
        reader.transcript(
            fs,
            "tf1",
            CHUNK + timedelta(seconds=60),
            CHUNK + timedelta(seconds=80),
        )
    )
    assert text == ""
    # out of the transcribed chunks (out of the program grid): None
    assert (
        asyncio.run(
            reader.transcript(
                fs,
                "tf1",
                CHUNK + timedelta(minutes=5),
                CHUNK + timedelta(minutes=5, seconds=20),
            )
        )
        is None
    )
    # the channel and day are read once
    assert fs.listed == [folder]


def test_transcript_from_both_perimeters_and_over_midnight():
    # 22:59:50 UTC = 23:59:50 in Paris: the broadcast is over two Paris days
    chunk = datetime(2026, 3, 10, 22, 58, tzinfo=UTC)
    next_chunk = chunk + timedelta(minutes=2)
    start = chunk + timedelta(seconds=110)
    first = words_every_second(start, "renault clio a partir")
    second = words_every_second(next_chunk, "de 199 euros")
    fs = FakeBucket(
        {
            # same chunk in both perimeters: its words once
            "mediatree/year=2026/month=3/day=10/channel=tf1/a.parquet": parquet(
                [(chunk, first)]
            ),
            "ext/country=france/year=2026/month=3/day=10/channel=tf1/b.parquet": parquet(
                [(chunk, first)]
            ),
            "ext/country=france/year=2026/month=3/day=11/channel=tf1/c.parquet": parquet(
                [(next_chunk, second)]
            ),
        }
    )
    reader = MediatreeTranscripts(
        [Source("mediatree"), Source.parse("ext/country=france")]
    )
    text, details = asyncio.run(
        reader.transcript(fs, "tf1", start, start + timedelta(seconds=20))
    )
    assert text == "renault clio a partir de 199 euros"
    assert len(details["files"]) == 3


def test_extraction_reads_the_transcripts_without_the_archives():
    words = words_every_second(AD_START, "renault clio a partir de 199 euros")
    fs = FakeBucket(
        {
            "mediatree/year=2026/month=3/day=10/channel=tf1/a.parquet": parquet(
                [(CHUNK, words)]
            )
        }
    )
    occurrence = Occurrence(
        "occ", "ad", AD_START.replace(tzinfo=None), "tf1", duration_sec=20
    )
    out_of_grid = Occurrence(
        "occ2",
        "ad",
        (CHUNK + timedelta(hours=3)).replace(tzinfo=None),
        "tf1",
        duration_sec=20,
    )
    extracted = asyncio.run(
        split_features.extract(
            fs,
            [occurrence, out_of_grid],
            need_mosaic=set(),
            need_transcript={"occ", "occ2"},
            transcripts=MediatreeTranscripts([Source("mediatree")]),
            concurrency=2,
        )
    )
    assert extracted.screenshots == []
    assert extracted.transcripts["occ"][0] == "renault clio a partir de 199 euros"
    assert "occ2" not in extracted.transcripts
