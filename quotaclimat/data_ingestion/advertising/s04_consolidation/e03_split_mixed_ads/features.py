"""Mosaic and transcript of the representatives of an ad, and of the ad's own video.

The mosaics already made by the screenshots job (s05_enrichment/e02_screenshots) are reused. The missing ones
are made the same way, from the 2-minutes archives of the mediatree bucket, and saved in
advertising.ad_screenshot like the screenshots job does. The transcript of a representative is read, for the same
channel and day, from the Mediatree transcripts saved by the main pipeline (mediatree_transcripts.py), and saved in
ad_screenshot.transcript.
"""

import asyncio
import logging
import os
import shutil
import tempfile
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

import numpy as np
from sqlalchemy import update

from postgres.schemas.advertising.models import Ad_Screenshot
from quotaclimat.data_ingestion.advertising.s04_consolidation.e03_split_mixed_ads.mediatree_transcripts import (
    MediatreeTranscripts,
)
from quotaclimat.data_ingestion.advertising.s04_consolidation.e03_split_mixed_ads.selection import (
    Occurrence,
)
from quotaclimat.data_ingestion.advertising.s04_consolidation.e03_split_mixed_ads.similarity import (
    Features,
    mosaic_hashes,
    mosaic_size,
)
from quotaclimat.data_ingestion.advertising.s05_enrichment.e02_screenshots.frames import (
    FRAME_HEIGHT,
    FRAME_WIDTH,
    MOSAIC_COLUMNS,
    NB_FRAMES,
    frame_offsets,
    frame_positions_in_parts,
)
from quotaclimat.data_ingestion.advertising.s05_enrichment.e02_screenshots.run import (
    LOCAL_CACHE_DIR as SCREENSHOTS_CACHE_DIR,
)
from quotaclimat.data_ingestion.advertising.s05_enrichment.e02_screenshots.run import (
    ScreenshotResult,
    _screenshot_occurrence,
    save_results,
    screenshot_s3_key,
)
from quotaclimat.data_ingestion.advertising.tools.mediatree.bucket_mediatree import (
    cleanup_day_media_parts,
    download_media_parts,
    list_available_part_starts,
)

logger = logging.getLogger(__name__)

LOCAL_CACHE_DIR = "./.cache/split_mixed_ads"


async def _run(*args: str, stdin: bytes | None = None) -> bytes:
    process = await asyncio.create_subprocess_exec(
        *args,
        stdin=asyncio.subprocess.PIPE if stdin is not None else None,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    stdout, stderr = await process.communicate(stdin)
    if process.returncode != 0:
        raise RuntimeError(f"{args[0]} failed: {stderr.decode(errors='replace')[:500]}")
    return stdout


async def grey_mosaic(
    fs, target_type: str, target_id: str, nb_frames: int
) -> np.ndarray | None:
    """The mosaic of the bucket as a grey image (2D array), None when it can't be read."""
    width, height = mosaic_size(nb_frames, MOSAIC_COLUMNS, FRAME_WIDTH, FRAME_HEIGHT)
    try:
        jpg = await fs._cat_file(screenshot_s3_key(target_type, target_id))
        raw = await _run(
            "ffmpeg",
            "-loglevel",
            "error",
            "-i",
            "-",
            "-f",
            "rawvideo",
            "-pix_fmt",
            "gray",
            "-",
            stdin=jpg,
        )
    except Exception as e:
        logger.warning(f"Mosaic of {target_type} {target_id} not read: {e}")
        return None
    if len(raw) != width * height:
        logger.warning(
            f"Mosaic of {target_type} {target_id}: {len(raw)} pixels, {width}x{height} expected"
        )
        return None
    return np.frombuffer(raw, dtype=np.uint8).reshape(height, width)


async def hashes_of(fs, row: Ad_Screenshot | ScreenshotResult | None) -> list | None:
    if row is None or row.status != "done":
        return None
    nb_frames = len(row.frame_offsets_sec or []) or NB_FRAMES
    mosaic = await grey_mosaic(fs, row.target_type, row.target_id, nb_frames)
    if mosaic is None:
        return None
    return mosaic_hashes(mosaic, nb_frames, MOSAIC_COLUMNS, FRAME_WIDTH, FRAME_HEIGHT)


@dataclass
class Extracted:
    """What the extraction made for the occurrences (to save) and their features."""

    screenshots: list[ScreenshotResult]
    transcripts: dict[str, tuple[str, dict]]  # occurrence id -> (transcript, details)


def _utc(d: datetime) -> datetime:
    return d.replace(tzinfo=timezone.utc)


async def extract_channel_day(
    fs,
    channel: str,
    occurrences: list[Occurrence],
    need_mosaic: set[str],
    need_transcript: set[str],
    transcripts: MediatreeTranscripts | None,
    semaphore: asyncio.Semaphore,
) -> Extracted:
    """Mosaics and transcripts of occurrences of one channel (and day). Mosaics: the archives are listed first,
    the ones needed downloaded once; an occurrence whose archives are missing gets a missing_source mosaic.
    Transcripts: the Mediatree transcripts of the channel and day, read once."""
    extracted = Extracted([], {})
    if transcripts is not None:
        for occurrence in occurrences:
            if occurrence.id in need_transcript:
                start = _utc(occurrence.occurrence_date)
                result = await transcripts.transcript(
                    fs,
                    channel,
                    start,
                    start + timedelta(seconds=occurrence.duration_sec),
                )
                if result is not None:
                    extracted.transcripts[occurrence.id] = result
    planned = []
    available: dict = {}
    part_starts: set[datetime] = set()
    for occurrence in occurrences:
        start = _utc(occurrence.occurrence_date)
        offsets = frame_offsets(occurrence.duration_sec)
        positions = frame_positions_in_parts(start, offsets)
        mosaic_parts = {p for p, _ in positions}
        if occurrence.id not in need_mosaic:
            continue
        for day in {p.date() for p in mosaic_parts} - available.keys():
            available[day] = await list_available_part_starts(fs, channel, day)
        missing = sorted(p for p in mosaic_parts if p not in available[p.date()])
        if missing:
            extracted.screenshots.append(
                ScreenshotResult(
                    target_type="occurrence",
                    target_id=occurrence.id,
                    ad_id=occurrence.ad_id,
                    status="missing_source",
                    source="mediatree_archive",
                    frame_offsets_sec=offsets,
                    details={"missing_parts": [p.isoformat() for p in missing]},
                )
            )
            continue
        planned.append((occurrence, positions, offsets))
        part_starts |= mosaic_parts
    if not planned:
        return extracted

    os.makedirs(LOCAL_CACHE_DIR, exist_ok=True)
    os.makedirs(SCREENSHOTS_CACHE_DIR, exist_ok=True)
    local_dir = tempfile.mkdtemp(dir=LOCAL_CACHE_DIR, prefix=f"{channel}_")
    try:
        parts = await download_media_parts(
            fs, channel, part_starts, local_dir, formats=("mp4",), disable_progress=True
        )

        async def one(occurrence, positions, offsets):
            async with semaphore:
                extracted.screenshots.append(
                    await _screenshot_occurrence(
                        fs, occurrence, positions, offsets, parts
                    )
                )

        await asyncio.gather(*(one(*p) for p in planned))
    finally:
        cleanup_day_media_parts(local_dir)
        shutil.rmtree(local_dir, ignore_errors=True)
    return extracted


async def extract(
    fs,
    occurrences: list[Occurrence],
    need_mosaic: set[str],
    need_transcript: set[str],
    transcripts: MediatreeTranscripts | None,
    concurrency: int,
) -> Extracted:
    """extract_channel_day for each channel and UTC day of the occurrences."""
    groups = defaultdict(list)
    for occurrence in occurrences:
        groups[(occurrence.channel_name, occurrence.occurrence_date.date())].append(
            occurrence
        )
    semaphore = asyncio.Semaphore(concurrency)
    results = await asyncio.gather(
        *(
            extract_channel_day(
                fs, channel, group, need_mosaic, need_transcript, transcripts, semaphore
            )
            for (channel, _), group in sorted(groups.items())
        )
    )
    return Extracted(
        [s for r in results for s in r.screenshots],
        {k: v for r in results for k, v in r.transcripts.items()},
    )


def save_extracted(session, extracted: Extracted) -> None:
    """Mosaics (as the screenshots job), then transcripts on their rows."""
    save_results(session, extracted.screenshots)
    for occurrence_id, (transcript, details) in extracted.transcripts.items():
        session.execute(
            update(Ad_Screenshot)
            .where(
                Ad_Screenshot.target_type == "occurrence",
                Ad_Screenshot.target_id == occurrence_id,
            )
            .values(transcript=transcript, transcript_details=details)
        )
    session.commit()


async def features_of(
    fs, row: Ad_Screenshot | ScreenshotResult | None, transcript: str | None
) -> Features:
    return Features(hashes=await hashes_of(fs, row), transcript=transcript)
