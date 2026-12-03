"""Mosaic and transcript of the representatives of an ad, and of the ad's own video.

The mosaics already made by the screenshots job (s05_enrichment/e02_screenshots) are reused. The missing ones
are made the same way, from the 2-minutes archives of the mediatree bucket, and saved in
advertising.ad_screenshot like the screenshots job does. The transcript of a representative is the audio of the
broadcast cut from the same archives (downloaded once per channel and day), sent to the speech-to-text model of
the classification (ASR_*, see s03_classification/README.md), and saved in ad_screenshot.transcript.
"""

import asyncio
import io
import logging
import os
import shutil
import tempfile
import wave
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

import numpy as np
from sqlalchemy import update

from postgres.schemas.advertising.models import Ad_Screenshot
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
    extract_segment,
    list_available_part_starts,
    required_part_starts,
)

logger = logging.getLogger(__name__)

LOCAL_CACHE_DIR = "./.cache/split_mixed_ads"
SAMPLE_RATE = 16000
# Loudness (16-bit scale) under which a broadcast is taken as silent, as the ASR stage of the classification
SILENCE_RMS = 30.0


def _env(name: str):
    return field(default_factory=lambda: os.environ.get(name) or None)


@dataclass
class AsrSettings:
    url: str | None = _env("ASR_API_URL")
    token: str | None = _env("ASR_API_TOKEN")
    model: str | None = _env("ASR_MODEL_NAME")
    language: str | None = _env("ASR_LANGUAGE")

    @property
    def enabled(self) -> bool:
        return bool(self.url and self.model)


class Transcriber:
    """Speech-to-text of a broadcast, with the endpoint of the classification (OpenAI-compatible
    /audio/transcriptions)."""

    def __init__(self, settings: AsrSettings):
        from openai import OpenAI

        self.settings = settings
        self.client = OpenAI(
            base_url=settings.url,
            api_key=settings.token or "none",
            timeout=120,
            max_retries=1,
        )

    def transcribe(self, wav: bytes) -> str | None:
        from openai import NOT_GIVEN, APIError

        try:
            response = self.client.audio.transcriptions.create(
                model=self.settings.model,
                file=("audio.wav", wav, "audio/wav"),
                language=self.settings.language or NOT_GIVEN,
                temperature=0.0,
            )
        except APIError as e:
            logger.warning(f"Speech-to-text failed: {type(e).__name__}: {e}")
            return None
        return response.text.strip()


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


async def audio_samples(audio_path: str) -> np.ndarray:
    """16 kHz mono 16-bit samples of an audio file."""
    raw = await _run(
        "ffmpeg",
        "-loglevel",
        "error",
        "-i",
        audio_path,
        "-f",
        "s16le",
        "-ac",
        "1",
        "-ar",
        str(SAMPLE_RATE),
        "-",
    )
    return np.frombuffer(raw, dtype="<i2")


def is_silent(samples: np.ndarray) -> bool:
    if samples.size == 0:
        return True
    return float(np.sqrt(np.mean(samples.astype(np.float64) ** 2))) < SILENCE_RMS


def wav_bytes(samples: np.ndarray) -> bytes:
    buffer = io.BytesIO()
    with wave.open(buffer, "wb") as wav:
        wav.setnchannels(1)
        wav.setsampwidth(2)
        wav.setframerate(SAMPLE_RATE)
        wav.writeframes(samples.astype("<i2").tobytes())
    return buffer.getvalue()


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


async def _transcribe_occurrence(
    occurrence: Occurrence, parts: dict, transcriber: Transcriber, work_dir: str
) -> tuple[str, dict] | None:
    start = _utc(occurrence.occurrence_date)
    end = start + timedelta(seconds=occurrence.duration_sec)
    audio_path = os.path.join(work_dir, f"{occurrence.id}.mp3")
    try:
        if not await extract_segment(parts, start, end, "mp3", audio_path):
            return None
        samples = await audio_samples(audio_path)
    except Exception as e:
        logger.warning(f"Audio of occurrence {occurrence.id} not read: {e}")
        return None
    finally:
        if os.path.exists(audio_path):
            os.remove(audio_path)
    details = {
        "model": transcriber.settings.model,
        "at": datetime.now(timezone.utc).isoformat(),
    }
    if is_silent(samples):
        return "", {**details, "silent": True}
    text = await asyncio.to_thread(transcriber.transcribe, wav_bytes(samples))
    if text is None:
        return None
    return text, {**details, "silent": False}


async def extract_channel_day(
    fs,
    channel: str,
    occurrences: list[Occurrence],
    need_mosaic: set[str],
    need_transcript: set[str],
    transcriber: Transcriber | None,
    semaphore: asyncio.Semaphore,
) -> Extracted:
    """Mosaics and transcripts of occurrences of one channel (and day): the archives are listed first, the ones
    needed downloaded once. An occurrence whose archives are missing gets a missing_source mosaic and no
    transcript."""
    extracted = Extracted([], {})
    planned = []
    available: dict = {}
    part_starts: set[datetime] = set()
    for occurrence in occurrences:
        start = _utc(occurrence.occurrence_date)
        offsets = frame_offsets(occurrence.duration_sec)
        positions = frame_positions_in_parts(start, offsets)
        mosaic_parts = {p for p, _ in positions}
        audio_parts = required_part_starts(
            [(start, start + timedelta(seconds=occurrence.duration_sec))]
        )
        for day in {p.date() for p in mosaic_parts | audio_parts} - available.keys():
            available[day] = await list_available_part_starts(fs, channel, day)
        missing = sorted(
            p for p in mosaic_parts | audio_parts if p not in available[p.date()]
        )
        wants_mosaic = occurrence.id in need_mosaic
        wants_transcript = occurrence.id in need_transcript and transcriber is not None
        if missing:
            if wants_mosaic:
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
        if wants_mosaic or wants_transcript:
            planned.append(
                (occurrence, positions, offsets, wants_mosaic, wants_transcript)
            )
            part_starts |= (mosaic_parts if wants_mosaic else set()) | (
                audio_parts if wants_transcript else set()
            )
    if not planned:
        return extracted

    formats = tuple(
        f
        for f, wanted in (
            ("mp3", any(p[4] for p in planned)),
            ("mp4", any(p[3] for p in planned)),
        )
        if wanted
    )
    os.makedirs(LOCAL_CACHE_DIR, exist_ok=True)
    os.makedirs(SCREENSHOTS_CACHE_DIR, exist_ok=True)
    local_dir = tempfile.mkdtemp(dir=LOCAL_CACHE_DIR, prefix=f"{channel}_")
    try:
        parts = await download_media_parts(
            fs, channel, part_starts, local_dir, formats=formats, disable_progress=True
        )

        async def one(occurrence, positions, offsets, wants_mosaic, wants_transcript):
            async with semaphore:
                if wants_mosaic:
                    extracted.screenshots.append(
                        await _screenshot_occurrence(
                            fs, occurrence, positions, offsets, parts
                        )
                    )
                if wants_transcript:
                    result = await _transcribe_occurrence(
                        occurrence, parts, transcriber, local_dir
                    )
                    if result is not None:
                        extracted.transcripts[occurrence.id] = result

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
    transcriber: Transcriber | None,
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
                fs, channel, group, need_mosaic, need_transcript, transcriber, semaphore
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
