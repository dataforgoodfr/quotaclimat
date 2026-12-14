"""New ads made by a split (s04_consolidation/e03_split_ad_occs_by_transcript): the video of a new ad cut from one
of its own broadcasts, its fingerprints computed from this video, the new ad written, and the old ad taken out of
the detection. Also used by s04_consolidation/e04_split_by_period (copy_occurrence_screenshots).

The video of a new ad is cut from the first of its candidate broadcasts whose archives are in the mediatree
bucket, like the exportation does (s02_exportation), and its fingerprints are computed from this video at once,
with the margin it was cut with: the video and the fingerprints of the new ad come from the same broadcast.
"""

import asyncio
import hashlib
import logging
import os
import shutil
import tempfile
from dataclasses import dataclass
from datetime import datetime
from types import SimpleNamespace
from typing import Protocol

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import Session

from postgres.schemas.advertising.models import Ad, Ad_Screenshot
from quotaclimat.data_ingestion.advertising.s02_exportation.ad_bucket import (
    ad_media_s3_key,
)
from quotaclimat.data_ingestion.advertising.s02_exportation.run import (
    MARGIN_ON_MEDIA_EXPORT,
    _ad_export_window,
    _export_ad,
    media_export_info,
)
from quotaclimat.data_ingestion.advertising.s04_consolidation.e02_manual_corrections.video import (
    _has_archives,
)
from quotaclimat.data_ingestion.advertising.s05_enrichment.e02_screenshots.run import (
    ScreenshotResult,
)
from quotaclimat.data_ingestion.advertising.tools.ad_split import SPLIT_STAGE
from quotaclimat.data_ingestion.advertising.tools.mediatree.bucket_mediatree import (
    cleanup_day_media_parts,
    download_media_parts,
    get_s3_filesystem,
    required_part_starts,
)

logger = logging.getLogger(__name__)

LOCAL_CACHE_DIR = "./.cache/split_ads_export"


class Broadcast(Protocol):
    id: str
    channel_name: str
    occurrence_date: datetime  # naive UTC


def new_ad_id(old_ad_id: str, key: str) -> str:
    """Stable id of a new ad: a new run on the same ad gives the same ids."""
    return hashlib.sha256(f"{SPLIT_STAGE}|{old_ad_id}|{key}".encode()).hexdigest()[:32]


@dataclass
class Export:
    """Video and fingerprints of a new ad."""

    occurrence: Broadcast  # broadcast the video was cut from
    media_export: dict | None = None
    chunks: list[dict] | None = None
    screenshot: ScreenshotResult | None = None
    nb_fingerprints: int = 0


def compute_chunks(audio_path: str, duration_sec: float) -> list[dict]:
    """Fingerprints of the exported audio, with the margin it was cut with (not the one of the history of the
    exports, that recompute_saved_chunks reads from the detection date)."""
    from quotaclimat.data_ingestion.advertising.s01_detection.processor import (
        chunk_creator,
    )
    from quotaclimat.data_ingestion.advertising.tools.fingerprints import fingerprinter

    fingerprints = chunk_creator.run_on_audio_file(
        audio_file_path=audio_path,
        offset=MARGIN_ON_MEDIA_EXPORT.total_seconds(),
        duration=duration_sec,
    )
    return [Ad.generate_chunk_dict(fingerprinter.params_hash(), fingerprints)]


async def _export(
    fs,
    ad_id: str,
    candidates: list[Broadcast],
    duration_sec: float,
    dry_run: bool,
) -> Export | None:
    ad = SimpleNamespace(id=ad_id, duration_sec=duration_sec)
    available: dict = {}
    for occurrence in candidates:
        window = _ad_export_window(ad, occurrence)
        if not await _has_archives(fs, occurrence, window, available):
            continue
        if dry_run:
            return Export(occurrence)
        os.makedirs(LOCAL_CACHE_DIR, exist_ok=True)
        local_dir = tempfile.mkdtemp(dir=LOCAL_CACHE_DIR, prefix=f"{ad_id}_")
        try:
            parts = await download_media_parts(
                fs,
                occurrence.channel_name,
                required_part_starts([window]),
                local_dir,
                disable_progress=True,
            )
            sizes: dict = {}
            screenshot = await _export_ad(
                ad, occurrence, *window, parts, local_dir, fs, sizes
            )
            audio_path = os.path.join(local_dir, f"{ad_id}_fingerprint.mp3")
            await fs._get_file(ad_media_s3_key(ad_id, "mp3"), audio_path)
            chunks = await asyncio.to_thread(compute_chunks, audio_path, duration_sec)
            return Export(
                occurrence,
                media_export=media_export_info(
                    sizes.get("mp4"),
                    MARGIN_ON_MEDIA_EXPORT.total_seconds(),
                    method="mediatree_cut",
                ),
                chunks=chunks,
                screenshot=screenshot,
                nb_fingerprints=sum(len(c["fingerprints"]) for c in chunks),
            )
        except Exception:
            logger.exception(
                f"Export of the new ad {ad_id} from the occurrence {occurrence.id} failed, "
                "next candidate"
            )
        finally:
            cleanup_day_media_parts(local_dir)
            shutil.rmtree(local_dir, ignore_errors=True)
    return None


def export_new_ad(
    ad_id: str, candidates: list[Broadcast], duration_sec: float, dry_run: bool
) -> Export | None:
    """Cut the video of the new ad from the first candidate whose archives are in the bucket, upload it (and its
    mosaic) like the exportation does, and compute its fingerprints. None when no candidate can be cut. In dry run,
    only finds the candidate."""

    async def run() -> Export | None:
        # its own event loop (asyncio.run): a new filesystem, a cached one keeps the S3 session of a closed loop
        fs = get_s3_filesystem(asynchronous=True, skip_instance_cache=True)
        session = await fs.set_session()
        try:
            return await _export(fs, ad_id, candidates, duration_sec, dry_run)
        finally:
            await session.close()

    return asyncio.run(run())


def copy_occurrence_screenshots(
    session: Session, ad_id: str, moved: dict[str, str]
) -> None:
    """The mosaic of a moved occurrence also describes its new occurrence: same broadcast."""
    rows = session.scalars(
        select(Ad_Screenshot).where(
            Ad_Screenshot.target_type == "occurrence",
            Ad_Screenshot.target_id.in_(list(moved)),
            Ad_Screenshot.status == "done",
        )
    ).all()
    values = [
        {
            "target_type": "occurrence",
            "target_id": moved[row.target_id],
            "ad_id": ad_id,
            "status": row.status,
            "source": row.source,
            "image_url": row.image_url,
            "frame_offsets_sec": row.frame_offsets_sec,
            "nb_frames": row.nb_frames,
            "details": {**(row.details or {}), "copied_from_occurrence": row.target_id},
        }
        for row in rows
    ]
    if values:
        session.execute(insert(Ad_Screenshot).values(values).on_conflict_do_nothing())


def take_out_of_detection(old_ad: Ad, entry: dict) -> None:
    """The old ad keeps its occurrences and classification, but its fingerprints are removed: the detection no
    longer matches broadcasts to it (tools/ad_split.py). They are saved in its split entry, to undo it by hand.
    `entry` must name the new ads (new_ad_ids): it is what marks the ad as split."""
    assert entry.get("new_ad_ids"), "a split entry names its new ads"
    chunks_before_split = old_ad.chunks or []
    old_ad.chunks = []
    old_ad.prediction = [
        *(old_ad.prediction or []),
        {"stage": SPLIT_STAGE, **entry, "chunks_before_split": chunks_before_split},
    ]
