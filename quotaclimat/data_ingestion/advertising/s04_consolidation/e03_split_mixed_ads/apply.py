"""Split of a mixed ad: its occurrences go to new ads (one per group of periods), each with a video cut from one
of its own broadcasts and the fingerprints of this video, and no classification. The period is the unit: an
occurrence goes where its period goes, no occurrence is checked on its own.

The video of a new ad is cut from a representative of its group (verified by its mosaic),
the most recent one whose archives are in the mediatree bucket, before the other occurrences of the group. Its
fingerprints are computed from this video at once, with the margin it was cut with: the video and the
fingerprints of the new ad come from the same broadcast. The old ad is kept, with its classification and the
occurrences that were not moved (periods without majority or not verified, out of the window, new ad without
video), but without its fingerprints (tools/ad_split.py): the detection no longer matches broadcasts to it, so the
audio of one spot and the video of another one no longer live in the same ad. This job no longer selects it.
"""

import asyncio
import hashlib
import logging
import os
import shutil
import tempfile
from dataclasses import dataclass, field
from datetime import UTC, datetime
from types import SimpleNamespace

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import Session

from postgres.schemas.advertising.models import Ad, Ad_Occurrence, Ad_Screenshot
from quotaclimat.data_ingestion.advertising.s02_exportation.ad_bucket import (
    ad_media_s3_key,
)
from quotaclimat.data_ingestion.advertising.s02_exportation.run import (
    MARGIN_ON_MEDIA_EXPORT,
    _ad_export_window,
    _export_ad,
    media_export_info,
)
from quotaclimat.data_ingestion.advertising.s04_consolidation.e02_manual_corrections.corrections import (
    NEW_AD_FRAGMENT_TYPE,
    move_occurrences,
)
from quotaclimat.data_ingestion.advertising.s04_consolidation.e02_manual_corrections.video import (
    _has_archives,
)
from quotaclimat.data_ingestion.advertising.s04_consolidation.e03_split_mixed_ads.selection import (
    Occurrence,
)
from quotaclimat.data_ingestion.advertising.s04_consolidation.e03_split_mixed_ads.similarity import (
    PERIOD_GROUP,
    PERIOD_ISOLATED,
    PERIOD_SPLIT,
    AdDecision,
    Representative,
)
from quotaclimat.data_ingestion.advertising.s05_enrichment.e02_screenshots.run import (
    ScreenshotResult,
)
from quotaclimat.data_ingestion.advertising.tools.ad_split import SPLIT_STAGE
from quotaclimat.data_ingestion.advertising.tools.mediatree.bucket_mediatree import (
    cleanup_day_media_parts,
    download_media_parts,
    required_part_starts,
)

logger = logging.getLogger(__name__)

LOCAL_CACHE_DIR = "./.cache/split_mixed_ads_export"

KIND_GROUP = "groupe"

# Why an occurrence of the window stays on the old ad, which is kept with its classification.
LEFT_UNVERIFIED = "periode_non_verifiee"
LEFT_SPLIT = "periode_partagee"
LEFT_TOO_SMALL = "dechet_probable"
# a period whose representatives are only in unconfirmed groups, with at least MIN_GROUP_OCCURRENCES occurrences
LEFT_ISOLATED = "periode_isolee"
# a dechet_probable occurrence once the split is applied: soft deleted, it leaves the analyses
TRASHED = "dechet_supprime"
LEFT_NO_VIDEO = "video_non_exportee"


def new_ad_id(old_ad_id: str, key: str) -> str:
    """Stable id of a new ad: a new run on the same ad gives the same ids."""
    return hashlib.sha256(f"{SPLIT_STAGE}|{old_ad_id}|{key}".encode()).hexdigest()[:32]


@dataclass
class NewAd:
    key: str  # "groupe:<occurrence id of the first representative of the group>"
    kind: str
    occurrences: list[Occurrence]
    # in the order they are tried to cut the video
    video_candidates: list[Occurrence]
    old_ad_id: str
    group: int | None = None

    @property
    def id(self) -> str:
        return new_ad_id(self.old_ad_id, self.key)


@dataclass
class Plan:
    old_ad_id: str
    new_ads: list[NewAd]
    # occurrence id -> reason, the occurrences of the window that stay on the old ad
    left: dict[str, str] = field(default_factory=dict)


def _most_recent_first(occurrences: list[Occurrence]) -> list[Occurrence]:
    return sorted(occurrences, key=lambda o: (o.occurrence_date, o.id), reverse=True)


def build_plan(
    old_ad_id: str,
    periods: dict[tuple[str, str], list[Occurrence]],
    decision: AdDecision,
    representatives: list[Representative],
    min_group_occurrences: int = 2,
) -> Plan:
    """Where each occurrence of the window goes: the occurrences of the periods of a group to the new ad of this
    group. Stay on the old ad: the occurrences of the periods without majority or without usable representative,
    and the ones of a group of fewer than `min_group_occurrences` occurrences (a broadcast alone in its period
    showing another spot: most often not an ad, a channel ident or a programme matched by the fingerprints). The
    periods whose representatives are only in unconfirmed groups stay too, or are such probable junk when they
    have fewer than `min_group_occurrences` occurrences."""
    by_id = {o.id: o for occurrences in periods.values() for o in occurrences}
    group_occurrences: dict[int, list[Occurrence]] = {}
    left = {}
    for period, occurrences in periods.items():
        period_decision = decision.periods[period]
        if period_decision.kind == PERIOD_GROUP:
            group_occurrences.setdefault(period_decision.group, []).extend(occurrences)
        elif period_decision.kind == PERIOD_SPLIT:
            left.update({o.id: LEFT_SPLIT for o in occurrences})
        elif period_decision.kind == PERIOD_ISOLATED:
            reason = (
                LEFT_TOO_SMALL
                if len(occurrences) < min_group_occurrences
                else LEFT_ISOLATED
            )
            left.update({o.id: reason for o in occurrences})
        else:
            left.update({o.id: LEFT_UNVERIFIED for o in occurrences})

    new_ads = []
    for group, occurrences in sorted(group_occurrences.items()):
        if len(occurrences) < min_group_occurrences:
            left.update({o.id: LEFT_TOO_SMALL for o in occurrences})
            continue
        members = [by_id[r.occurrence_id] for r in representatives if r.group == group]
        member_ids = {o.id for o in members}
        new_ads.append(
            NewAd(
                key=f"{KIND_GROUP}:{decision.groups[group][0].occurrence_id}",
                kind=KIND_GROUP,
                occurrences=occurrences,
                video_candidates=_most_recent_first(members)
                + _most_recent_first(
                    [o for o in occurrences if o.id not in member_ids]
                ),
                old_ad_id=old_ad_id,
                group=group,
            )
        )
    return Plan(old_ad_id, new_ads, left)


@dataclass
class Export:
    """Video and fingerprints of a new ad."""

    occurrence: Occurrence  # broadcast the video was cut from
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


async def export_new_ad(
    fs, new_ad: NewAd, duration_sec: float, dry_run: bool
) -> Export | None:
    """Cut the video of the new ad from the first candidate whose archives are in the bucket, upload it (and its
    mosaic) like the exportation does, and compute its fingerprints. None when no candidate can be cut. In dry run,
    only finds the candidate."""
    ad = SimpleNamespace(id=new_ad.id, duration_sec=duration_sec)
    available: dict = {}
    for occurrence in new_ad.video_candidates:
        window = _ad_export_window(ad, occurrence)
        if not await _has_archives(fs, occurrence, window, available):
            continue
        if dry_run:
            return Export(occurrence)
        os.makedirs(LOCAL_CACHE_DIR, exist_ok=True)
        local_dir = tempfile.mkdtemp(dir=LOCAL_CACHE_DIR, prefix=f"{new_ad.id}_")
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
            audio_path = os.path.join(local_dir, f"{new_ad.id}_fingerprint.mp3")
            await fs._get_file(ad_media_s3_key(new_ad.id, "mp3"), audio_path)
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
                f"Export of the new ad {new_ad.id} from the occurrence {occurrence.id} failed, "
                "next candidate"
            )
        finally:
            cleanup_day_media_parts(local_dir)
            shutil.rmtree(local_dir, ignore_errors=True)
    return None


@dataclass
class Applied:
    # new ad id -> {old occurrence id: new occurrence id}
    moved: dict[str, dict[str, str]] = field(default_factory=dict)
    left: dict[str, str] = field(default_factory=dict)
    trashed: list[str] = field(default_factory=list)
    error: str | None = None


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


def apply_plan(
    session: Session, plan: Plan, exports: dict[str, Export | None], run_id: str
) -> Applied:
    """Create the new ads whose video was exported, move their occurrences to them and soft delete the occurrences
    of a group too small to be a spot (dechet_probable). The old ad is kept, with its classification and the
    occurrences that were not moved, its fingerprints moved to its split entry. The caller commits."""
    applied = Applied(left=dict(plan.left))
    old_ad = session.get(Ad, plan.old_ad_id)
    if old_ad is None or old_ad.deleted_at is not None:
        applied.error = "pub inconnue ou déjà supprimée"
        return applied
    live = {
        o.id: o
        for o in session.scalars(
            select(Ad_Occurrence).where(
                Ad_Occurrence.ad_id == plan.old_ad_id,
                Ad_Occurrence.deleted_at.is_(None),
            )
        ).all()
    }
    now = datetime.now(UTC).replace(tzinfo=None)
    for new_ad in plan.new_ads:
        export = exports.get(new_ad.id)
        occurrences = [live[o.id] for o in new_ad.occurrences if o.id in live]
        if export is None or export.chunks is None:
            applied.left.update({o.id: LEFT_NO_VIDEO for o in occurrences})
            continue
        if not occurrences:
            continue
        if session.get(Ad, new_ad.id) is None:
            session.add(
                Ad(
                    id=new_ad.id,
                    first_detection_date=min(o.occurrence_date for o in occurrences),
                    duration_sec=old_ad.duration_sec,
                    chunks=export.chunks,
                    fragment_type=NEW_AD_FRAGMENT_TYPE,
                    media_export=export.media_export,
                    prediction=[
                        {
                            "stage": SPLIT_STAGE,
                            "split_from": plan.old_ad_id,
                            "kind": new_ad.kind,
                            "video_from_occurrence": export.occurrence.id,
                            "run_id": run_id,
                            "at": now.isoformat(),
                        }
                    ],
                )
            )
            session.flush()
        moved = move_occurrences(session, new_ad.id, occurrences)
        copy_occurrence_screenshots(session, new_ad.id, moved)
        applied.moved[new_ad.id] = moved

    if applied.moved:
        # only once the split is applied: a run with no video exported changes nothing, the next one retries
        for occurrence_id, reason in plan.left.items():
            occurrence = live.get(occurrence_id)
            if reason == LEFT_TOO_SMALL and occurrence is not None:
                occurrence.deleted_at = now
                applied.left[occurrence_id] = TRASHED
                applied.trashed.append(occurrence_id)
        new_ids = list(applied.moved)
        chunks_before_split = old_ad.chunks or []
        old_ad.chunks = []
        old_ad.prediction = [
            *(old_ad.prediction or []),
            {
                "stage": SPLIT_STAGE,
                "new_ad_ids": new_ids,
                "nb_occurrences_moved": sum(len(m) for m in applied.moved.values()),
                "nb_occurrences_left": len(applied.left) - len(applied.trashed),
                "nb_occurrences_trashed": len(applied.trashed),
                # out of the detection (tools/ad_split.py), kept to undo it by hand
                "chunks_before_split": chunks_before_split,
                "run_id": run_id,
                "at": now.isoformat(),
            },
        ]
    session.flush()
    return applied
