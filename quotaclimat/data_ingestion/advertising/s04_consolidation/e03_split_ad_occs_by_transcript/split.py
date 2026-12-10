"""Split of an ad whose broadcasts say several spots (melangee) or another spot than its video
(video_incoherente), from the groups of the analysis (similarity.py).

- melangee: the group of the ad's video stays on the ad, with its classification; every other confirmed group goes
  to a new ad. When the video matches no group (or its text is unusable), every confirmed group goes to a new ad:
  the classification, made from the video, may describe none of them.
- video_incoherente: the one confirmed group goes to a new ad, the classification of the ad describing its video.

A group takes its broadcasts (in_group) and the broadcasts without text of the periods where it is the clear
majority (periode_majoritaire). The other broadcasts stay on the ad: isolated, period shared or not verified, and
out of the window. Nothing is deleted.

A new ad gets a video cut from the most recent broadcast of its group whose archives are in the mediatree bucket,
its fingerprints computed from this video, and no classification (s03_classification picks it up). Once at least
one new ad is created, the old ad is taken out of the detection (its fingerprints removed, tools/ad_split.py), even
when it keeps a group: the detection matched other spots to them. A new broadcast of the kept spot then becomes a
new ad of the detection.
"""

import logging
from dataclasses import dataclass, field
from datetime import UTC, datetime

from sqlalchemy import select
from sqlalchemy.orm import Session

from postgres.schemas.advertising.models import Ad, Ad_Occurrence
from quotaclimat.data_ingestion.advertising.s04_consolidation.e02_manual_corrections.corrections import (
    NEW_AD_FRAGMENT_TYPE,
    move_occurrences,
)
from quotaclimat.data_ingestion.advertising.s04_consolidation.e03_split_ad_occs_by_transcript import (
    similarity as S,
)
from quotaclimat.data_ingestion.advertising.s04_consolidation.e03_split_ad_occs_by_transcript.selection import (
    Broadcast,
)
from quotaclimat.data_ingestion.advertising.tools.ad_split import SPLIT_STAGE
from quotaclimat.data_ingestion.advertising.tools.ad_split_export import (
    Export,
    copy_occurrence_screenshots,
    new_ad_id,
    take_out_of_detection,
)

logger = logging.getLogger(__name__)

TO_SPLIT = (S.MIXED, S.VIDEO_MISMATCH)
METHOD = "transcription"

# Why a broadcast of the window stays on the ad
KEPT_GROUP = "groupe_garde"  # the group of the ad's video
LEFT_ISOLATED = "isolee"
LEFT_SHARED = "periode_partagee"
LEFT_UNVERIFIED = "non_verifiee"
LEFT_NO_VIDEO = "video_non_exportee"  # its new ad could not get a video
_LEFT_BY_STATUS = {
    S.ISOLATED: LEFT_ISOLATED,
    S.PERIOD_SHARED: LEFT_SHARED,
    S.UNVERIFIED: LEFT_UNVERIFIED,
}


@dataclass
class NewAd:
    old_ad_id: str
    group: str  # label of the group in the analysis
    occurrences: list[Broadcast]
    # in the order they are tried to cut the video: the broadcasts of the group with a text, most recent first
    video_candidates: list[Broadcast]
    # first words of the group, to check the report
    representative: str = ""

    @property
    def key(self) -> str:
        """Stable within the ad: the first broadcast of the group with a text."""
        first = min(self.video_candidates, key=lambda b: (b.occurrence_date, b.id))
        return f"{METHOD}:{first.id}"

    @property
    def id(self) -> str:
        return new_ad_id(self.old_ad_id, self.key)


@dataclass
class Plan:
    old_ad_id: str
    decision: str
    kept_group: str | None
    new_ads: list[NewAd]
    # broadcast id -> why it stays on the ad
    left: dict[str, str] = field(default_factory=dict)


def build_plan(
    ad_id: str, broadcasts: list[Broadcast], analysis: S.AdAnalysis
) -> Plan | None:
    """Plan of the split of the ad, None when its decision is not one to split."""
    if analysis.decision not in TO_SPLIT:
        return None
    kept = analysis.video_group if analysis.decision == S.MIXED else None
    members: dict[str, list[Broadcast]] = {}
    with_text: dict[str, list[Broadcast]] = {}
    left: dict[str, str] = {}
    confirmed = {g.label: g for g in analysis.confirmed_groups}
    for broadcast, result in zip(broadcasts, analysis.occurrences):
        if result.group in confirmed and result.status in (
            S.IN_GROUP,
            S.PERIOD_MAJORITY,
        ):
            if result.group == kept:
                left[broadcast.id] = KEPT_GROUP
                continue
            members.setdefault(result.group, []).append(broadcast)
            if result.status == S.IN_GROUP:
                with_text.setdefault(result.group, []).append(broadcast)
        else:
            left[broadcast.id] = _LEFT_BY_STATUS.get(result.status, LEFT_UNVERIFIED)
    new_ads = [
        NewAd(
            old_ad_id=ad_id,
            group=label,
            occurrences=members[label],
            video_candidates=sorted(
                with_text[label],
                key=lambda b: (b.occurrence_date, b.id),
                reverse=True,
            ),
            representative=confirmed[label].representative,
        )
        for label in confirmed
        if label != kept and with_text.get(label)
    ]
    return Plan(ad_id, analysis.decision, kept, new_ads, left)


@dataclass
class Applied:
    # new ad id -> {old occurrence id: new occurrence id}
    moved: dict[str, dict[str, str]] = field(default_factory=dict)
    left: dict[str, str] = field(default_factory=dict)
    error: str | None = None


def apply_plan(
    session: Session, plan: Plan, exports: dict[str, Export | None], run_id: str
) -> Applied:
    """Create the new ads whose video was exported, move their broadcasts to them and, when at least one was
    created, take the old ad out of the detection. The old ad keeps its classification and the broadcasts that were
    not moved. The caller commits."""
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
                            "method": METHOD,
                            "split_from": plan.old_ad_id,
                            "group": new_ad.group,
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
        take_out_of_detection(
            old_ad,
            {
                "method": METHOD,
                "decision": plan.decision,
                "kept_group": plan.kept_group,
                "new_ad_ids": list(applied.moved),
                "nb_occurrences_moved": sum(len(m) for m in applied.moved.values()),
                "nb_occurrences_left": len(applied.left),
                "run_id": run_id,
                "at": now.isoformat(),
            },
        )
    session.flush()
    return applied
