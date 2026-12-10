"""Split of the ads by period: the occurrences of an ad more than AD_PERIOD (about 2 months) after its first detection
go to its child, a new ad without video nor classification (tools/ad_period.py). The detection does it for the new
broadcasts (s01_detection/e06_export_classification.py); this job does it for the occurrences already in the
database. A child that has occurrences past its own period has a child in turn (a chain).

For each ad not deleted nor merged, with live occurrences past its period (from OCCURRENCE_START on, when set):
1. its live occurrences, in date order, are cut in segments: the ad, its child, the child of its child...; the
   occurrences before OCCURRENCE_START stay on the ad, even past its period;
2. with SPLIT_APPLY=true, the children are created (fingerprints of the ad handed over to the last one), the
   occurrences moved (former ones soft deleted, mosaics copied). Committed every BATCH_SIZE ads.
Without SPLIT_APPLY, the job only counts. The children are then exported (s02_exportation), classified
(s03_classification) and get screenshots (s05_enrichment/e02_screenshots) as any new ad. See README.md.

Run: poetry run python -m quotaclimat.data_ingestion.advertising.s04_consolidation.e04_split_by_period.run
"""

import logging
import os
import time
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime

from sqlalchemy import exists, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import Session

from postgres.database_connection import get_db_session
from postgres.schemas.advertising.models import Ad, Ad_Merge, Ad_Occurrence
from quotaclimat.data_ingestion.advertising.tools.ad_period import (
    AD_PERIOD,
    _utcnow,
    chain_segments,
    child_ad_id,
    child_ad_values,
    child_of,
    hand_over_to_child,
    move_occurrences,
)
from quotaclimat.data_ingestion.advertising.tools.ad_split import SPLIT_STAGE
from quotaclimat.data_ingestion.advertising.tools.ad_split_export import (
    copy_occurrence_screenshots,
)
from quotaclimat.utils.logger import getLogger

logger = logging.getLogger(__name__)

ORIGIN = "split_by_period"


def _env_bool(name: str, default: bool) -> bool:
    value = os.environ.get(name)
    return default if not value else value.strip().lower() in ("1", "true", "yes")


def _env_int(name: str, default: int | None) -> int | None:
    value = os.environ.get(name)
    return int(value) if value else default


def _env_date(name: str) -> datetime | None:
    value = os.environ.get(name)
    return datetime.fromisoformat(value) if value else None


@dataclass
class Config:
    apply: bool = False
    # window on the first detection of the ads (UTC, end excluded)
    start: datetime | None = None
    end: datetime | None = None
    # the occurrences before it are never moved (UTC): the first child of an ad starts at its first occurrence
    # past its period from this date on, whatever its first detection
    occurrence_start: datetime | None = None
    ad_ids: list[str] = field(default_factory=list)
    max_ads: int | None = None  # 0 or unset: no limit
    batch_size: int = 200
    # a child whose first detection moves back can have occurrences past its own period: the job selects again
    max_passes: int = 3

    @classmethod
    def from_env(cls) -> "Config":
        return cls(
            apply=_env_bool("SPLIT_APPLY", False),
            start=_env_date("FIRST_DETECTION_START"),
            end=_env_date("FIRST_DETECTION_END"),
            occurrence_start=_env_date("OCCURRENCE_START"),
            ad_ids=[
                a.strip() for a in os.environ.get("AD_IDS", "").split(",") if a.strip()
            ],
            max_ads=_env_int("MAX_ADS", None) or None,
            batch_size=_env_int("BATCH_SIZE", 200),
            max_passes=_env_int("MAX_PASSES", 3),
        )


@dataclass
class Totals:
    ads: int = 0
    children: int = 0
    occurrences_moved: int = 0
    # reason -> ids of the ads left as they are (selected again by each pass)
    skipped: dict[str, set[str]] = field(default_factory=lambda: defaultdict(set))

    def log(self, prefix: str) -> None:
        skipped = {reason: len(ids) for reason, ids in self.skipped.items()}
        logger.info(
            f"{prefix}: {self.ads} ads split, {self.children} children, "
            f"{self.occurrences_moved} occurrences moved, ads skipped: {skipped}"
        )


def candidates_query(config: Config):
    """Ads not deleted nor merged with live occurrences past their period, by id. One join of the occurrences and
    the ads, read once per pass: a page of ads with a correlated EXISTS read the occurrences index from its start
    (30 s a page on the ads of 2026)."""
    merged = exists().where(Ad_Merge.merged_ad_id == Ad.id)
    query = (
        select(Ad.id)
        .join(Ad_Occurrence, Ad_Occurrence.ad_id == Ad.id)
        .where(
            Ad.deleted_at.is_(None),
            ~merged,
            Ad_Occurrence.deleted_at.is_(None),
            Ad_Occurrence.occurrence_date >= Ad.first_detection_date + AD_PERIOD,
        )
        .group_by(Ad.id)
    )
    if config.start:
        query = query.where(Ad.first_detection_date >= config.start)
    if config.end:
        query = query.where(Ad.first_detection_date < config.end)
    if config.occurrence_start:
        query = query.where(Ad_Occurrence.occurrence_date >= config.occurrence_start)
    if config.ad_ids:
        query = query.where(Ad.id.in_(config.ad_ids))
    query = query.order_by(Ad.id)
    if config.max_ads:
        query = query.limit(config.max_ads)
    return query


def _is_mixed_split(ad: Ad) -> bool:
    """Split as a mixed ad (e03_split_ad_occs_by_transcript): its fingerprints are on the ads of its groups, its
    leftovers stay."""
    return any(
        isinstance(e, dict) and e.get("stage") == SPLIT_STAGE and "new_ad_ids" in e
        for e in ad.prediction or []
    )


def split_ad(
    session: Session,
    ad: Ad,
    occurrences: list[Ad_Occurrence],
    apply: bool,
    occurrence_start: datetime | None = None,
) -> tuple[int, int] | str:
    """Split the live occurrences (in date order) of the ad in its chain, those before occurrence_start left on
    the ad. Returns (number of children, number of occurrences moved), or the reason why the ad is skipped. With
    apply, writes; the caller commits."""
    if _is_mixed_split(ad):
        return "split_mixed_ad"
    segments = chain_segments(
        ad.first_detection_date,
        [o.occurrence_date for o in occurrences],
        since=occurrence_start,
    )
    last = max(segments, default=0)
    if last == 0:
        return "no_occurrence_past_period"
    chain = [ad.id]
    for _ in range(last):
        chain.append(child_ad_id(chain[-1]))
    by_segment = defaultdict(list)
    for occurrence, segment in zip(occurrences, segments):
        by_segment[segment].append(occurrence)
    moved = sum(len(by_segment[s]) for s in range(1, last + 1))
    if not apply:
        return last, moved

    existing = {
        a.id: a for a in session.scalars(select(Ad).where(Ad.id.in_(chain[1:]))).all()
    }
    if any(a.deleted_at is not None for a in existing.values()):
        return "child_deleted"
    now = _utcnow()
    for segment in range(1, last + 1):
        child_id = chain[segment]
        first = by_segment[segment][0].occurrence_date
        if child_id in existing:
            child = existing[child_id]
            child.first_detection_date = min(child.first_detection_date, first)
        else:
            session.execute(
                insert(Ad)
                .values(
                    child_ad_values(
                        chain[segment - 1],
                        first,
                        ad.duration_sec,
                        [],
                        ad.fragment_type,
                        ORIGIN,
                        now,
                    )
                )
                .on_conflict_do_nothing(index_elements=[Ad.id])
            )
    session.flush()
    members = [ad] + [session.get(Ad, child_id) for child_id in chain[1:]]
    # the fingerprints go to the last ad of the chain, the only one the detection matches
    chunks = next((m.chunks for m in members if m.chunks), [])
    for member, next_id in zip(members[:-1], chain[1:]):
        if child_of(member) is None:
            hand_over_to_child(member, next_id, ORIGIN, now)
        else:
            member.chunks = []
    tail = members[-1]
    if child_of(tail) is None and not tail.chunks:
        tail.chunks = chunks

    for segment in range(1, last + 1):
        new_ids = move_occurrences(
            session, [(o, chain[segment]) for o in by_segment[segment]], now
        )
        copy_occurrence_screenshots(session, chain[segment], new_ids)
    session.flush()
    return last, moved


def run_pass(config: Config, totals: Totals, limit: int | None) -> int:
    """One selection of the candidates, split by batches of BATCH_SIZE ads. Returns the number of ads split."""
    with get_db_session() as session:
        candidates = session.scalars(candidates_query(config)).all()
    if limit is not None:
        candidates = candidates[:limit]
    logger.info(f"{len(candidates)} ads with occurrences past their period")
    split = 0
    for i in range(0, len(candidates), config.batch_size):
        ad_ids = candidates[i : i + config.batch_size]
        with get_db_session() as session:
            ads = {
                a.id: a for a in session.scalars(select(Ad).where(Ad.id.in_(ad_ids)))
            }
            occurrences = defaultdict(list)
            for occurrence in session.scalars(
                select(Ad_Occurrence)
                .where(
                    Ad_Occurrence.ad_id.in_(ad_ids),
                    Ad_Occurrence.deleted_at.is_(None),
                )
                .order_by(Ad_Occurrence.occurrence_date, Ad_Occurrence.id)
            ):
                occurrences[occurrence.ad_id].append(occurrence)
            for ad_id in ad_ids:
                result = split_ad(
                    session,
                    ads[ad_id],
                    occurrences[ad_id],
                    config.apply,
                    config.occurrence_start,
                )
                if isinstance(result, str):
                    totals.skipped[result].add(ad_id)
                    continue
                children, moved = result
                split += 1
                totals.ads += 1
                totals.children += children
                totals.occurrences_moved += moved
            if config.apply:
                session.commit()
            else:
                session.rollback()
        totals.log(
            f"Progress {min(i + config.batch_size, len(candidates))}/{len(candidates)}"
        )
    return split


def run(config: Config) -> Totals:
    logger.info(f"Split by period of {AD_PERIOD.days} days, config: {config}")
    started = time.monotonic()
    totals = Totals()
    for number in range(1, config.max_passes + 1):
        remaining = None if config.max_ads is None else config.max_ads - totals.ads
        if remaining is not None and remaining <= 0:
            break
        split = run_pass(config, totals, remaining)
        logger.info(f"Pass {number}: {split} ads split")
        # without SPLIT_APPLY nothing changed: a new pass would count the same ads
        if split == 0 or not config.apply:
            break
    totals.log(
        f"{'Done' if config.apply else 'Dry run (SPLIT_APPLY=false), nothing written'} "
        f"in {time.monotonic() - started:.0f}s"
    )
    return totals


if __name__ == "__main__":
    getLogger()
    run(Config.from_env())
