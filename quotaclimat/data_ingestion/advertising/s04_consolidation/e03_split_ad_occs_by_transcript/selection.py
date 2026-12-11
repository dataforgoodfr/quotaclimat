"""Ads to check and their broadcasts with their transcript (database reads only)."""

from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from sqlalchemy import BigInteger, and_, cast, exists, func, or_, select
from sqlalchemy.orm import Session

from postgres.schemas.advertising.models import (Ad, Ad_Merge, Ad_Occurrence,
                                                 Occurrence_Transcript)
from quotaclimat.data_ingestion.advertising.s04_consolidation.e03_split_ad_occs_by_transcript.transcripts import \
    duration_ms_of_ad
from quotaclimat.data_ingestion.advertising.tools.ad_merge import \
    active_merge_sources
from quotaclimat.data_ingestion.advertising.tools.ad_split import is_split_ad

PARIS = ZoneInfo("Europe/Paris")
UTC = ZoneInfo("UTC")


@dataclass
class Window:
    """Broadcasts taken into account (Paris time, end excluded)."""

    start: datetime | None = None
    end: datetime | None = None

    def utc_bounds(self) -> tuple[datetime | None, datetime | None]:
        def to_utc(d):
            return (
                None
                if d is None
                else d.replace(tzinfo=PARIS).astimezone(UTC).replace(tzinfo=None)
            )

        return to_utc(self.start), to_utc(self.end)


@dataclass
class Selection:
    window: Window = field(default_factory=Window)
    # empty: every ad with at least min_occurrences broadcasts in the window
    ad_ids: list[str] = field(default_factory=list)
    min_occurrences: int = 3
    max_ads: int | None = None
    # 0 or None: no minimum
    min_duration_sec: float | None = None


@dataclass
class Candidate:
    ad_id: str
    duration_sec: float
    nb_occurrences: int

    @property
    def impact_sec(self) -> float:
        """Broadcast time of the ad in the window."""
        return self.duration_sec * self.nb_occurrences


@dataclass
class AdInfo:
    id: str
    duration_sec: float
    transcript: str | None
    fragment_type: str | None
    predicted_brand: str | None
    predicted_sector: str | None
    prediction_status: str | None


@dataclass
class Broadcast:
    id: str
    channel_name: str
    occurrence_date: datetime  # naive UTC
    transcript: str | None
    # occurrence_transcript.status, None when not extracted
    status: str | None

    @property
    def period(self) -> tuple[str, str]:
        return period_of(self.channel_name, self.occurrence_date)


def period_of(channel: str, occurrence_date: datetime) -> tuple[str, str]:
    """(channel, Monday of the week of the broadcast, Paris time)."""
    day = occurrence_date.replace(tzinfo=UTC).astimezone(PARIS).date()
    return channel, (day - timedelta(days=day.weekday())).isoformat()


def live_in_window(window: Window):
    start, end = window.utc_bounds()
    conditions = [Ad_Occurrence.deleted_at.is_(None)]
    if start is not None:
        conditions.append(Ad_Occurrence.occurrence_date >= start)
    if end is not None:
        conditions.append(Ad_Occurrence.occurrence_date < end)
    return and_(*conditions)


def excluded_ad():
    """SQL condition: an ad this job leaves alone. Soft deleted, without media, merged ad (its occurrences come from
    the merge: splitting it would break the merge, s04_consolidation/README.md), or whose fingerprints were handed
    over to other ads (split, or past its period: tools/ad_split.py). The sources of an active merge are left out
    too, by candidates_query (active_merge_sources)."""
    return or_(
        Ad.deleted_at.is_not(None),
        is_split_ad(),
        Ad.fragment_type == "no_data",
        exists(select(1).where(Ad_Merge.merged_ad_id == Ad.id)),
    )


def candidates_query(selection: Selection):
    """Ads with at least min_occurrences broadcasts in the window, the most broadcast first (duration x
    broadcasts of the window). The broadcasts are counted per ad first, the exclusions checked on these ads only."""
    per_ad = select(Ad_Occurrence.ad_id, func.count().label("nb_occurrences")).where(
        live_in_window(selection.window)
    )
    if selection.ad_ids:
        per_ad = per_ad.where(Ad_Occurrence.ad_id.in_(selection.ad_ids))
    per_ad = (
        per_ad.group_by(Ad_Occurrence.ad_id)
        .having(func.count() >= selection.min_occurrences)
        .cte("per_ad")
        .prefix_with("MATERIALIZED")
    )
    sources = active_merge_sources()
    query = (
        select(Ad.id, Ad.duration_sec, cast(per_ad.c.nb_occurrences, BigInteger))
        .join(per_ad, per_ad.c.ad_id == Ad.id)
        .outerjoin(sources, sources.c.ad_id == Ad.id)
        .where(~excluded_ad(), sources.c.ad_id.is_(None))
        .order_by(
            (Ad.duration_sec * per_ad.c.nb_occurrences).desc(),
            per_ad.c.nb_occurrences.desc(),
            Ad.id,
        )
    )
    if selection.min_duration_sec:
        query = query.where(Ad.duration_sec >= selection.min_duration_sec)
    if selection.max_ads:
        query = query.limit(selection.max_ads)
    return query


def candidates(session: Session, selection: Selection) -> list[Candidate]:
    return [
        Candidate(*row) for row in session.execute(candidates_query(selection)).all()
    ]


def ads_info(session: Session, ad_ids: list[str]) -> dict[str, AdInfo]:
    rows = session.execute(
        select(
            Ad.id,
            Ad.duration_sec,
            Ad.transcript,
            Ad.fragment_type,
            Ad.predicted_brand,
            Ad.predicted_sector,
            Ad.prediction_status,
        ).where(Ad.id.in_(ad_ids))
    ).all()
    return {row[0]: AdInfo(*row) for row in rows}


def broadcasts_of(
    session: Session, ad_ids: list[str], window: Window
) -> dict[str, list[Broadcast]]:
    """Live broadcasts of the ads in the window, by date, with their transcript (None when not extracted)."""
    duration_ms = duration_ms_of_ad()
    rows = session.execute(
        select(
            Ad_Occurrence.ad_id,
            Ad_Occurrence.id,
            Ad_Occurrence.channel_name,
            Ad_Occurrence.occurrence_date,
            Occurrence_Transcript.transcript,
            Occurrence_Transcript.status,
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
        .where(Ad_Occurrence.ad_id.in_(ad_ids), live_in_window(window))
        .order_by(Ad_Occurrence.ad_id, Ad_Occurrence.occurrence_date, Ad_Occurrence.id)
    ).all()
    result: dict[str, list[Broadcast]] = defaultdict(list)
    for ad_id, *rest in rows:
        result[ad_id].append(Broadcast(*rest))
    return result
