"""Ads to check, their periods and their representatives (database reads only)."""

from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from sqlalchemy import BigInteger, and_, cast, exists, func, or_, select
from sqlalchemy.orm import Session

from postgres.schemas.advertising.models import (
    Ad,
    Ad_Merge,
    Ad_Occurrence,
    Ad_Screenshot,
)
from quotaclimat.data_ingestion.advertising.s04_consolidation.e03_split_mixed_ads.similarity import (
    nb_representatives,
    order_candidates,
)
from quotaclimat.data_ingestion.advertising.tools.ad_merge import MERGE_STATUS_ACTIVE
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
    # empty: every ad with at least min_periods periods in the window
    ad_ids: list[str] = field(default_factory=list)
    min_periods: int = 2
    max_ads: int | None = None


@dataclass
class Candidate:
    ad_id: str
    duration_sec: float
    nb_occurrences: int
    nb_periods: int

    @property
    def impact_sec(self) -> float:
        """Broadcast time of the ad in the window."""
        return self.duration_sec * self.nb_occurrences


@dataclass
class Occurrence:
    id: str
    ad_id: str
    occurrence_date: datetime  # UTC, naive (as in the database)
    channel_name: str
    duration_sec: float  # of the ad, read by the screenshots functions

    @property
    def period(self) -> tuple[str, str]:
        return period_of(self.channel_name, self.occurrence_date)


def period_of(channel: str, occurrence_date: datetime) -> tuple[str, str]:
    """(channel, Monday of the week of the broadcast, Paris time)."""
    day = occurrence_date.replace(tzinfo=UTC).astimezone(PARIS).date()
    return channel, (day - timedelta(days=day.weekday())).isoformat()


def _live_in_window(window: Window):
    start, end = window.utc_bounds()
    conditions = [Ad_Occurrence.deleted_at.is_(None)]
    if start is not None:
        conditions.append(Ad_Occurrence.occurrence_date >= start)
    if end is not None:
        conditions.append(Ad_Occurrence.occurrence_date < end)
    return and_(*conditions)


def excluded_ad():
    """SQL condition: an ad this job leaves alone. Soft deleted, without media, merged ad (its occurrences come from
    the merge, s04_consolidation/README.md, splitting it would break the merge). Or already split by this job: it
    keeps the occurrences that were not moved, a new split would make duplicates of the new ads. The sources of an
    active merge are left out too, by candidates_query (active_merge_sources)."""
    return or_(
        Ad.deleted_at.is_not(None),
        is_split_ad(),
        Ad.fragment_type == "no_data",
        exists(select(1).where(Ad_Merge.merged_ad_id == Ad.id)),
    )


def active_merge_sources():
    """The sources of the active merges, listed once: an anti join on them. Searching each ad in the arrays
    (`ad.id = ANY(source_ad_ids)`) read the whole ad_merge table for each ad, for hours on the ads of a year."""
    unnested = (
        select(func.unnest(Ad_Merge.source_ad_ids).label("ad_id"))
        .where(Ad_Merge.status == MERGE_STATUS_ACTIVE)
        .subquery()
    )
    return (
        select(unnested.c.ad_id)
        .where(unnested.c.ad_id.is_not(None))
        .distinct()
        .cte("active_merge_sources")
        .prefix_with("MATERIALIZED")
    )


def candidates_query(selection: Selection):
    """Ads with at least min_periods periods (channel x week) in the window, the most broadcast first (duration
    x occurrences of the window). The occurrences are counted per ad first, the exclusions are checked only on
    the ads with enough periods."""
    week = func.date_trunc(
        "week",
        func.timezone(
            "Europe/Paris", func.timezone("UTC", Ad_Occurrence.occurrence_date)
        ),
    )
    periods = select(
        Ad_Occurrence.ad_id,
        Ad_Occurrence.channel_name,
        week.label("week"),
        func.count().label("nb_occurrences"),
    ).where(_live_in_window(selection.window))
    if selection.ad_ids:
        periods = periods.where(Ad_Occurrence.ad_id.in_(selection.ad_ids))
    periods = periods.group_by(
        Ad_Occurrence.ad_id, Ad_Occurrence.channel_name, week
    ).subquery()
    per_ad = (
        select(
            periods.c.ad_id,
            cast(func.sum(periods.c.nb_occurrences), BigInteger).label(
                "nb_occurrences"
            ),
            func.count().label("nb_periods"),
        )
        .group_by(periods.c.ad_id)
        .having(func.count() >= selection.min_periods)
        .cte("per_ad")
        .prefix_with("MATERIALIZED")
    )
    sources = active_merge_sources()
    query = (
        select(Ad.id, Ad.duration_sec, per_ad.c.nb_occurrences, per_ad.c.nb_periods)
        .join(per_ad, per_ad.c.ad_id == Ad.id)
        .outerjoin(sources, sources.c.ad_id == Ad.id)
        .where(~excluded_ad(), sources.c.ad_id.is_(None))
        .order_by(
            (Ad.duration_sec * per_ad.c.nb_occurrences).desc(),
            per_ad.c.nb_occurrences.desc(),
            Ad.id,
        )
    )
    if selection.max_ads:
        query = query.limit(selection.max_ads)
    return query


def candidates(session: Session, selection: Selection) -> list[Candidate]:
    return [
        Candidate(*row) for row in session.execute(candidates_query(selection)).all()
    ]


def occurrences_of(session: Session, ad: Ad, window: Window) -> list[Occurrence]:
    """Live occurrences of the ad in the window, by date."""
    rows = session.execute(
        select(
            Ad_Occurrence.id, Ad_Occurrence.occurrence_date, Ad_Occurrence.channel_name
        )
        .where(Ad_Occurrence.ad_id == ad.id, _live_in_window(window))
        .order_by(Ad_Occurrence.occurrence_date, Ad_Occurrence.id)
    ).all()
    return [
        Occurrence(id, ad.id, date, channel, ad.duration_sec)
        for id, date, channel in rows
    ]


def nb_live_occurrences(session: Session, ad_id: str) -> int:
    return session.scalar(
        select(func.count())
        .select_from(Ad_Occurrence)
        .where(Ad_Occurrence.ad_id == ad_id, Ad_Occurrence.deleted_at.is_(None))
    )


def screenshots_of(
    session: Session, target_type: str, target_ids: list[str]
) -> dict[str, Ad_Screenshot]:
    if not target_ids:
        return {}
    rows = session.scalars(
        select(Ad_Screenshot).where(
            Ad_Screenshot.target_type == target_type,
            Ad_Screenshot.target_id.in_(target_ids),
        )
    ).all()
    return {row.target_id: row for row in rows}


def by_period(occurrences: list[Occurrence]) -> dict[tuple[str, str], list[Occurrence]]:
    periods = defaultdict(list)
    for occurrence in occurrences:
        periods[occurrence.period].append(occurrence)
    return dict(sorted(periods.items()))


def candidates_by_period(
    periods: dict[tuple[str, str], list[Occurrence]],
    has_mosaic: set[str],
    share: float,
    maximum: int,
) -> dict[tuple[str, str], tuple[int, list[Occurrence]]]:
    """For each period: (number of representatives wanted, candidates in the order they are taken)."""
    result = {}
    for period, occurrences in periods.items():
        count = nb_representatives(len(occurrences), share, maximum)
        result[period] = (count, order_candidates(occurrences, has_mosaic, count))
    return result
