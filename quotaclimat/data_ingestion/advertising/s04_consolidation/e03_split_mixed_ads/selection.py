"""Ads to check, their periods and their representatives (database reads only)."""

from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from sqlalchemy import and_, cast, exists, func, literal_column, or_, select
from sqlalchemy.dialects.postgresql import JSONB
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

SPLIT_STAGE = "split_mixed_ad"
# the entry written on an ad split by this job (the new ads have a split_mixed_ad entry without new_ad_ids)
_ALREADY_SPLIT = f'$[*] ? (@.stage == "{SPLIT_STAGE}" && exists(@.new_ad_ids))'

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
    """SQL condition: an ad this job leaves alone. Soft deleted, without media, part of a merge of split
    pieces (merged ad, or source of an active merge): its occurrences come from the merge
    (s04_consolidation/README.md), splitting it would break the merge. Or already split by this job: it keeps
    the occurrences that were not moved, a new split would make duplicates of the new ads."""
    return or_(
        Ad.deleted_at.is_not(None),
        func.coalesce(
            func.jsonb_path_exists(cast(Ad.prediction, JSONB), _ALREADY_SPLIT), False
        ),
        Ad.fragment_type == "no_data",
        exists(select(1).where(Ad_Merge.merged_ad_id == Ad.id)),
        exists(
            select(1).where(
                Ad_Merge.status == MERGE_STATUS_ACTIVE,
                Ad_Merge.source_ad_ids.any(Ad.id),
            )
        ),
    )


def candidates_query(selection: Selection):
    """Ads with at least min_periods periods (channel x week) in the window, the most broadcast first (duration
    x occurrences of the window)."""
    week = func.date_trunc(
        "week",
        func.timezone(
            "Europe/Paris", func.timezone("UTC", Ad_Occurrence.occurrence_date)
        ),
    )
    nb_periods = func.count(
        func.distinct(func.concat(Ad_Occurrence.channel_name, "|", week))
    )
    nb_occurrences = func.count(Ad_Occurrence.id)
    query = (
        select(
            Ad.id,
            Ad.duration_sec,
            nb_occurrences.label("nb_occurrences"),
            nb_periods.label("nb_periods"),
        )
        .join(Ad_Occurrence, Ad_Occurrence.ad_id == Ad.id)
        .where(_live_in_window(selection.window), ~excluded_ad())
        .group_by(Ad.id, Ad.duration_sec)
        .having(nb_periods >= selection.min_periods)
        .order_by(
            (Ad.duration_sec * nb_occurrences).desc(),
            literal_column("nb_occurrences").desc(),
            Ad.id,
        )
    )
    if selection.ad_ids:
        query = query.where(Ad.id.in_(selection.ad_ids))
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
