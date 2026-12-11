"""Period of an ad: its occurrences more than AD_PERIOD after its first detection go to a new ad, its child.

A long campaign gathers different spots (versions, other ads matched by mistake) under one ad, classified once.
Past its period, an ad hands its fingerprints over to a child ad, created without video nor classification:
the exportation (s02_exportation) cuts its video from its most recent occurrence and the classification
(s03_classification) classifies it as any new ad. The child is an ad like the others: once its own period is
over, it has a child in turn. An ad and its children form a chain; only its last ad has the fingerprints
(`chunks`), so the detection matches only it.

- The detection (s01_detection/e06_export_classification.py) moves to the child of the matched ad the
  occurrences broadcast after its period (route_to_children).
- s04_consolidation/e04_split_by_period does the same for the occurrences already in the database.

Merged ads (advertising.ad_merge, whatever the status) are left out: their fingerprints are rebuilt from those
of their source ads (s02_exportation/recompute_saved_chunks.py, concatenate_merges).

The ad that had a child has a prediction entry {"stage": "ad_period", "child_ad_id": ...} and empty chunks: it is
out of the detection and of the fingerprint recomputation (tools/ad_split.is_split_ad). The child has an entry
{"stage": "ad_period", "split_from": <parent id>}.
"""

import hashlib
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta

from sqlalchemy import select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import Session

from postgres.schemas.advertising.models import Ad, Ad_Merge, Ad_Occurrence
from quotaclimat.data_ingestion.advertising.tools.ad_merge import merged_occurrence_id
from quotaclimat.data_ingestion.advertising.tools.ad_split import (
    CHILD_KEY,
    PERIOD_STAGE,
)

AD_PERIOD = timedelta(days=61)  # about 2 months
# fragment_type of a child, before its classification (like a new ad of the detection)
CHILD_FRAGMENT_TYPE = "advertising"
BULK_PAGE_SIZE = 1000


def _utcnow() -> datetime:
    return datetime.now(UTC).replace(tzinfo=None)


def child_ad_id(parent_id: str) -> str:
    """Id of the child of an ad: an ad has at most one child, the detection and the job give the same id."""
    return hashlib.sha256(f"{PERIOD_STAGE}|{parent_id}".encode()).hexdigest()[:32]


def is_past_period(first_detection_date: datetime, occurrence_date: datetime) -> bool:
    return occurrence_date >= first_detection_date + AD_PERIOD


def chain_segments(
    first_detection_date: datetime,
    occurrence_dates: Sequence[datetime],
    since: datetime | None = None,
) -> list[int]:
    """Position in the chain (0: the ad itself, 1: its child, 2: the child of its child...) of each occurrence,
    in the order of occurrence_dates (sorted). A child starts at its first occurrence past the period of the
    previous ad of the chain. The occurrences before `since` stay on the ad (0), even past its period: an ad
    first detected in January has its first child at its first occurrence from `since` on."""
    segments = []
    segment, start = 0, first_detection_date
    for occurrence_date in occurrence_dates:
        if since is None or occurrence_date >= since:
            while is_past_period(start, occurrence_date):
                segment += 1
                start = occurrence_date
        segments.append(segment)
    return segments


def child_ad_values(
    parent_id: str,
    first_detection_date: datetime,
    duration_sec: float,
    chunks: list,
    parent_fragment_type: str | None,
    origin: str,
    now: datetime,
) -> dict:
    """Row of a new child: the fingerprints of its parent, no video, no classification."""
    return {
        "id": child_ad_id(parent_id),
        "first_detection_date": first_detection_date,
        "duration_sec": duration_sec,
        "chunks": chunks,
        "fragment_type": (
            "jingle" if parent_fragment_type == "jingle" else CHILD_FRAGMENT_TYPE
        ),
        "prediction": [
            {
                "stage": PERIOD_STAGE,
                "split_from": parent_id,
                "origin": origin,
                "at": now.isoformat(),
            }
        ],
    }


def hand_over_to_child(ad: Ad, child_id: str, origin: str, now: datetime) -> None:
    """The ad leaves the detection: its fingerprints are now its child's."""
    ad.chunks = []
    ad.prediction = [
        *(ad.prediction or []),
        {
            "stage": PERIOD_STAGE,
            CHILD_KEY: child_id,
            "origin": origin,
            "at": now.isoformat(),
        },
    ]


def child_of(ad: Ad) -> str | None:
    """Id of the child of the ad, from its prediction entry."""
    for entry in ad.prediction or []:
        if (
            isinstance(entry, dict)
            and entry.get("stage") == PERIOD_STAGE
            and entry.get(CHILD_KEY)
        ):
            return entry[CHILD_KEY]
    return None


def merged_ad_ids(session: Session, ad_ids: Sequence[str]) -> set[str]:
    """The ads of ad_ids built by a merge (whatever its status): not split by period."""
    if not ad_ids:
        return set()
    return set(
        session.scalars(
            select(Ad_Merge.merged_ad_id).where(Ad_Merge.merged_ad_id.in_(list(ad_ids)))
        ).all()
    )


def move_occurrences(
    session: Session, moves: Sequence[tuple[Ad_Occurrence, str]], now: datetime
) -> dict[str, str]:
    """Move each occurrence to its ad: replaced by an occurrence of the ad (id of the detection formula), the
    former one soft deleted. In pages, for the hundreds of thousands of occurrences of the first run.
    Returns {former occurrence id: new id}."""
    new_ids = {}
    rows = []
    for occurrence, ad_id in moves:
        new_id = merged_occurrence_id(
            ad_id, occurrence.occurrence_date, occurrence.channel_name
        )
        new_ids[occurrence.id] = new_id
        rows.append(
            {
                "id": new_id,
                "occurrence_date": occurrence.occurrence_date,
                "channel_name": occurrence.channel_name,
                "ad_id": ad_id,
            }
        )
    for i in range(0, len(rows), BULK_PAGE_SIZE):
        stmt = insert(Ad_Occurrence).values(rows[i : i + BULK_PAGE_SIZE])
        session.execute(
            stmt.on_conflict_do_update(
                index_elements=[Ad_Occurrence.id], set_={"deleted_at": None}
            )
        )
    former = list(new_ids)
    for i in range(0, len(former), BULK_PAGE_SIZE):
        session.execute(
            update(Ad_Occurrence)
            .where(Ad_Occurrence.id.in_(former[i : i + BULK_PAGE_SIZE]))
            .values(deleted_at=now)
            .execution_options(synchronize_session=False)
        )
    session.flush()
    return new_ids


def prepare_children(
    session: Session,
    occurrence_dates_by_ad: dict[str, list[datetime]],
    origin: str,
) -> dict[str, tuple[datetime, str]]:
    """For the detection: the matched ads that have occurrences past their period get a child (created if
    missing, with their fingerprints) and leave the detection. Returns {ad id: (end of its period, child id)}:
    the occurrences of the ad from the end of its period on go to the child. The caller commits."""
    ads = session.scalars(
        select(Ad).where(Ad.id.in_(list(occurrence_dates_by_ad)))
    ).all()
    merged = merged_ad_ids(session, [ad.id for ad in ads])
    now = _utcnow()
    routes = {}
    for ad in ads:
        if ad.id in merged:
            continue
        past = [
            d
            for d in occurrence_dates_by_ad[ad.id]
            if is_past_period(ad.first_detection_date, d)
        ]
        if not past:
            continue
        child_id = child_ad_id(ad.id)
        child = session.get(Ad, child_id)
        if child is None:
            # do nothing on conflict: the detections of other channels run at the same time
            session.execute(
                insert(Ad)
                .values(
                    child_ad_values(
                        ad.id,
                        min(past),
                        ad.duration_sec,
                        ad.chunks or [],
                        ad.fragment_type,
                        origin,
                        now,
                    )
                )
                .on_conflict_do_nothing(index_elements=[Ad.id])
            )
        elif child.deleted_at is not None:
            # merged by hand into another ad: the occurrences stay on the ad, as before the period rule
            continue
        else:
            child.first_detection_date = min(child.first_detection_date, min(past))
            if not child.chunks and ad.chunks:
                child.chunks = ad.chunks
        if child_of(ad) is None:
            hand_over_to_child(ad, child_id, origin, now)
        else:
            ad.chunks = []
        routes[ad.id] = (ad.first_detection_date + AD_PERIOD, child_id)
    session.flush()
    return routes
