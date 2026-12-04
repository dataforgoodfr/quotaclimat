"""Split of the ads by period (tools/ad_period.py, s04_consolidation/e04_split_by_period): chain of an ad and of its
children, run on a PostgreSQL database, the ad left out of the detection and of the fingerprint recomputation."""

from datetime import datetime, timedelta

import pytest
from sqlalchemy import select
from sqlalchemy.orm import Session

from postgres.database_connection import connect_to_db
from postgres.schemas.advertising.models import (
    Ad,
    Ad_Merge,
    Ad_Occurrence,
    Ad_Screenshot,
    AdvertisingBase,
)
from quotaclimat.data_ingestion.advertising.s04_consolidation.e04_split_by_period.run import (
    Config,
    run,
)
from quotaclimat.data_ingestion.advertising.tools.ad_period import (
    AD_PERIOD,
    chain_segments,
    child_ad_id,
    child_of,
)
from quotaclimat.data_ingestion.advertising.tools.ad_split import is_split_ad

T0 = datetime(2026, 4, 6, 20, 0, 0)
CHUNKS = [{"hash": "h", "fingerprints": [{"duration_sec": 10.0}]}]


def day(n: int, hour: int = 0) -> datetime:
    return T0 + timedelta(days=n, hours=hour)


def test_chain_segments():
    dates = [day(0), day(10), day(60), day(61), day(80), day(121), day(122), day(200)]
    # the child starts at day 61 (first past the period of the ad), its child at day 122 (61 + 61)
    assert chain_segments(T0, dates) == [0, 0, 0, 1, 1, 1, 2, 3]
    assert chain_segments(T0, []) == []
    assert chain_segments(T0, [day(1)]) == [0]
    # from day 75 on: day 70 stays on the ad although past its period, the child starts at day 80
    since = [day(0), day(70), day(80), day(100), day(150)]
    assert chain_segments(T0, since, since=day(75)) == [0, 0, 1, 1, 2]


@pytest.fixture
def engine():
    engine = connect_to_db(use_custom_json_serializer=True)
    AdvertisingBase.metadata.drop_all(engine)
    AdvertisingBase.metadata.create_all(engine, checkfirst=True)
    yield engine
    engine.dispose()


def add_ad(session, ad_id, days, prediction=None, merged=False):
    session.add(
        Ad(
            id=ad_id,
            first_detection_date=T0,
            duration_sec=20.0,
            chunks=CHUNKS,
            fragment_type="AD",
            prediction=prediction,
            prediction_status="validated",
            predicted_brand="Nivea",
        )
    )
    session.flush()
    for i, n in enumerate(days):
        session.add(
            Ad_Occurrence(
                id=f"{ad_id}-{i}",
                ad_id=ad_id,
                occurrence_date=day(n, hour=i % 3),
                channel_name="tf1" if i % 2 else "france2",
            )
        )
    if merged:
        session.add(
            Ad_Merge(
                merged_ad_id=ad_id,
                source_ad_ids=["source"],
                method="test",
                status="active",
            )
        )
    session.commit()


def live(session, ad_id):
    return session.scalars(
        select(Ad_Occurrence)
        .where(Ad_Occurrence.ad_id == ad_id, Ad_Occurrence.deleted_at.is_(None))
        .order_by(Ad_Occurrence.occurrence_date)
    ).all()


def test_dry_run_writes_nothing(engine):
    with Session(engine) as session:
        add_ad(session, "ad", [0, 10, 70, 80, 140])
    totals = run(Config(apply=False))
    assert (totals.ads, totals.children, totals.occurrences_moved) == (1, 2, 3)
    with Session(engine) as session:
        assert len(live(session, "ad")) == 5
        assert session.get(Ad, child_ad_id("ad")) is None
        assert session.get(Ad, "ad").chunks == CHUNKS


def test_split_in_a_chain(engine):
    with Session(engine) as session:
        add_ad(session, "ad", [0, 10, 70, 80, 140])
        session.add(
            Ad_Screenshot(
                target_type="occurrence",
                target_id="ad-2",
                ad_id="ad",
                status="done",
                source="test",
                image_url="https://example.org/ad-2.jpg",
            )
        )
        session.commit()

    totals = run(Config(apply=True))
    assert (totals.ads, totals.children, totals.occurrences_moved) == (1, 2, 3)

    child = child_ad_id("ad")
    grandchild = child_ad_id(child)
    with Session(engine) as session:
        ad = session.get(Ad, "ad")
        # the ad keeps its classification and its first two months, it leaves the detection
        assert [o.occurrence_date.date() for o in live(session, "ad")] == [
            day(0).date(),
            day(10).date(),
        ]
        assert ad.chunks == [] and child_of(ad) == child
        assert ad.predicted_brand == "Nivea"

        first = session.get(Ad, child)
        assert first.first_detection_date == day(70, hour=2)
        assert first.prediction_status is None and first.media_export is None
        assert first.fragment_type == "advertising"
        assert first.prediction[0]["split_from"] == "ad"
        assert first.chunks == [] and child_of(first) == grandchild
        assert len(live(session, child)) == 2

        last = session.get(Ad, grandchild)
        # day 140 is past the period of the child (day 70 + 61)
        assert last.first_detection_date == day(140, hour=1)
        assert last.chunks == CHUNKS and child_of(last) is None
        assert len(live(session, grandchild)) == 1

        # the moved occurrences are soft deleted, their mosaic copied
        assert session.get(Ad_Occurrence, "ad-2").deleted_at is not None
        copied = session.scalars(
            select(Ad_Screenshot).where(Ad_Screenshot.ad_id == child)
        ).all()
        assert len(copied) == 1

        # out of the detection and of the fingerprint recomputation, but not the last ad of the chain
        split = set(session.scalars(select(Ad.id).where(is_split_ad())).all())
        assert split == {"ad", child}

    # nothing left to do
    totals = run(Config(apply=True))
    assert totals.ads == 0


def test_left_out_ads(engine):
    with Session(engine) as session:
        add_ad(session, "recent", [0, 10, 50])
        add_ad(session, "merged", [0, 70], merged=True)
        add_ad(
            session,
            "mixed",
            [0, 70],
            prediction=[{"stage": "split_mixed_ad", "new_ad_ids": ["x"]}],
        )
        add_ad(session, "other", [0, 70])
    totals = run(Config(apply=True, ad_ids=["recent", "merged", "mixed"]))
    assert totals.ads == 0
    assert dict(totals.skipped) == {"split_mixed_ad": {"mixed"}}
    with Session(engine) as session:
        assert len(live(session, "merged")) == 2
        assert len(live(session, "mixed")) == 2
        assert len(live(session, "other")) == 2

    # the window on the first detection
    assert run(Config(apply=True, start=T0 + AD_PERIOD)).ads == 0
    assert run(Config(apply=True, start=T0)).ads == 1


def test_occurrence_start(engine):
    """OCCURRENCE_START: the occurrences before it stay on the ad, the first child starts at the first occurrence
    past the period of the ad from that date on (an ad of January gets a child starting in April)."""
    with Session(engine) as session:
        add_ad(session, "ad", [0, 70, 80, 100, 150])
        # its occurrence past its period is before OCCURRENCE_START: left as it is
        add_ad(session, "old", [0, 70])
    totals = run(Config(apply=True, occurrence_start=day(75)))
    assert (totals.ads, totals.children, totals.occurrences_moved) == (1, 2, 3)

    child = child_ad_id("ad")
    with Session(engine) as session:
        assert [o.occurrence_date for o in live(session, "ad")] == [
            day(0),
            day(70, hour=1),
        ]
        assert session.get(Ad, child).first_detection_date == day(80, hour=2)
        assert len(live(session, child)) == 2
        assert len(live(session, child_ad_id(child))) == 1
        assert len(live(session, "old")) == 2
        assert session.get(Ad, "old").chunks == CHUNKS

    assert run(Config(apply=True, occurrence_start=day(75))).ads == 0
