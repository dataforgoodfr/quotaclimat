"""The detection moves to the child of a known ad (tools/ad_period.py) the broadcasts past its period, and creates
the child with the fingerprints of the ad (s01_detection/e06_export_classification.py)."""

from datetime import datetime, timedelta

import pytest
from sqlalchemy import select, update
from sqlalchemy.orm import Session

from postgres.database_connection import connect_to_db
from postgres.schemas.advertising.models import (
    Ad,
    Ad_Merge,
    Ad_Occurrence,
    AdvertisingBase,
)
from quotaclimat.data_ingestion.advertising.s01_detection.e06_export_classification import (
    database_storage_save,
)
from quotaclimat.data_ingestion.advertising.s01_detection.tools.common_objects import (
    Fragment,
)
from quotaclimat.data_ingestion.advertising.tools.ad_period import (
    AD_PERIOD,
    child_ad_id,
    child_of,
)
from quotaclimat.data_ingestion.advertising.tools.ad_split import (
    is_split_ad,
    prediction_restarted_with,
)

T0 = datetime(2026, 4, 6, 20, 0, 0)
CHUNKS = [{"hash": "h", "fingerprints": [{"duration_sec": 10.0}]}]


@pytest.fixture
def engine():
    engine = connect_to_db(use_custom_json_serializer=True)
    AdvertisingBase.metadata.drop_all(engine)
    AdvertisingBase.metadata.create_all(engine, checkfirst=True)
    yield engine
    engine.dispose()


def add_ad(engine, ad_id, merged=False):
    with Session(engine) as session:
        session.add(
            Ad(
                id=ad_id,
                first_detection_date=T0,
                duration_sec=10.0,
                chunks=CHUNKS,
                fragment_type="AD",
                prediction_status="validated",
            )
        )
        if merged:
            session.flush()
            session.add(
                Ad_Merge(
                    merged_ad_id=ad_id,
                    source_ad_ids=["source"],
                    method="test",
                    status="active",
                )
            )
        session.commit()


def known(ad_id, when: datetime, channel="tf1") -> Fragment:
    start = when.timestamp()
    return Fragment(
        start_sec=start,
        end_sec=start + 10.0,
        channel=channel,
        classification="already_known_ad",
        group_id=ad_id,
        chunks=[],
    )


def occurrences(engine):
    with Session(engine) as session:
        return {
            (o.ad_id, o.occurrence_date)
            for o in session.scalars(select(Ad_Occurrence)).all()
        }


def test_broadcast_in_the_period_stays_on_the_ad(engine):
    add_ad(engine, "ad")
    in_period = T0 + AD_PERIOD - timedelta(minutes=1)
    database_storage_save([known("ad", in_period)], "h")
    assert occurrences(engine) == {("ad", in_period)}
    with Session(engine) as session:
        assert session.get(Ad, child_ad_id("ad")) is None
        assert session.get(Ad, "ad").chunks == CHUNKS


def test_broadcast_past_the_period_goes_to_the_child(engine):
    add_ad(engine, "ad")
    in_period = T0 + timedelta(days=30)
    past = T0 + AD_PERIOD + timedelta(days=3)
    later = past + timedelta(hours=5)
    database_storage_save(
        [known("ad", in_period), known("ad", later, "france2"), known("ad", past)], "h"
    )
    child = child_ad_id("ad")
    assert occurrences(engine) == {
        ("ad", in_period),
        (child, past),
        (child, later),
    }
    with Session(engine) as session:
        ad = session.get(Ad, "ad")
        assert ad.chunks == [] and child_of(ad) == child
        created = session.get(Ad, child)
        assert created.first_detection_date == past
        assert created.chunks == CHUNKS
        assert created.prediction_status is None
        assert created.prediction[0]["split_from"] == "ad"

    # the next week, the child is the ad matched: its broadcasts stay on it
    next_week = past + timedelta(days=7)
    database_storage_save([known(child, next_week)], "h")
    assert (child, next_week) in occurrences(engine)
    with Session(engine) as session:
        assert session.get(Ad, child_ad_id(child)) is None


def test_merged_ad_is_not_split(engine):
    add_ad(engine, "merged", merged=True)
    past = T0 + AD_PERIOD + timedelta(days=3)
    database_storage_save([known("merged", past)], "h")
    assert occurrences(engine) == {("merged", past)}
    with Session(engine) as session:
        assert session.get(Ad, "merged").chunks == CHUNKS


def test_classification_keeps_the_link_to_the_child(engine):
    """An ad gets its child before its classification: the classification (e1_classify_ad, through
    prediction_restarted_with) starts the prediction over but keeps the ad_period entries, otherwise the ad
    would come back in the detection."""
    add_ad(engine, "ad")
    with Session(engine) as session:
        ad = session.get(Ad, "ad")
        ad.prediction_status = None
        ad.prediction = [{"stage": "ad_type", "raw_response": {"old": True}}]
        session.commit()
    database_storage_save([known("ad", T0 + AD_PERIOD + timedelta(days=3))], "h")

    child = child_ad_id("ad")
    entry = {"stage": "ad_type", "run_id": "r", "raw_response": {"sector_code": "food"}}
    with engine.begin() as conn:
        for ad_id in ("ad", child):
            conn.execute(
                update(Ad)
                .where(Ad.id == ad_id)
                .values(prediction=prediction_restarted_with(entry))
            )
        # a prediction that is not a list is replaced
        conn.execute(
            update(Ad).where(Ad.id == child).values(prediction={"legacy": True})
        )
        conn.execute(
            update(Ad)
            .where(Ad.id == child)
            .values(prediction=prediction_restarted_with(entry))
        )
    with Session(engine) as session:
        ad = session.get(Ad, "ad")
        assert [e["stage"] for e in ad.prediction] == ["ad_period", "ad_type"]
        assert child_of(ad) == child and ad.prediction[1] == entry
        assert session.get(Ad, child).prediction == [entry]
        assert set(session.scalars(select(Ad.id).where(is_split_ad())).all()) == {"ad"}
