"""The detection no longer matches the fingerprints of a soft deleted ad (merged by hand into another),
nor of an ad not detected for more than KNOWN_AD_MAX_AGE. A broadcast matching several ads goes to
the most similar one."""

import asyncio
from datetime import datetime, timedelta

import pytest
from sqlalchemy.orm import Session

from postgres.database_connection import connect_to_db
from postgres.schemas.advertising.models import Ad, Ad_Occurrence, AdvertisingBase
from quotaclimat.data_ingestion.advertising.s01_detection.e03_already_identified_advertising import (
    KNOWN_AD_MAX_AGE,
    run_chunk_identification,
)
from quotaclimat.data_ingestion.advertising.s01_detection.tools.common_objects import (
    Chunk,
)
from quotaclimat.data_ingestion.advertising.tools.fingerprint_tools.fingerprint import (
    Fingerprint,
)

T0 = datetime(2026, 4, 13, 20, 0, 0)
HASH = "current-hash"
FINGERPRINT = Fingerprint(
    duration_sec=10.0, energy_mean=1.0, spectral_centroid=1.0, zcr_mean=1.0
)


class EverythingMatches:
    """Comparison of fingerprints replaced: every fingerprint of the database matches the chunk."""

    def build_similarity_index(self, fingerprints):
        return self

    def get_similar_indices(self, fingerprint):
        return [0]

    def matching_score(self, a, b):
        return 1.0


class ScoredByAd:
    """Comparison of fingerprints replaced: chunk i of an ad (spectral_centroid = i) matches the
    local chunk i with the score written in its energy_mean."""

    def __init__(self, local_count):
        self.local_count = local_count

    def build_similarity_index(self, fingerprints):
        return self

    def get_similar_indices(self, fingerprint):
        return list(range(self.local_count))

    def matching_score(self, local, db):
        if local.spectral_centroid != db.spectral_centroid:
            return None
        return db.energy_mean


@pytest.fixture
def engine():
    engine = connect_to_db(use_custom_json_serializer=True)
    AdvertisingBase.metadata.drop_all(engine)
    AdvertisingBase.metadata.create_all(engine, checkfirst=True)
    yield engine
    engine.dispose()


def add_ad(engine, ad_id, deleted=False, first_detection_date=T0, occurrences=()):
    with Session(engine) as session:
        session.add(
            Ad(
                id=ad_id,
                first_detection_date=first_detection_date,
                duration_sec=10.0,
                chunks=[{"hash": HASH, "fingerprints": [FINGERPRINT.to_dict()]}],
                fragment_type="AD",
                deleted_at=T0 if deleted else None,
                replaced_by_ad_id="live" if deleted else None,
            )
        )
        session.flush()
        for i, (occurrence_date, occurrence_deleted) in enumerate(occurrences):
            session.add(
                Ad_Occurrence(
                    id=f"{ad_id}-{i}",
                    ad_id=ad_id,
                    occurrence_date=occurrence_date,
                    channel_name="france2",
                    deleted_at=occurrence_date if occurrence_deleted else None,
                )
            )
        session.commit()


def identify(num_workers=1):
    chunk = Chunk(start_sec=0.0, end_sec=10.0, channel="tf1", fingerprint=FINGERPRINT)
    return asyncio.run(
        run_chunk_identification(
            [chunk],
            HASH,
            EverythingMatches(),
            reference_date=T0,
            num_workers=num_workers,
        )
    )


def test_deleted_ad_is_not_matched(engine):
    add_ad(engine, "deleted", deleted=True)
    known, unknown = identify()
    assert known == [] and len(unknown) == 1

    add_ad(engine, "live")
    known, unknown = identify()
    assert [f.group_id for f in known] == ["live"] and unknown == []


def test_ad_not_detected_recently_is_not_matched(engine):
    old = T0 - KNOWN_AD_MAX_AGE - timedelta(days=1)
    recent = T0 - KNOWN_AD_MAX_AGE + timedelta(days=1)
    add_ad(engine, "never_seen_again", first_detection_date=old)
    add_ad(
        engine,
        "only_junk_recently",
        first_detection_date=old,
        occurrences=[(recent, True)],
    )
    known, unknown = identify()
    assert known == [] and len(unknown) == 1

    # A recent occurrence on any channel keeps an old ad searched
    add_ad(
        engine,
        "seen_recently",
        first_detection_date=old,
        occurrences=[(old, False), (recent, False)],
    )
    known, unknown = identify()
    assert [f.group_id for f in known] == ["seen_recently"] and unknown == []


def test_ad_first_detected_recently_is_matched(engine):
    add_ad(engine, "new", first_detection_date=T0 - timedelta(days=1))
    known, _ = identify()
    assert [f.group_id for f in known] == ["new"]


def test_comparison_in_worker_processes(engine):
    add_ad(engine, "deleted", deleted=True)
    add_ad(engine, "live")
    known, unknown = identify(num_workers=2)
    assert [f.group_id for f in known] == ["live"] and unknown == []


def add_scored_ad(engine, ad_id, scores, duration_sec=None, fragment_type="AD"):
    """An ad whose chunk i matches the local chunk i with scores[i] (None: no match)."""
    fingerprints = [
        Fingerprint(
            duration_sec=5.0,
            energy_mean=score if score is not None else -1.0,
            spectral_centroid=float(i if score is not None else -1),
            zcr_mean=1.0,
        ).to_dict()
        for i, score in enumerate(scores)
    ]
    with Session(engine) as session:
        session.add(
            Ad(
                id=ad_id,
                first_detection_date=T0,
                duration_sec=duration_sec or 5.0 * len(scores),
                chunks=[{"hash": HASH, "fingerprints": fingerprints}],
                fragment_type=fragment_type,
            )
        )
        session.commit()


def identify_two_chunks():
    chunks = [
        Chunk(
            start_sec=5.0 * i,
            end_sec=5.0 * (i + 1),
            channel="tf1",
            fingerprint=Fingerprint(
                duration_sec=5.0,
                energy_mean=1.0,
                spectral_centroid=float(i),
                zcr_mean=1.0,
            ),
        )
        for i in range(2)
    ]
    return asyncio.run(
        run_chunk_identification(chunks, HASH, ScoredByAd(2), reference_date=T0)
    )


def test_broadcast_matching_two_ads_goes_to_the_most_similar(engine):
    # Two spots of an advertiser sharing their music: both match the whole broadcast. The
    # less similar one is tried first (longer), the most similar one wins.
    add_scored_ad(engine, "less_similar", [0.6, 0.7], duration_sec=10.5)
    add_scored_ad(engine, "more_similar", [0.9, 0.8], duration_sec=10.0)
    known, unknown = identify_two_chunks()
    assert [f.group_id for f in known] == ["more_similar"] and unknown == []
    assert (known[0].start_sec, known[0].end_sec) == (0.0, 10.0)
    assert len(known[0].chunks) == 2


def test_ad_matching_only_part_of_the_broadcast_is_not_chosen(engine):
    add_scored_ad(engine, "whole", [0.6, 0.6])
    add_scored_ad(engine, "first_chunk_only", [0.9, None])
    known, unknown = identify_two_chunks()
    assert [f.group_id for f in known] == ["whole"] and unknown == []


def test_ad_covering_more_of_the_broadcast_wins_over_a_more_similar_one(engine):
    # The shorter version of a spot is the beginning of the longer one broadcast: the longer
    # version explains the whole broadcast, the shorter one would leave a chunk unknown
    add_scored_ad(engine, "short_version", [0.9])
    add_scored_ad(engine, "long_version", [0.6, 0.6])
    known, unknown = identify_two_chunks()
    assert [f.group_id for f in known] == ["long_version"] and unknown == []


def test_ad_wins_over_more_similar_other_content(engine):
    add_scored_ad(engine, "jingle", [0.9, 0.9], fragment_type="jingle")
    add_scored_ad(engine, "ad", [0.6, 0.6])
    known, unknown = identify_two_chunks()
    assert [f.group_id for f in known] == ["ad"] and unknown == []
