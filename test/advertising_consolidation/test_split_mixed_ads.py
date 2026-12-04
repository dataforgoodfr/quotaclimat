"""Split of the mixed ads (s04_consolidation/e03_split_mixed_ads): scores and decisions (pure), selection and
application on a PostgreSQL database, a whole run with the buckets replaced."""

import csv
import os
from datetime import datetime, timedelta

import numpy as np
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
from quotaclimat.data_ingestion.advertising.s04_consolidation.e03_split_mixed_ads import (
    apply as split_apply,
)
from quotaclimat.data_ingestion.advertising.s04_consolidation.e03_split_mixed_ads import (
    report as split_report,
)
from quotaclimat.data_ingestion.advertising.s04_consolidation.e03_split_mixed_ads import (
    run as split_run,
)
from quotaclimat.data_ingestion.advertising.s04_consolidation.e03_split_mixed_ads import (
    selection,
)
from quotaclimat.data_ingestion.advertising.s04_consolidation.e03_split_mixed_ads import (
    similarity as S,
)

T = S.Thresholds()
NB_FRAMES, COLUMNS, WIDTH, HEIGHT = 6, 3, 320, 180


# ---------- mosaics


def smooth_image(seed: int, width: int, height: int) -> np.ndarray:
    """A smooth grey picture (sum of a few waves), the same scene whatever its size."""
    rng = np.random.default_rng(seed)
    y, x = np.mgrid[0:height, 0:width]
    image = np.zeros((height, width))
    for _ in range(4):
        fx, fy, phase = rng.uniform(0.5, 3), rng.uniform(0.5, 3), rng.uniform(0, 6.3)
        image += np.sin(2 * np.pi * (fx * x / width + fy * y / height) + phase)
    return 60 + 140 * (image - image.min()) / (np.ptp(image) or 1)


def mosaic(seeds: list[int | None], pillarbox: int = 0) -> np.ndarray:
    """A mosaic of the screenshots layout, one scene per tile (None: black tile), with black bands of
    `pillarbox` pixels on each side of every scene (a channel showing the spot in a narrower frame)."""
    width, height = S.mosaic_size(NB_FRAMES, COLUMNS, WIDTH, HEIGHT)
    image = np.zeros((height, width))
    for i, seed in enumerate(seeds):
        if seed is None:
            continue
        row, column = divmod(i, COLUMNS)
        x = S.TILE_MARGIN + column * (WIDTH + S.TILE_PADDING)
        y = S.TILE_MARGIN + row * (HEIGHT + S.TILE_PADDING)
        image[y : y + HEIGHT, x + pillarbox : x + WIDTH - pillarbox] = smooth_image(
            seed, WIDTH - 2 * pillarbox, HEIGHT
        )
    return image.astype(np.uint8)


def features(seeds, pillarbox=0) -> S.Features:
    hashes = S.mosaic_hashes(
        mosaic(seeds, pillarbox), NB_FRAMES, COLUMNS, WIDTH, HEIGHT
    )
    return S.Features(hashes=hashes)


SPOT_A = [1, 2, 3, 4, 5, 6]
SPOT_B = [11, 12, 13, 14, 15, 16]
# a channel ident matched by the fingerprints, broadcast once
IDENT = [31, 32, 33, 34, 35, 36]


def test_mosaic_size_is_the_one_of_the_screenshots():
    assert S.mosaic_size(6, 3, 320, 180) == (976, 372)


def test_same_spot_with_black_bands_is_the_same_spot():
    comparison = S.compare(features(SPOT_A), features(SPOT_A, pillarbox=40), T)
    assert comparison.mosaic > 0.9
    assert comparison.same is True


def test_other_spot_is_another_spot():
    comparison = S.compare(features(SPOT_A), features(SPOT_B), T)
    assert comparison.mosaic < 0.7
    assert comparison.same is False


def test_versions_of_a_spot_need_four_other_shots_out_of_six():
    # Known limit, chosen to split less: the worst tile is left out and the mean of the others takes a different
    # tile as noise (one tile of the same spot often differs: motion, scene cut at the frame), so a version
    # changing up to three shots of six (the Lexus versions of the calibration) is the same spot for the mosaic.
    # Four shots make another spot.
    assert S.compare(features(SPOT_A), features([1, 2, 3, 99, 5, 6]), T).same is True
    assert S.compare(features(SPOT_A), features([1, 97, 3, 99, 5, 98]), T).same is True
    assert (
        S.compare(features(SPOT_A), features([96, 97, 3, 99, 5, 98]), T).same is False
    )
    # the former thresholds (all the tiles, 0.80): three shots make another spot
    strict = S.Thresholds(mosaic_same_min=0.80, drop_worst_tiles=0)
    assert (
        S.compare(features(SPOT_A), features([1, 97, 3, 99, 5, 98]), strict).same
        is False
    )


def test_the_worst_tile_is_left_out_while_enough_tiles_remain():
    a = [np.array([True] * 4), np.array([True] * 4), np.array([True] * 4)]
    b = [np.array([True] * 4), np.array([True] * 4), np.array([False] * 4)]
    # 3 common tiles, min_common_tiles=3: nothing is left out
    assert S.mosaic_similarity(a, b, 3, 1) == pytest.approx(2 / 3)
    assert S.mosaic_similarity(a + a[:1], b + b[:1], 3, 1) == pytest.approx(1.0)
    assert S.mosaic_similarity(a + a[:1], b + b[:1], 3, 0) == pytest.approx(3 / 4)


def test_average_linkage_keeps_a_large_group_together():
    # a member a bit further from the newcomer (one more different shot) does not keep it out of the group
    members = [rep("a0", P1, SPOT_A), rep("a1", P1, SPOT_A)]
    members.append(rep("a2", P1, [91, 2, 3, 4, 95, 94]))
    newcomer = rep("a3", P2, [1, 2, 93, 4, 5, 92])
    # under the threshold with a2 only
    assert S.compare(members[2].features, newcomer.features, T).same is False
    groups = S.cluster_representatives(members + [newcomer], T)
    assert len(groups) == 1
    complete = S.Thresholds(linkage="complete")
    assert len(S.cluster_representatives(members + [newcomer], complete)) == 2


def test_black_tiles_are_left_out():
    comparison = S.compare(features(SPOT_A), features([1, 2, 3, None, None, None]), T)
    assert comparison.mosaic == pytest.approx(1.0)
    assert comparison.same is True
    # fewer common tiles than min_common_tiles: unknown
    assert (
        S.compare(features(SPOT_A), features([1, 2, None, None, None, None]), T).same
        is None
    )
    assert not features([None] * 6).is_usable(T)


# ---------- representatives and decisions


def test_number_of_representatives():
    assert S.nb_representatives(1, 0.1, 5) == 1
    assert S.nb_representatives(10, 0.1, 5) == 1
    assert S.nb_representatives(11, 0.1, 5) == 2
    assert S.nb_representatives(46, 0.1, 5) == 5
    assert S.nb_representatives(1000, 0.1, 5) == 5


class Occ:
    def __init__(self, id):
        self.id = id

    def __repr__(self):
        return self.id


def test_candidates_with_a_mosaic_first_spread_over_the_period():
    occurrences = [Occ(f"o{i}") for i in range(10)]
    ordered = S.order_candidates(occurrences, {"o1", "o2", "o3", "o8"}, 3)
    assert [o.id for o in ordered[:3]] == ["o1", "o3", "o8"]
    assert {o.id for o in ordered} == {o.id for o in occurrences}
    ordered = S.order_candidates(occurrences, {"o5"}, 3)
    assert ordered[0].id == "o5" and len(ordered[:3]) == 3


def rep(occurrence_id, period, seeds):
    return S.Representative(occurrence_id, period, features(seeds))


P1, P2, P3, P4 = (
    ("tf1", "2026-09-07"),
    ("lci", "2026-09-07"),
    ("tf1", "2026-09-14"),
    ("m6", "2026-09-14"),
)


def test_period_majority_four_against_one_and_split_otherwise():
    representatives = [rep(f"a{i}", P1, SPOT_A) for i in range(4)] + [
        rep("b0", P1, SPOT_B)
    ]
    representatives += [rep("a5", P2, SPOT_A), rep("b1", P2, SPOT_B)]
    representatives += [rep(f"a{i}", P3, SPOT_A) for i in range(6, 9)] + [
        rep("b2", P3, SPOT_B)
    ]
    groups = S.cluster_representatives(representatives, T)
    assert len(groups) == 2
    decisions = S.decide_periods([P1, P2, P3, P4], representatives, T)
    assert (decisions[P1].kind, decisions[P1].group) == (S.PERIOD_GROUP, 0)
    assert decisions[P2].kind == S.PERIOD_SPLIT  # 1 against 1
    assert decisions[P3].kind == S.PERIOD_SPLIT  # 3 against 1: under 80 %
    assert decisions[P4].kind == S.PERIOD_UNVERIFIED


def test_unconfirmed_groups_do_not_count_in_the_periods():
    # P1: 2 representatives of A and one picture seen once; P2: only this kind of picture
    representatives = [
        rep("a0", P1, SPOT_A),
        rep("a1", P1, SPOT_A),
        rep("x0", P1, IDENT),
    ]
    representatives += [rep("a2", P3, SPOT_A), rep("y0", P2, SPOT_B)]
    groups = S.cluster_representatives(representatives, T)
    confirmed = S.confirmed_groups(groups, T)
    assert confirmed == {0}
    decisions = S.decide_periods([P1, P2, P3, P4], representatives, T, confirmed)
    # 2 against 1 would be split; the picture seen once is left out
    assert (decisions[P1].kind, decisions[P1].group) == (S.PERIOD_GROUP, 0)
    assert decisions[P2].kind == S.PERIOD_ISOLATED
    assert decisions[P4].kind == S.PERIOD_UNVERIFIED


def test_decisions_of_an_ad():
    counts = {P1: 10, P2: 10}
    consistent = [rep("a1", P1, SPOT_A), rep("a2", P2, SPOT_A)]
    decision = S.decide_ad([P1, P2], counts, consistent, features(SPOT_A), T, True)
    assert decision.decision == S.DECISION_CONSISTENT and not decision.to_split

    consistent = [rep("a1", P1, SPOT_A), rep("a2", P2, SPOT_A)]
    decision = S.decide_ad([P1, P2], counts, consistent, features(SPOT_B), T, True)
    assert decision.decision == S.DECISION_VIDEO_MISMATCH and decision.to_split
    consistent = [rep("a1", P1, SPOT_A), rep("a2", P2, SPOT_A)]
    assert S.decide_ad(
        [P1, P2], counts, consistent, features(SPOT_B), T, False
    ).decision == (S.DECISION_CONSISTENT)

    mixed = [rep(f"a{i}", P1, SPOT_A) for i in range(3)]
    mixed += [rep(f"b{i}", P2, SPOT_B) for i in range(3)]
    decision = S.decide_ad([P1, P2], counts, mixed, None, T, True)
    assert decision.decision == S.DECISION_MIXED
    assert {d.group for d in decision.periods.values()} == {0, 1}
    # the other spot seen twice only: not confirmed, nothing to split
    decision = S.decide_ad([P1, P2], counts, mixed[:5], None, T, True)
    assert decision.decision == S.DECISION_CONSISTENT
    assert decision.periods[P2].kind == S.PERIOD_ISOLATED

    # every broadcast another picture: heterogeneous, not split
    pictures = [
        rep(f"x{i}", P1 if i % 2 else P2, [10 * i + k for k in range(6)])
        for i in range(1, 7)
    ]
    decision = S.decide_ad([P1, P2], counts, pictures, None, T, True)
    assert decision.decision == S.DECISION_HETEROGENEOUS and not decision.to_split
    assert decision.confirmed_share == 0

    unreadable = [S.Representative("x", P1, S.Features())]
    assert S.decide_ad([P1, P2], counts, unreadable, None, T, True).decision == (
        S.DECISION_UNVERIFIABLE
    )


T0 = datetime(2026, 9, 8, 10, 0, 0)


def occurrence(id, channel, days, ad_id="old", seconds=0):
    return selection.Occurrence(
        id, ad_id, T0 + timedelta(days=days, seconds=seconds), channel, 20.0
    )


def periods_and_representatives():
    """tf1 week 1: spot A (2 representatives); lci week 1: spot B; tf1 week 2: A against B (split);
    m6 week 2: nothing readable; fr3-idf week 1: a single broadcast of another spot (an ident)."""
    occurrences = [
        occurrence("tf1-1", "tf1", 0),
        occurrence("tf1-2", "tf1", 1),
        occurrence("tf1-3", "tf1", 2),
        occurrence("lci-1", "lci", 0),
        occurrence("lci-2", "lci", 1),
        occurrence("tf1-4", "tf1", 7),
        occurrence("tf1-5", "tf1", 8),
        occurrence("m6-1", "m6", 7),
        occurrence("fr3-1", "fr3-idf", 0),
    ]
    periods = selection.by_period(occurrences)
    representatives = [
        S.Representative("tf1-1", occurrences[0].period, features(SPOT_A)),
        S.Representative("tf1-3", occurrences[0].period, features(SPOT_A)),
        S.Representative("lci-1", occurrences[3].period, features(SPOT_B)),
        S.Representative("lci-2", occurrences[4].period, features(SPOT_B)),
        S.Representative("tf1-4", occurrences[5].period, features(SPOT_A)),
        S.Representative("tf1-5", occurrences[5].period, features(SPOT_B)),
        S.Representative("m6-1", occurrences[7].period, S.Features()),
        S.Representative("fr3-1", occurrences[8].period, features(IDENT)),
    ]
    counts = {p: len(o) for p, o in periods.items()}
    decision = S.decide_ad(list(periods), counts, representatives, None, T, True)
    return occurrences, periods, representatives, decision


def test_plan_of_a_mixed_ad():
    occurrences, periods, representatives, decision = periods_and_representatives()
    assert decision.decision == S.DECISION_MIXED
    plan = split_apply.build_plan("old", periods, decision, representatives)
    by_key = {n.key: n for n in plan.new_ads}
    group_a, group_b = by_key["groupe:tf1-1"], by_key["groupe:lci-1"]
    assert [o.id for o in group_a.occurrences] == ["tf1-1", "tf1-2", "tf1-3"]
    assert [o.id for o in group_b.occurrences] == ["lci-1", "lci-2"]
    # the video of a group is cut from its representatives first, the most recent one first
    assert [o.id for o in group_a.video_candidates][:3] == ["tf1-4", "tf1-3", "tf1-1"]
    # no ad per occurrence: a period without majority stays on the old ad, as a group of a single broadcast
    assert plan.left == {
        "tf1-4": split_apply.LEFT_SPLIT,
        "tf1-5": split_apply.LEFT_SPLIT,
        "m6-1": split_apply.LEFT_UNVERIFIED,
        "fr3-1": split_apply.LEFT_TOO_SMALL,
    }
    assert len(plan.new_ads) == 2
    # MIN_GROUP_OCCURRENCES=1: the single broadcast is not junk, but a picture seen once makes no ad
    plan = split_apply.build_plan("old", periods, decision, representatives, 1)
    assert len(plan.new_ads) == 2
    assert plan.left["fr3-1"] == split_apply.LEFT_ISOLATED
    # stable ids
    assert group_a.id == split_apply.new_ad_id("old", "groupe:tf1-1") != group_b.id


# ---------- database


@pytest.fixture
def engine():
    engine = connect_to_db(use_custom_json_serializer=True)
    AdvertisingBase.metadata.drop_all(engine)
    AdvertisingBase.metadata.create_all(engine, checkfirst=True)
    yield engine
    engine.dispose()


def make_ad(ad_id, duration_sec=20.0, **kwargs):
    return Ad(
        id=ad_id,
        first_detection_date=T0,
        duration_sec=duration_sec,
        chunks=[{"hash": "h", "fingerprints": [{"x": 1}]}],
        fragment_type=kwargs.pop("fragment_type", "advertising"),
        **kwargs,
    )


def make_occ(occ_id, ad_id, when, channel="tf1", deleted=False):
    return Ad_Occurrence(
        id=occ_id,
        occurrence_date=when,
        channel_name=channel,
        ad_id=ad_id,
        deleted_at=T0 if deleted else None,
    )


def test_candidates_on_several_periods_the_most_broadcast_first(engine):
    with Session(engine) as session:
        session.add_all(
            [
                make_ad("long", duration_sec=30.0),
                make_ad("short", duration_sec=5.0),
                make_ad("one_period"),
                make_ad("deleted", deleted_at=T0),
                make_ad("merged"),
                make_ad("source"),
                make_ad("old_only"),
                # already split: keeps what was not moved, left alone
                make_ad(
                    "split",
                    prediction=[{"stage": "split_mixed_ad", "new_ad_ids": ["n"]}],
                ),
                # a new ad of a split, classified since: checked as any ad
                make_ad(
                    "new_of_split",
                    duration_sec=1.0,
                    prediction=[
                        {"stage": "split_mixed_ad", "split_from": "split"},
                        {"stage": "classification"},
                    ],
                ),
            ]
        )
        session.flush()
        session.add(
            Ad_Merge(
                merged_ad_id="merged",
                source_ad_ids=["source", "x"],
                method="pytest",
                status="active",
            )
        )
        rows = []
        for ad_id in (
            "long",
            "short",
            "deleted",
            "merged",
            "source",
            "split",
            "new_of_split",
        ):
            rows += [
                make_occ(f"{ad_id}-1", ad_id, T0),
                make_occ(f"{ad_id}-2", ad_id, T0, "lci"),
            ]
        rows += [
            make_occ(f"short-{i}", "short", T0 + timedelta(days=7)) for i in range(3, 8)
        ]
        rows += [
            make_occ("one-1", "one_period", T0),
            make_occ("one-2", "one_period", T0),
        ]
        # a deleted occurrence and occurrences before the window do not count
        rows += [make_occ("long-3", "long", T0 + timedelta(days=7), deleted=True)]
        rows += [
            make_occ("old-1", "old_only", datetime(2025, 5, 1)),
            make_occ("old-2", "old_only", datetime(2025, 6, 1)),
        ]
        session.add_all(rows)
        session.commit()

        query = selection.Selection(
            window=selection.Window(start=datetime(2026, 1, 1)), min_duration_sec=None
        )
        found = selection.candidates(session, query)
        assert [(c.ad_id, c.nb_occurrences, c.nb_periods) for c in found] == [
            ("long", 2, 2),
            ("short", 7, 3),
            ("new_of_split", 2, 2),
        ]
        assert found[0].impact_sec == 60.0
        query.ad_ids = ["short"]
        assert [c.ad_id for c in selection.candidates(session, query)] == ["short"]
        # MIN_DURATION_SEC
        query = selection.Selection(
            window=selection.Window(start=datetime(2026, 1, 1)), min_duration_sec=8
        )
        assert [c.ad_id for c in selection.candidates(session, query)] == ["long"]


def export_for(occurrence_id):
    return split_apply.Export(
        selection.Occurrence(occurrence_id, "old", T0, "tf1", 20.0),
        media_export={"margin_sec": 0.1, "mp4_bytes": 1000, "method": "mediatree_cut"},
        chunks=[{"hash": "new", "fingerprints": [{"y": 2}]}],
        nb_fingerprints=1,
    )


def add_old_ad(session, occurrences):
    session.add(
        make_ad("old", prediction=[{"stage": "ad_type"}], predicted_brand="Fiat")
    )
    session.flush()
    session.add_all(
        [make_occ(o.id, "old", o.occurrence_date, o.channel_name) for o in occurrences]
        + [make_occ("out-of-window", "old", datetime(2025, 5, 1))]
    )
    session.add(
        Ad_Screenshot(
            target_type="occurrence",
            target_id="tf1-1",
            ad_id="old",
            status="done",
            source="mediatree_archive",
            image_url="https://bucket/tf1-1.jpg",
            frame_offsets_sec=[1.0] * 6,
            nb_frames=6,
        )
    )
    session.commit()


def test_apply_moves_the_occurrences_to_new_ads_and_keeps_the_old_one(engine):
    occurrences, periods, representatives, decision = periods_and_representatives()
    plan = split_apply.build_plan("old", periods, decision, representatives)
    by_key = {n.key: n for n in plan.new_ads}
    exports = {n.id: export_for(n.video_candidates[0].id) for n in plan.new_ads}
    # no video for spot B
    exports[by_key["groupe:lci-1"].id] = None
    with Session(engine) as session:
        add_old_ad(session, occurrences)
        applied = split_apply.apply_plan(session, plan, exports, "run1")
        session.commit()
        assert applied.error is None and list(applied.moved) == [
            by_key["groupe:tf1-1"].id
        ]
        assert applied.left == {
            "tf1-4": "periode_partagee",
            "tf1-5": "periode_partagee",
            "m6-1": "periode_non_verifiee",
            "fr3-1": "dechet_supprime",
            "lci-1": "video_non_exportee",
            "lci-2": "video_non_exportee",
        }

        group_a = session.get(Ad, by_key["groupe:tf1-1"].id)
        assert group_a.chunks == [{"hash": "new", "fingerprints": [{"y": 2}]}]
        assert group_a.media_export["margin_sec"] == 0.1
        assert (
            group_a.fragment_type == "advertising" and group_a.prediction_status is None
        )
        assert group_a.prediction[0]["split_from"] == "old"
        live = session.scalars(
            select(Ad_Occurrence).where(Ad_Occurrence.deleted_at.is_(None))
        ).all()
        by_ad = {}
        for o in live:
            by_ad.setdefault(o.ad_id, []).append(o)
        assert len(by_ad[group_a.id]) == 3
        assert by_key["groupe:lci-1"].id not in by_ad
        # left live on the old ad: see applied.left, but the trashed ident, and the one out of the window
        assert applied.trashed == ["fr3-1"]
        assert sorted(o.id for o in by_ad["old"]) == sorted(
            [*(o for o in applied.left if o != "fr3-1"), "out-of-window"]
        )
        assert session.get(Ad_Occurrence, "fr3-1").deleted_at is not None

        old = session.get(Ad, "old")
        # kept, with its classification and the occurrences that were not moved, out of the detection
        assert old.deleted_at is None and old.replaced_by_ad_id is None
        assert old.chunks == []
        assert old.prediction[-1]["chunks_before_split"] == [
            {"hash": "h", "fingerprints": [{"x": 1}]}
        ]
        assert old.prediction[-1]["stage"] == "split_mixed_ad"
        assert old.prediction[-1]["nb_occurrences_moved"] == 3
        assert old.prediction[-1]["nb_occurrences_trashed"] == 1
        assert old.prediction[-1]["new_ad_ids"] == [group_a.id]

        # the mosaic of a moved occurrence follows it
        new_tf1_1 = applied.moved[group_a.id]["tf1-1"]
        copy = session.get(Ad_Screenshot, ("occurrence", new_tf1_1))
        assert copy.ad_id == group_a.id
        assert copy.details["copied_from_occurrence"] == "tf1-1"


def test_apply_without_any_video_changes_nothing(engine):
    occurrences, periods, representatives, decision = periods_and_representatives()
    plan = split_apply.build_plan("old", periods, decision, representatives)
    with Session(engine) as session:
        add_old_ad(session, occurrences)
        applied = split_apply.apply_plan(session, plan, {}, "run1")
        session.commit()
        assert applied.moved == {}
        assert session.get(Ad, "old").prediction == [{"stage": "ad_type"}]
        assert session.get(Ad, "old").chunks != []
        assert session.get(Ad_Occurrence, "fr3-1").deleted_at is None


# ---------- a whole run, the buckets replaced


class FakeFilesystem:
    async def _put_file(self, *args, **kwargs):
        pass


def test_run_applies_the_split_and_writes_the_report(engine, monkeypatch, tmp_path):
    occurrences, _, _, _ = periods_and_representatives()
    seeds = {
        "tf1-1": SPOT_A,
        "tf1-2": SPOT_A,
        "tf1-3": SPOT_A,
        "lci-1": SPOT_B,
        "lci-2": SPOT_B,
        "tf1-4": SPOT_A,
        "tf1-5": SPOT_B,
        "m6-1": None,
        "fr3-1": IDENT,
    }
    with Session(engine) as session:
        add_old_ad(session, occurrences)
        # the saved video of the ad: a third spot
        session.add(
            Ad_Screenshot(
                target_type="ad",
                target_id="old",
                ad_id="old",
                status="done",
                image_url="https://bucket/old.jpg",
                frame_offsets_sec=[1.0] * 6,
            )
        )
        session.commit()

    async def no_extraction(fs, batch, need_mosaic, concurrency):
        return split_run.split_features.Extracted([])

    async def fake_features(fs, row):
        if row is None:
            return S.Features()
        if row.target_type == "ad":
            return features([21, 22, 23, 24, 25, 26])
        return features(seeds[row.target_id]) if seeds[row.target_id] else S.Features()

    def all_rows(session, target_type, ids):
        found = selection.screenshots_of(session, target_type, ids)
        if target_type == "occurrence":
            for i in ids:
                found.setdefault(
                    i,
                    Ad_Screenshot(
                        target_type="occurrence",
                        target_id=i,
                        ad_id="old",
                        status="done",
                        frame_offsets_sec=[1.0] * 6,
                    ),
                )
        return found

    async def fake_export(fs, new_ad, duration_sec, dry_run):
        return export_for(new_ad.video_candidates[0].id)

    monkeypatch.setattr(split_run.split_features, "extract", no_extraction)
    monkeypatch.setattr(split_run.split_features, "features_of", fake_features)
    monkeypatch.setattr(split_run, "screenshots_of", all_rows)
    monkeypatch.setattr(split_run.split_apply, "export_new_ad", fake_export)
    monkeypatch.setattr(split_run, "get_s3_filesystem", lambda: FakeFilesystem())
    monkeypatch.setattr(split_run, "BUCKET_NAME", "advertising-test")
    for name, value in {
        "SPLIT_APPLY": "true",
        "AD_IDS": "old",
        "REPORT_DIR": str(tmp_path),
        "REPRESENTATIVE_SHARE": "1",
        "SPLIT_START_DATE": "2026-01-01",
    }.items():
        monkeypatch.setenv(name, value)

    report = split_run.asyncio.run(split_run.run(split_run.Config()))

    [ad_row] = report.ads
    assert ad_row["decision"] == S.DECISION_MIXED and ad_row["action"] == "appliquee"
    assert ad_row["nb_occurrences_deplacees"] == 5
    # the split period, the unverified one and the occurrence out of the window stay on the old ad
    assert ad_row["nb_occurrences_restees"] == 4
    # the ident, alone in its group
    assert ad_row["nb_occurrences_supprimees"] == 1
    assert ad_row["video_pub_meme_spot"] is False
    assert {r["statut"] for r in report.new_ads} == {"creee"}
    assert len(report.new_ads) == 2
    with Session(engine) as session:
        assert session.get(Ad, "old").deleted_at is None

    # every value of the rows is a column of its file (the writer drops the others silently)
    for rows, columns in (
        (report.ads, split_report.ADS_COLUMNS),
        (report.representatives, split_report.REPRESENTATIVES_COLUMNS),
        (report.new_ads, split_report.NEW_ADS_COLUMNS),
        (report.occurrences, split_report.OCCURRENCES_COLUMNS),
    ):
        assert {key for row in rows for key in row} <= set(columns)

    folder = tmp_path / report.run_id
    with open(folder / "pubs.csv", encoding="utf-8") as f:
        row = next(csv.DictReader(f))
        assert row["action"] == "appliquee"
        assert row["nb_groupes_confirmes"] == "2"
        assert row["nb_periodes_isolees"] == "1"
    with open(folder / "representants.csv", encoding="utf-8") as f:
        assert {r["groupe_confirme"] for r in csv.DictReader(f)} == {
            "True",
            "False",
            "",
        }
    with open(folder / "occurrences.csv", encoding="utf-8") as f:
        statuses = {r["occurrence_id"]: r["statut"] for r in csv.DictReader(f)}
    assert (
        statuses["m6-1"] == "periode_non_verifiee" and statuses["tf1-1"] == "deplacee"
    )
    assert statuses["fr3-1"] == "dechet_supprime"
    assert statuses["tf1-5"] == "periode_partagee"
    assert sorted(os.listdir(folder)) == [
        "nouvelles_pubs.csv",
        "occurrences.csv",
        "parametres.csv",
        "pubs.csv",
        "representants.csv",
    ]
