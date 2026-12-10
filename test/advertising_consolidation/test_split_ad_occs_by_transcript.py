"""Ads whose broadcasts do not all say the same thing (s04_consolidation/e03_split_ad_occs_by_transcript): scores,
groups and decisions (pure), extraction of the transcripts from parquet folders, and a whole run on a PostgreSQL
database with local parquet folders in place of the mediatree bucket."""

import csv
import os
from datetime import date, datetime, timedelta, timezone

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from sqlalchemy.orm import Session

from postgres.database_connection import connect_to_db
from postgres.schemas.advertising.models import (
    Ad,
    Ad_Occurrence,
    AdvertisingBase,
    Occurrence_Transcript,
)
from quotaclimat.data_ingestion.advertising.s04_consolidation.e03_split_ad_occs_by_transcript import (
    run as job,
)
from quotaclimat.data_ingestion.advertising.s04_consolidation.e03_split_ad_occs_by_transcript import (
    similarity as S,
)
from quotaclimat.data_ingestion.advertising.s04_consolidation.e03_split_ad_occs_by_transcript import (
    split as P,
)
from quotaclimat.data_ingestion.advertising.s04_consolidation.e03_split_ad_occs_by_transcript import (
    transcripts as T,
)
from quotaclimat.data_ingestion.advertising.s04_consolidation.e03_split_ad_occs_by_transcript.selection import (
    Broadcast,
)
from quotaclimat.data_ingestion.advertising.tools.ad_split import is_split_ad
from quotaclimat.data_ingestion.advertising.tools.ad_split_export import Export

TH = S.Thresholds()

SPOT_A = "time la facturation electronique simple et gratuite pour les professionnels rendez vous sur time fr"
SPOT_B = "nouveau tourtel twist sans sucre le meme plaisir sans sucre arretez de vous prendre la tete"
SPOT_C = "cuisine plus concoit la cuisine qui pense a tout et en ce moment la plaque aspirante est offerte"
SHOW = [
    "bonjour",
    "et",
    "bienvenue",
    "dans",
    "votre",
    "journal",
    "de",
    "la",
    "mi",
    "journee",
]

W1 = ("tf1", "2026-10-05")
W2 = ("tf1", "2026-10-12")
W3 = ("m6", "2026-10-05")


def with_show_words(text: str, before: int = 2, after: int = 2) -> str:
    """The text of a broadcast caught with words of the show around it (margin of the extraction)."""
    return " ".join(
        SHOW[:before] + text.split() + SHOW[-after:]
        if after
        else SHOW[:before] + text.split()
    )


def misheard(text: str) -> str:
    """Errors of the speech-to-text: a word cut differently, a letter changed."""
    return text.replace("electronique", "electro nique").replace("sucre", "sucres", 1)


# ---------- scores


def test_normalize():
    assert S.normalize("Time, la facturation électronique : 100% gratuite !") == (
        "time la facturation electronique 100 gratuite"
    )
    assert S.normalize(None) == ""


def test_same_spot_scores_high_despite_show_words_and_errors():
    score = S.score_matrix([with_show_words(misheard(SPOT_A))], [SPOT_A])[0][0]
    assert score >= TH.same_min


def test_other_spot_scores_low():
    assert S.score_matrix([SPOT_A], [SPOT_B])[0][0] < TH.same_min


def test_ad_transcript_hallucination_and_short_text_are_no_text():
    assert S.clean_ad_transcript("Sous-titrage Société Radio-Canada", TH) is None
    assert S.clean_ad_transcript("– Sous-titrage ST' 501", TH) is None
    assert S.clean_ad_transcript("Leclerc.", TH) is None
    assert S.clean_ad_transcript(SPOT_A, TH) == SPOT_A


def test_clean_text_removes_hallucinations_and_unknown_words():
    assert S.clean_text("Sous-titrage Société Radio-Canada") == ""
    assert S.clean_text("Merci d'avoir regardé cette vidéo !") == ""
    assert S.clean_text("Sous-titres réalisés par la communauté d'Amara.org") == ""
    assert (
        S.clean_text("Profitez de -50% <unk> sur les forfaits. Sous-titrage ST' 501")
        == "profitez de 50 sur les forfaits"
    )
    # the same words elsewhere are kept
    assert S.clean_text("Une société engagée au Canada, radio comprise") == (
        "une societe engagee au canada radio comprise"
    )


# ---------- decisions


def analyse(texts, periods=None, video=SPOT_A, thresholds=TH):
    periods = periods or [W1] * len(texts)
    return S.analyse_ad(texts, periods, video, thresholds)


def test_coherent_ad():
    texts = [
        SPOT_A,
        with_show_words(SPOT_A),
        misheard(SPOT_A),
        SPOT_A,
        with_show_words(misheard(SPOT_A), 1, 3),
    ]
    analysis = analyse(texts)
    assert analysis.decision == S.COHERENT
    assert [g.label for g in analysis.confirmed_groups] == ["A"]
    assert analysis.video_group == "A"
    assert {o.status for o in analysis.occurrences} == {S.IN_GROUP}


def test_mixed_ad_two_spots():
    texts = (
        [SPOT_A] * 3
        + [with_show_words(SPOT_A)] * 2
        + [SPOT_B, misheard(SPOT_B), with_show_words(SPOT_B), SPOT_B]
    )
    analysis = analyse(texts)
    assert analysis.decision == S.MIXED
    assert [(g.label, g.nb_occurrences) for g in analysis.confirmed_groups] == [
        ("A", 5),
        ("B", 4),
    ]
    assert analysis.video_group == "A"
    assert analysis.confirmed_groups[1].representative in {
        S.normalize(t) for t in texts[5:]
    }


def test_video_of_another_spot():
    analysis = analyse(
        [SPOT_A, with_show_words(SPOT_A), misheard(SPOT_A), SPOT_A], video=SPOT_B
    )
    assert analysis.decision == S.VIDEO_MISMATCH
    assert analysis.video_group is None
    assert analysis.video_score < TH.video_same_min


def test_video_hallucination_is_unknown_not_a_mismatch():
    analysis = analyse([SPOT_A] * 4, video="Sous-titrage Société Radio-Canada")
    assert analysis.decision == S.COHERENT
    assert analysis.video_score is None


def test_hallucinations_on_music_make_no_group_of_their_own():
    texts = (
        [SPOT_A] * 4
        + ["Sous-titrage Société Radio-Canada"] * 3
        + ["– Sous-titrage ST' 501"]
    )
    analysis = analyse(texts)
    assert analysis.decision == S.COHERENT
    assert [g.label for g in analysis.confirmed_groups] == ["A"]


def test_unknown_words_do_not_split_a_spot():
    with_unknown = SPOT_A.replace("simple", "<unk>").replace(
        "rendez vous", "<unk> <unk>"
    )
    analysis = analyse([SPOT_A] * 3 + [with_unknown] * 3)
    assert analysis.decision == S.COHERENT
    assert [(g.label, g.nb_occurrences) for g in analysis.confirmed_groups] == [
        ("A", 6)
    ]


def test_fragments_make_no_spot_and_follow_their_period():
    texts = (
        [SPOT_A] * 4 + ["bonsoir a tous"] * 3 + ["time la facturation electronique"] * 3
    )
    assert analyse(texts, thresholds=S.Thresholds(min_words=3)).decision == S.MIXED
    analysis = analyse(texts)
    assert analysis.decision == S.COHERENT
    assert analysis.nb_usable == 4
    assert analysis.occurrences[4] == S.OccurrenceResult("A", S.PERIOD_MAJORITY)


def test_heterogeneous_ad():
    texts = [
        SPOT_A,
        SPOT_B,
        SPOT_C,
        " ".join(SHOW),
        "la meteo de demain avec du soleil sur tout le pays",
    ]
    assert analyse(texts).decision == S.HETEROGENEOUS


def test_not_verifiable_with_too_few_texts():
    analysis = analyse([SPOT_A, "", None, "oui non"])
    assert analysis.decision == S.NOT_VERIFIABLE
    assert {o.status for o in analysis.occurrences} == {S.UNVERIFIED}


def test_a_lone_other_text_is_isolated():
    analysis = analyse([SPOT_A] * 5 + [SPOT_C])
    assert analysis.decision == S.COHERENT
    assert analysis.occurrences[-1] == S.OccurrenceResult("B", S.ISOLATED)


def test_broadcasts_without_text_follow_the_majority_of_their_period():
    texts = [SPOT_A] * 4 + [None] + [SPOT_A, SPOT_B, SPOT_B, SPOT_B, None] + [None]
    periods = [W1] * 5 + [W2] * 5 + [W3]
    analysis = analyse(texts, periods)
    assert analysis.decision == S.MIXED
    assert analysis.occurrences[4] == S.OccurrenceResult("A", S.PERIOD_MAJORITY)
    # W2: 1 A against 3 B, under 80 %
    assert analysis.occurrences[9] == S.OccurrenceResult(None, S.PERIOD_SHARED)
    assert analysis.occurrences[10] == S.OccurrenceResult(None, S.UNVERIFIED)


def test_texts_beyond_the_clustered_ones_join_their_group():
    thresholds = S.Thresholds(max_cluster_texts=3)
    texts = [
        SPOT_A,
        with_show_words(SPOT_A),
        misheard(SPOT_A),
        with_show_words(SPOT_A, 1, 1),
    ] + [
        SPOT_B,
        with_show_words(SPOT_B),
        misheard(SPOT_B),
    ]
    analysis = analyse(texts, thresholds=thresholds)
    assert sorted(g.nb_occurrences for g in analysis.groups) == [3, 4]
    assert analysis.decision == S.MIXED


# ---------- extraction


def day_words(words: list[tuple[int, str]], chunks: list[int]) -> T.DayWords:
    return T.DayWords(
        np.array([t for t, _ in words], dtype=np.int64),
        np.array([w for _, w in words], dtype=object),
        np.array(sorted(chunks), dtype=np.int64),
    )


def test_covered():
    chunks = np.array([0, T.CHUNK_MS], dtype=np.int64)
    assert T.covered(chunks, 1000, 2 * T.CHUNK_MS)
    assert not T.covered(chunks, 1000, 2 * T.CHUNK_MS + 1)
    assert not T.covered(np.array([T.CHUNK_MS]), 1000, 2000)


def test_extract_with_margin_empty_and_not_covered():
    d = day_words(
        [
            (500, "avant"),
            (1500, "time"),
            (2500, "gratuite"),
            (4200, "apres"),
            (9000, "loin"),
        ],
        [0],
    )
    assert T.extract([d], 1000, 4000, margin_ms=0) == T.Extracted(
        "time gratuite", 2, T.STATUS_OK
    )
    assert T.extract([d], 1000, 4000, margin_ms=500) == T.Extracted(
        "avant time gratuite apres", 4, T.STATUS_OK
    )
    assert T.extract([d], 5000, 8000, margin_ms=0) == T.Extracted("", 0, T.STATUS_EMPTY)
    assert (
        T.extract([d], T.CHUNK_MS - 1000, T.CHUNK_MS + 1000, 0).status
        == T.STATUS_NOT_COVERED
    )


def test_extract_counts_a_word_of_two_folders_once():
    d1 = day_words([(1500, "time"), (2500, "gratuite")], [0])
    d2 = day_words([(1500, "time"), (2500, "gratuite"), (3000, "fr")], [0])
    assert T.extract([d1, d2], 1000, 4000, 0).transcript == "time gratuite fr"


def test_days_of_a_broadcast_include_the_day_before():
    start = int(
        datetime(2026, 10, 5, 22, 30, tzinfo=timezone.utc).timestamp() * 1000
    )  # 00:30 in Paris
    assert T.days_of(start, start + 10_000, 1000) == [
        date(2026, 10, 5),
        date(2026, 10, 6),
    ]


def write_folder(
    base, channel: str, day: date, chunks: dict[datetime, list[tuple[datetime, str]]]
):
    """A parquet file of the Mediatree transcripts: one row per 2-minutes chunk, with its words."""
    folder = os.path.join(
        base, f"year={day.year}/month={day.month}/day={day.day}/channel={channel}"
    )
    os.makedirs(folder, exist_ok=True)
    srt_type = pa.list_(
        pa.struct(
            [
                ("cts_in_ms", pa.int64()),
                ("duration_ms", pa.int64()),
                ("text", pa.string()),
            ]
        )
    )
    table = pa.table(
        {
            "start": pa.array(list(chunks), type=pa.timestamp("ns", tz="UTC")),
            "srt": pa.array(
                [
                    [
                        {
                            "cts_in_ms": int(t.timestamp() * 1000),
                            "duration_ms": 28,
                            "text": w,
                        }
                        for t, w in words
                    ]
                    for words in chunks.values()
                ],
                type=srt_type,
            ),
        }
    )
    pq.write_table(table, os.path.join(folder, "part.parquet"))


def test_day_reader_reads_a_folder_and_a_missing_one(tmp_path):
    chunk = datetime(2026, 10, 6, 8, 0, tzinfo=timezone.utc)
    write_folder(
        tmp_path,
        "tf1",
        date(2026, 10, 6),
        {chunk: [(chunk + timedelta(seconds=3), "bonjour")]},
    )
    reader = T.DayReader([str(tmp_path)], con=duckdb.connect())
    words = reader.day("tf1", date(2026, 10, 6))
    assert words.words.tolist() == ["bonjour"]
    assert words.chunk_starts_ms.tolist() == [int(chunk.timestamp() * 1000)]
    assert len(reader.day("tf1", date(2026, 10, 7)).words) == 0


# ---------- database


@pytest.fixture
def engine():
    engine = connect_to_db(use_custom_json_serializer=True)
    AdvertisingBase.metadata.drop_all(engine)
    AdvertisingBase.metadata.create_all(engine, checkfirst=True)
    yield engine
    engine.dispose()


T0 = datetime(2026, 10, 6, 8, 0)  # naive UTC, 10:00 in Paris


def broadcast_words(start: datetime, text: str) -> list[tuple[datetime, str]]:
    """The words of a broadcast, one every 400 ms from its start, with a word of the show just before."""
    utc = start.replace(tzinfo=timezone.utc)
    words = [(utc - timedelta(milliseconds=600), "bonjour")]
    words += [
        (utc + timedelta(milliseconds=400 * i + 100), w)
        for i, w in enumerate(text.split())
    ]
    return words


def add_ad(
    session, ad_id, broadcasts, duration_sec=12.0, transcript=SPOT_A, channel="tf1"
):
    session.add(
        Ad(
            id=ad_id,
            first_detection_date=T0,
            duration_sec=duration_sec,
            chunks=[],
            fragment_type="advertising",
            transcript=transcript,
        )
    )
    session.flush()
    session.add_all(
        Ad_Occurrence(
            id=f"{ad_id}-{i}", occurrence_date=when, channel_name=channel, ad_id=ad_id
        )
        for i, (when, _) in enumerate(broadcasts)
    )


def setup_broadcasts(session, base):
    """Ad 'mixed': 4 broadcasts of spot A, 3 of spot B, 1 not covered (no chunk). Ad 'coherent': 3 of spot C."""
    mixed = [(T0 + timedelta(minutes=10 * i), SPOT_A) for i in range(4)] + [
        (T0 + timedelta(minutes=40 + 10 * i), SPOT_B) for i in range(3)
    ]
    coherent = [(T0 + timedelta(minutes=5 + 10 * i), SPOT_C) for i in range(3)]
    not_covered = (T0 + timedelta(hours=5), SPOT_A)
    add_ad(session, "mixed", mixed + [not_covered])
    add_ad(session, "coherent", coherent, transcript=SPOT_C)
    session.commit()
    chunks: dict[datetime, list] = {}
    for when, text in mixed + coherent:
        utc = when.replace(tzinfo=timezone.utc)
        chunk = utc.replace(minute=utc.minute - utc.minute % 2, second=0, microsecond=0)
        chunks.setdefault(chunk, []).extend(broadcast_words(when, text))
    write_folder(base, "tf1", date(2026, 10, 6), chunks)


def test_extraction_saves_each_broadcast_once(engine, tmp_path):
    with Session(engine) as session:
        setup_broadcasts(session, tmp_path)

    def factory():
        return T.DayReader([str(tmp_path)], con=duckdb.connect())

    stats = T.run_extraction(
        lambda: Session(engine), None, None, 0, [], workers=2, reader_factory=factory
    )
    assert stats.nb_broadcasts == 11
    assert stats.statuses == {T.STATUS_OK: 10, T.STATUS_NOT_COVERED: 1}
    with Session(engine) as session:
        row = session.get(Occurrence_Transcript, ("tf1", T0, 12000))
        assert row.transcript == SPOT_A and row.status == T.STATUS_OK
    # nothing left to extract; a new margin extracts everything again, with the word of the show
    again = T.run_extraction(
        lambda: Session(engine), None, None, 0, [], reader_factory=factory
    )
    assert again.nb_broadcasts == 0
    wider = T.run_extraction(
        lambda: Session(engine), None, None, 1000, [], reader_factory=factory
    )
    assert wider.nb_broadcasts == 11
    with Session(engine) as session:
        assert (
            session.get(Occurrence_Transcript, ("tf1", T0, 12000)).transcript
            == "bonjour " + SPOT_A
        )


def test_whole_run_reports_the_mixed_ad(engine, tmp_path, monkeypatch):
    with Session(engine) as session:
        setup_broadcasts(session, tmp_path / "transcripts")
    monkeypatch.setenv("TRANSCRIPT_SOURCES", str(tmp_path / "transcripts"))
    monkeypatch.setenv("SPLIT_START_DATE", "2026-10-01")
    monkeypatch.setenv("REPORT_DIR", str(tmp_path / "reports"))
    monkeypatch.delenv("ADVERTISING_BUCKET_NAME", raising=False)
    monkeypatch.delenv("BUCKET", raising=False)
    outcome = job.run(job.Config(), engine=engine)

    assert outcome["extraction"]["nb_diffusions"] == 11
    assert outcome["decisions"] == {S.MIXED: 1, S.COHERENT: 1}
    folder = outcome["rapport"]
    with open(os.path.join(folder, "pubs.csv")) as f:
        ads = list(csv.DictReader(f))
    assert [(a["ad_id"], a["decision"]) for a in ads] == [
        ("mixed", S.MIXED),
        ("coherent", S.COHERENT),
    ]
    assert ads[0]["repartition_groupes"] == "A:4|B:3"
    assert ads[0]["groupe_video"] == "A"
    assert ads[0]["nb_occurrences_non_couvertes"] == "1"
    with open(os.path.join(folder, "occurrences.csv")) as f:
        occurrences = list(csv.DictReader(f))
    assert len(occurrences) == 8  # only the ads to check
    # the broadcast without transcript: its week has 4 A and 3 B, no clear majority
    assert {o["statut"] for o in occurrences} == {S.IN_GROUP, S.PERIOD_SHARED}


def test_short_ads_are_left_out_by_default(monkeypatch):
    monkeypatch.delenv("MIN_DURATION_SEC", raising=False)
    assert job.Config().selection.min_duration_sec == 8
    monkeypatch.setenv("MIN_DURATION_SEC", "0")
    assert job.Config().selection.min_duration_sec is None


def test_apply_needs_the_split_step(monkeypatch):
    monkeypatch.setenv("SPLIT_APPLY", "true")
    monkeypatch.delenv("STEPS", raising=False)
    with pytest.raises(ValueError):
        job.Config()
    monkeypatch.setenv("STEPS", "split")
    config = job.Config()
    assert config.apply and config.steps == {"split", "analyse"}


# ---------- split


def broadcasts_for(texts, start=T0):
    return [
        Broadcast(f"o{i}", "tf1", start + timedelta(minutes=i), t, T.STATUS_OK)
        for i, t in enumerate(texts)
    ]


def plan_of(texts, video):
    broadcasts = broadcasts_for(texts)
    analysis = S.analyse_ad(
        [b.transcript for b in broadcasts], [b.period for b in broadcasts], video, TH
    )
    return analysis, P.build_plan("ad", broadcasts, analysis)


def test_plan_of_a_mixed_ad_keeps_the_group_of_its_video():
    texts = [SPOT_A] * 4 + [SPOT_B] * 3 + [SPOT_C, None]
    analysis, plan = plan_of(texts, SPOT_A)
    assert analysis.decision == S.MIXED and plan.kept_group == "A"
    assert [(n.group, [o.id for o in n.occurrences]) for n in plan.new_ads] == [
        ("B", ["o4", "o5", "o6"])
    ]
    # the video is cut from the most recent broadcast of the group first
    assert [o.id for o in plan.new_ads[0].video_candidates] == ["o6", "o5", "o4"]
    assert plan.left == {
        **{f"o{i}": P.KEPT_GROUP for i in range(4)},
        "o7": P.LEFT_ISOLATED,
        "o8": P.LEFT_SHARED,
    }
    # same ids on a new run
    assert plan.new_ads[0].id == plan_of(texts, SPOT_A)[1].new_ads[0].id


def test_plan_of_a_mixed_ad_whose_video_matches_no_group_moves_every_group():
    _, plan = plan_of([SPOT_A] * 4 + [SPOT_B] * 3, SPOT_C)
    assert plan.kept_group is None
    assert [n.group for n in plan.new_ads] == ["A", "B"]
    assert plan.left == {}


def test_plan_of_an_ad_with_the_video_of_another_spot():
    analysis, plan = plan_of([SPOT_B] * 4, SPOT_A)
    assert analysis.decision == S.VIDEO_MISMATCH
    assert [n.group for n in plan.new_ads] == ["A"]
    assert len(plan.new_ads[0].occurrences) == 4


def test_no_plan_for_a_coherent_ad():
    assert plan_of([SPOT_A] * 4, SPOT_A)[1] is None


def fake_export(calls):
    def export(ad_id, candidates, duration_sec, dry_run):
        calls.append((ad_id, [c.id for c in candidates], dry_run))
        if dry_run:
            return Export(candidates[0])
        return Export(
            candidates[0],
            media_export={"method": "test"},
            chunks=[{"fingerprints": [1, 2, 3]}],
            nb_fingerprints=3,
        )

    return export


def run_split(engine, tmp_path, monkeypatch, apply: bool):
    with Session(engine) as session:
        setup_broadcasts(session, tmp_path / "transcripts")
    calls = []
    monkeypatch.setattr(job, "export_new_ad", fake_export(calls))
    monkeypatch.setenv("TRANSCRIPT_SOURCES", str(tmp_path / "transcripts"))
    monkeypatch.setenv("SPLIT_START_DATE", "2026-10-01")
    monkeypatch.setenv("REPORT_DIR", str(tmp_path / "reports"))
    monkeypatch.setenv("STEPS", "extract,split")
    monkeypatch.setenv("SPLIT_APPLY", "true" if apply else "false")
    monkeypatch.delenv("ADVERTISING_BUCKET_NAME", raising=False)
    monkeypatch.delenv("BUCKET", raising=False)
    outcome = job.run(job.Config(), engine=engine)

    def read(name):
        with open(os.path.join(outcome["rapport"], name)) as f:
            return list(csv.DictReader(f))

    return outcome, calls, read


def test_simulated_split_changes_nothing(engine, tmp_path, monkeypatch):
    outcome, calls, read = run_split(engine, tmp_path, monkeypatch, apply=False)
    assert [c[2] for c in calls] == [True]
    new_ads = read("nouvelles_pubs.csv")
    assert [(n["ancienne_pub"], n["groupe"], n["statut"]) for n in new_ads] == [
        ("mixed", "B", job.SPLIT_SIMULATED)
    ]
    assert read("pubs.csv")[0]["action"] == job.SPLIT_SIMULATED
    actions = {o["occurrence_id"]: o["action"] for o in read("occurrences.csv")}
    assert actions["mixed-0"] == P.KEPT_GROUP and actions["mixed-4"] == job.OCC_TO_MOVE
    with Session(engine) as session:
        assert session.query(Ad).count() == 2
        assert session.get(Ad, "mixed").prediction is None


def test_split_moves_the_other_spot_to_a_new_ad(engine, tmp_path, monkeypatch):
    outcome, calls, read = run_split(engine, tmp_path, monkeypatch, apply=True)
    assert outcome["run_id"].endswith("_apply")
    new_ad_id = read("nouvelles_pubs.csv")[0]["nouvelle_pub"]
    assert read("nouvelles_pubs.csv")[0]["statut"] == "creee"
    assert read("pubs.csv")[0]["action"] == job.SPLIT_DONE
    with Session(engine) as session:
        new_ad = session.get(Ad, new_ad_id)
        assert new_ad.chunks == [{"fingerprints": [1, 2, 3]}]
        assert new_ad.prediction_status is None  # classified by s03_classification
        assert new_ad.prediction[0]["split_from"] == "mixed"
        live = (
            session.query(Ad_Occurrence)
            .filter(Ad_Occurrence.deleted_at.is_(None))
            .all()
        )
        by_ad = {}
        for o in live:
            by_ad.setdefault(o.ad_id, []).append(o)
        assert len(by_ad[new_ad_id]) == 3
        # the old ad keeps its spot and the broadcast without text, out of the detection
        assert len(by_ad["mixed"]) == 5
        old = session.get(Ad, "mixed")
        assert old.chunks == []
        assert old.prediction[-1]["new_ad_ids"] == [new_ad_id]
        assert old.prediction[-1]["kept_group"] == "A"
        assert session.query(Ad).filter(Ad.id == "mixed", is_split_ad()).count() == 1
