import asyncio

import pytest

pytest.importorskip("mistralai")  # rrs dependency group, not installed by every CI job

from rrs.misinformation_detection import grid  # noqa: E402
from rrs.misinformation_detection.grid import (  # noqa: E402
    THRESHOLD_CHECK,
    THRESHOLD_PRIORITY,
    GridResult,
    aggregate,
    classify_with_grid,
    label_for,
    quote_found,
    score_run,
)

TEXT = "bonjour en france le rsa pour une personne seule c' est euh mille six cents euros par mois"
CLAIM = "le rsa pour une personne seule c'est mille six cents euros par mois"


def answer(**changes) -> GridResult:
    values = dict(
        analysis="a",
        on_theme=True,
        is_advert=False,
        claim=CLAIM,
        claim_type="fait",
        corrected_in_extract=False,
        media_investigation=False,
        needs_factcheck=True,
        checkable_element=True,
        law_mentioned="aucune",
        law_reference="",
        presented_as_general_fact=True,
        central_to_extract=True,
        doubt="forte",
        doubt_reason="ordre_de_grandeur",
        check_question="montant du RSA ?",
        suggested_source="CAF",
        justification="j",
    )
    return GridResult(**{**values, **changes})


def test_quote_tolerates_transcription_noise():
    assert quote_found(CLAIM, TEXT)
    assert not quote_found("le smic net est passé à deux mille huit cents euros", TEXT)
    assert not quote_found("", TEXT)


def test_doubtful_central_claim_gets_all_points():
    assert score_run(answer(), TEXT).score == 100


def test_without_strong_doubt_priority_needs_everything_else():
    assert score_run(answer(doubt="faible"), TEXT).score == 60
    assert score_run(answer(doubt="moyenne"), TEXT).score == 80
    assert (
        score_run(answer(doubt="moyenne", central_to_extract=False), TEXT).score == 65
    )


def test_exclusions_score_zero():
    for changes in (
        {"on_theme": False},
        {"is_advert": True},
        {"claim": ""},
        {"claim_type": "témoignage"},
        {"corrected_in_extract": True},
        {"media_investigation": True},
        {"needs_factcheck": False},
    ):
        assert score_run(answer(**changes), TEXT).score == 0, changes


def test_label_thresholds():
    check, priority = THRESHOLD_CHECK, THRESHOLD_PRIORITY
    assert [label_for(s) for s in (check - 1, check, priority - 1, priority)] == [
        "non",
        "à vérifier",
        "à vérifier",
        "prioritaire",
    ]


def test_aggregate_takes_the_median_and_explains_what_to_check():
    outcome = aggregate(
        [
            answer(),
            answer(corrected_in_extract=True),
            answer(),
        ],
        TEXT,
    )
    assert outcome.run_scores == [100, 0, 100]
    assert outcome.score == 100
    assert outcome.label == "prioritaire"
    assert outcome.on_theme
    assert outcome.justification.startswith("À vérifier : montant du RSA ?")


@pytest.mark.parametrize(
    "passes, scores",
    [
        ([{"on_theme": False}], [0]),
        ([{}, {"doubt": "moyenne", "law_mentioned": "française"}], [100, 90]),  # same label
        ([{}, {"claim_type": "opinion"}, {}], [100, 0, 100]),  # a third pass arbitrates
    ],
)
def test_third_pass_only_when_the_first_two_disagree(monkeypatch, passes, scores):
    calls = []

    async def fake_classify_one(*args, **kwargs):
        calls.append(kwargs["seed"])
        return answer(**passes[len(calls) - 1]), 1, 1

    monkeypatch.setattr(grid, "classify_one", fake_classify_one)
    outcome, _, _ = asyncio.run(classify_with_grid(None, None, "p", 0, 1, TEXT, "m"))

    assert outcome.run_scores == scores
    assert len(set(calls)) == len(scores)


def test_law_mention_adds_points_capped_at_100():
    law = {"law_mentioned": "européenne", "law_reference": "directive sur les salaires minimaux"}
    assert score_run(answer(doubt="faible", **law), TEXT).score == 70
    assert score_run(answer(**law), TEXT).score == 100
    assert score_run(answer(on_theme=False, **law), TEXT).score == 0
    outcome = aggregate([answer(**law), answer(**law)], TEXT)
    assert outcome.law == "directive sur les salaires minimaux (européenne)"
    assert "Loi citée : directive sur les salaires minimaux" in outcome.justification
