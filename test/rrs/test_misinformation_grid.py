from rrs.misinformation_detection.grid import (
    GridResult,
    aggregate,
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
    assert [label_for(s) for s in (29, 30, 69, 70)] == [
        "non",
        "à vérifier",
        "à vérifier",
        "prioritaire",
    ]


def test_aggregate_averages_and_explains_what_to_check():
    outcome = aggregate(
        [
            answer(),
            answer(),
            answer(corrected_in_extract=True),
            answer(doubt="faible"),
            answer(),
        ],
        TEXT,
    )
    assert outcome.run_scores == [100, 100, 0, 60, 100]
    assert outcome.score == 72
    assert outcome.label == "prioritaire"
    assert outcome.on_theme
    assert outcome.justification.startswith("À vérifier : montant du RSA ?")
