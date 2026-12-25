import pandas as pd
import pytest

pytest.importorskip("psycopg")  # rrs dependency group, not installed by every CI job
pytest.importorskip("duckdb")

from rrs.keyword_detection import detect_ads  # noqa: E402

from rrs.keyword_detection.lemma_matching import LiteralMatcher

AD = "offrez-vous la nouvelle voiture électrique avec une prime exceptionnelle sur les bornes de recharge"


def test_get_context_around_keyword():
    context = detect_ads.get_context(f"<unk> bonjour a tous. {AD} chez votre concessionnaire", "prime")
    assert "prime" in context
    assert "<unk>" not in context


def test_get_context_keeps_whole_words_at_both_edges():
    text = f"bonjour a tous les auditeurs. {AD} chez votre concessionnaire, aujourd'hui seulement"
    for context_length in range(50, 120):
        context = detect_ads.get_context(text, "prime", context_length)
        assert f" {detect_ads.normalize_context(context)} " in f" {detect_ads.normalize_context(text)} "


def test_get_context_none_when_keyword_absent_or_context_short():
    assert detect_ads.get_context(AD, "pesticides") is None
    assert detect_ads.get_context("une prime", "prime") is None


def test_normalize_context_ignores_case_and_punctuation():
    assert detect_ads.normalize_context("L' Isolation, Prime!") == detect_ads.normalize_context("l'isolation prime")


def _segments(n_ad, n_other):
    rows = [
        {"channel_name": "tf1", "start": pd.Timestamp("2026-12-01 10:00", tz="UTC") + pd.Timedelta(minutes=i),
         "plaintext": f"journal {i} " + AD, "keywords_found": ["prime"]}
        for i in range(n_ad)
    ]
    rows += [
        {"channel_name": "tf1", "start": pd.Timestamp("2026-12-10 10:00", tz="UTC") + pd.Timedelta(minutes=i),
         "plaintext": f"le gouvernement debat de la prime numero {i} " + "x" * 120, "keywords_found": ["prime"]}
        for i in range(n_other)
    ]
    return pd.DataFrame(rows)


def test_repeated_context_is_an_ad_with_dates_and_keywords():
    candidates = detect_ads.AdCandidates()
    candidates.add_day(_segments(n_ad=16, n_other=3))
    ads = candidates.get_ads(["prime", "voiture électrique", "pesticides"], min_repetition=15)

    assert len(ads) == 1
    ad = next(iter(ads.values()))
    assert ad["count"] == 16
    assert ad["keywords_contained"] == ["prime"] or "prime" in ad["keywords_contained"]
    assert "pesticides" not in ad["keywords_contained"]
    assert ad["first_seen"] < ad["last_seen"]


def test_too_few_repetitions_is_not_an_ad():
    candidates = detect_ads.AdCandidates()
    candidates.add_day(_segments(n_ad=14, n_other=0))
    assert candidates.get_ads(["prime"], min_repetition=15, min_count=10) == {}


def test_climate_is_refused():
    with pytest.raises(ValueError):
        detect_ads.detect_ads("climate", None, None)


def test_detect_ads_reads_the_transcripts_with_their_ads(monkeypatch):
    seen = {}

    def fake_detect_keywords(**kwargs):
        seen.update(kwargs)
        return iter(())

    monkeypatch.setattr(detect_ads, "detect_keywords", fake_detect_keywords)
    monkeypatch.setattr(detect_ads, "get_keywords_by_subject", lambda subject_name: {})
    detect_ads.detect_ads("insecurity", None, None, dry_run=True)
    assert seen["exclude_ads"] is False


def test_literal_matcher_finds_whole_words_and_plurals():
    matcher = LiteralMatcher(["Prime", "borne", "borne de recharge"])
    assert matcher.find("il exprime des primes pour la borne de recharge") == ["Prime", "borne de recharge"]
