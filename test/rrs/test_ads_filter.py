import pytest

pytest.importorskip("psycopg")  # rrs dependency group, not installed by every CI job
pytest.importorskip("duckdb")

from rrs.keyword_detection import ads_filter  # noqa: E402

AD = "offrez-vous la nouvelle voiture électrique avec une prime exceptionnelle"


def test_remove_ads_cuts_the_ad_whatever_case_and_punctuation():
    text = "Le journal. Offrez-vous la nouvelle voiture électrique, avec une prime exceptionnelle ! Merci."
    cleaned = ads_filter.remove_ads(text, [AD])
    assert "prime" not in cleaned
    assert "journal" in cleaned and "merci" in cleaned


def test_remove_ads_leaves_a_text_without_ad():
    assert ads_filter.remove_ads("Une PRIME pour tous", [AD]) == "une prime pour tous"


def test_remove_ads_does_not_glue_the_words_around():
    cleaned = ads_filter.remove_ads(f"avant{AD}apres", [AD])
    assert cleaned.split() == ["avant", "apres"] or "avantapres" not in cleaned


def test_keywords_still_present_drops_the_ones_only_in_the_ad():
    cleaned = ads_filter.remove_ads(f"la prime du gouvernement. {AD}", [AD])
    assert ads_filter.keywords_still_present(["prime", "voiture électrique"], cleaned) == ["prime"]
    assert ads_filter.keywords_still_present(["prime"], ads_filter.remove_ads(AD, [AD])) == []


def test_keywords_still_present_whole_words_only():
    assert ads_filter.keywords_still_present(["arme"], "une alarme retentit") == []
    assert ads_filter.keywords_still_present(["arme"], "Une arme, vite") == ["arme"]


def test_detect_keywords_drops_the_segments_whose_keywords_are_in_an_ad(monkeypatch, caplog):
    import duckdb
    import pandas as pd
    from datetime import date

    from rrs.keyword_detection import analyse_keywords as ak

    con = duckdb.connect()
    source = pd.DataFrame(
        {
            "start": pd.to_datetime(["2026-12-01 10:00", "2026-12-01 10:02"]),
            "channel_name": ["tf1", "tf1"],
            "channel_title": ["TF1", "TF1"],
            "plaintext": [f"journal. {AD} merci", "le gouvernement parle de la prime"],
            "srt": [None, None],
        }
    )
    monkeypatch.setattr(ak, "MATCH_MODE", "regex")
    con.register("source_df", source)
    monkeypatch.setattr(ak, "read_from_s3", lambda **kwargs: con.sql("SELECT * FROM source_df"))
    monkeypatch.setattr(ak, "get_keywords_by_subject", lambda subject_name: {"insecurity": (["prime"], [], [])})
    monkeypatch.setattr(ak, "get_ads", lambda subject_id, earliest: [AD])

    caplog.set_level("INFO")
    with_ads = [df for _, df in ak.detect_keywords(date(2026, 12, 1), con=con, subject="insecurity")]
    without = [
        df for _, df in ak.detect_keywords(date(2026, 12, 1), con=con, subject="insecurity", exclude_ads=False)
    ]

    assert len(without[0]) == 2
    assert len(with_ads[0]) == 1
    assert "gouvernement" in with_ads[0]["plaintext"].iloc[0]
    assert "1 segment(s) discarded in total" in caplog.text
