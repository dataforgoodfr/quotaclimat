import pandas as pd
import pytest

pytest.importorskip("psycopg")  # rrs dependency group, not installed by every CI job
pytest.importorskip("mistralai")

import rrs.misinformation_detection.main as main  # noqa: E402


def test_duplicated_s3_rows_do_not_duplicate_segments(monkeypatch):
    segments = pd.DataFrame(
        {
            "segment_id": ["a", "b", "c"],
            "s3_uri": ["s3://bucket/x", "s3://bucket/y", "s3://bucket/z"],
        }
    )
    # "a" is found twice in the parquet files, "c" is not found
    texts = pd.DataFrame(
        {"segment_id": ["a", "a", "b"], "plaintext": ["ta", "ta", "tb"]}
    )
    monkeypatch.setattr(main, "_fetch_plaintext", lambda *args: texts)

    enriched = main._enrich_with_plaintext(segments)

    assert enriched["segment_id"].tolist() == ["a", "b", "c"]
    assert enriched["plaintext"].tolist()[:2] == ["ta", "tb"]
    assert pd.isna(enriched["plaintext"].iloc[2])
