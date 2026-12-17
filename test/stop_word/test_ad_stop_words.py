import logging

import pandas as pd
import pytest
from sqlalchemy import text

from postgres.insert_data import save_to_pg
from postgres.schemas.advertising.base import AdvertisingBase
from postgres.schemas.advertising.models import Ad, Ad_Occurrence
from postgres.schemas.models import (
    Stop_Word,
    connect_to_db,
    create_tables,
    drop_tables,
    get_db_session,
    keywords_table,
)
from quotaclimat.data_ingestion.scrap_sitemap import get_consistent_hash
from quotaclimat.data_processing.mediatree.detect_keywords import get_themes_keywords_duration
from quotaclimat.data_processing.mediatree.stop_word.ad_stop_words import (
    generate_ad_stop_words,
    get_ad_stop_word_candidates,
    get_ad_text,
    get_keyword_context,
    normalize_context,
    save_ad_stop_word_candidates,
)

logging.getLogger().setLevel(logging.INFO)

channel = "ad_stop_word_channel"
ad_words = (
    "pour préserver les conditions de vie sur terre choisissez la marque verte et économisez dès aujourd'hui"
).split(" ")
# a word of the program before the ad: never in a context
program_word = "journal"


def test_get_ad_text():
    srt = [
        {"cts_in_ms": 0, "text": "avant"},
        {"cts_in_ms": 1000, "text": "la"},
        {"cts_in_ms": 1500, "text": "<unk>"},
        {"cts_in_ms": 2000, "text": "pub"},
        {"cts_in_ms": 5000, "text": "après"},
    ]
    assert get_ad_text(srt, 1000, 2000) == "la pub"


def test_get_keyword_context():
    ad_text = " ".join(ad_words)
    context = get_keyword_context(ad_text, "conditions de vie sur terre", total_length=80)
    # cut on whole words, at most 80 characters, from 35 characters before the keyword
    assert context == "pour préserver les conditions de vie sur terre choisissez la marque verte et"
    assert len(context) <= 80
    assert get_keyword_context(ad_text, "absent", total_length=80) is None
    # too short: the keyword and a few words
    assert get_keyword_context("la conditions de vie sur terre", "conditions de vie sur terre") is None


def test_normalize_context():
    assert normalize_context("Par l 'extérieur, Isolation") == normalize_context("par l' extérieur isolation")


def segment(occurrence_id, start_ms, srt_words, keywords, ad_id="ad"):
    return {
        "occurrence_id": occurrence_id,
        "ad_id": ad_id,
        "start_ms": start_ms,
        "end_ms": start_ms + 30000,
        "keyword_id": f"segment_{occurrence_id}",
        "channel_title": "Channel",
        "srt": [{"cts_in_ms": start_ms + 1000 * i, "text": word} for i, word in enumerate(srt_words)],
        "keywords_with_timestamp": keywords,
    }


def test_get_ad_stop_word_candidates():
    keyword = [{"keyword": "conditions de vie sur terre", "timestamp": 3000}]
    keyword_2 = [{"keyword": "conditions de vie sur terre", "timestamp": 1_003_000}]
    segments = [
        segment("occ_1", 0, ad_words, keyword),
        # the same ad, another spelling of the transcription: the same candidate
        segment("occ_2", 1_000_000, [w.capitalize() if i == 0 else w for i, w in enumerate(ad_words)], keyword_2),
        # the same occurrence in a second segment: counted once
        segment("occ_2", 1_000_000, ad_words, keyword_2),
        # a keyword after the ad: ignored
        segment("occ_3", 2_000_000, ad_words, [{"keyword": "conditions de vie sur terre", "timestamp": 2_040_000}]),
    ]
    candidates = get_ad_stop_word_candidates(segments, total_length=80, min_repetition=2)
    assert len(candidates) == 1
    assert candidates[0]["count"] == 2
    assert candidates[0]["keyword"] == "conditions de vie sur terre"
    assert candidates[0]["context"] == "pour préserver les conditions de vie sur terre choisissez la marque verte et"
    assert candidates[0]["id"] == get_consistent_hash(candidates[0]["context"])
    assert get_ad_stop_word_candidates(segments, total_length=80, min_repetition=3) == []


@pytest.fixture()
def ad_tables(monkeypatch):
    drop_tables()
    create_tables()
    engine = connect_to_db()
    with engine.begin() as connection:
        connection.execute(text("CREATE SCHEMA IF NOT EXISTS advertising"))
    AdvertisingBase.metadata.create_all(engine, checkfirst=True)
    session = get_db_session(engine)
    session.query(Ad_Occurrence).filter(Ad_Occurrence.channel_name == channel).delete()
    session.query(Ad).filter(Ad.id == "ad_stop_word_spot").delete()
    session.add(Ad(id="ad_stop_word_spot", first_detection_date=pd.Timestamp("2024-01-26").to_pydatetime(),
                   duration_sec=30, chunks=[], fragment_type="AD"))
    session.commit()
    yield session, engine
    session.query(Ad_Occurrence).filter(Ad_Occurrence.channel_name == channel).delete()
    session.query(Ad).filter(Ad.id == "ad_stop_word_spot").delete()
    session.commit()
    session.close()


def save_broadcast(session, engine, number, start_utc):
    """A broadcast of the ad at start_utc (UTC) and its keyword segment, with a program word just before."""
    start = pd.Timestamp(start_utc, tz="UTC")
    start_ms = int(start.timestamp() * 1000)
    srt = [{"duration_ms": 34, "cts_in_ms": start_ms - 5000, "text": program_word}] + [
        {"duration_ms": 34, "cts_in_ms": start_ms + 1000 * i, "text": word} for i, word in enumerate(ad_words)
    ]
    plaintext = " ".join(word["text"] for word in srt)
    result = get_themes_keywords_duration(plaintext, srt, start.tz_convert("Europe/Paris"))
    assert "conditions de vie sur terre" in [k["keyword"] for k in result[1]]
    row = {
        "id": f"ad_stop_word_segment_{number}",
        "start": start.tz_convert("Europe/Paris"),
        "plaintext": plaintext,
        "srt": srt,
        "theme": result[0],
        "keywords_with_timestamp": result[1],
        "number_of_keywords": result[2],
        "channel_name": channel,
        "channel_radio": False,
        "channel_program": "program",
        "channel_program_type": "program_type",
        "channel_title": "Channel",
        "country": "france",
    }
    assert save_to_pg(pd.DataFrame([row]), keywords_table, engine) == 1
    session.add(Ad_Occurrence(id=f"ad_stop_word_occ_{number}", occurrence_date=start.tz_localize(None).to_pydatetime(),
                              channel_name=channel, ad_id="ad_stop_word_spot"))
    session.commit()


def test_generate_ad_stop_words(ad_tables, monkeypatch):
    session, engine = ad_tables
    save_broadcast(session, engine, 1, "2024-01-26 12:00:00")
    save_broadcast(session, engine, 2, "2024-01-26 18:00:00")
    to_date = pd.Timestamp("2024-01-28").to_pydatetime()

    # off by default: the historical method does not use the ads
    monkeypatch.delenv("AD_STOP_WORDS", raising=False)
    assert generate_ad_stop_words(session, duration=7, to_date=to_date) == 0
    assert session.query(Stop_Word).filter(Stop_Word.source == "ad_detection").count() == 0

    monkeypatch.setenv("AD_STOP_WORDS", "true")

    # "préserver", "conditions de vie sur terre" and "terre" are keywords of the ad: the context of
    # "conditions de vie sur terre" is the one of "préserver" (same words), "terre" has its own
    assert generate_ad_stop_words(session, duration=7, to_date=to_date) == 2
    stop_words = session.query(Stop_Word).filter(Stop_Word.source == "ad_detection").order_by(Stop_Word.context).all()
    assert [s.context for s in stop_words] == [
        "les conditions de vie sur terre choisissez la marque verte et",
        "pour préserver les conditions de vie sur terre choisissez la marque verte et",
    ]
    for stop_word in stop_words:
        assert program_word not in stop_word.context
        # used by the next import without a review
        assert stop_word.validated is True
        assert stop_word.ad_id == "ad_stop_word_spot"
        assert stop_word.count == 2

    # refused by hand: a new run leaves it refused
    stop_words[0].validated = False
    session.commit()
    assert generate_ad_stop_words(session, duration=7, to_date=to_date) == 0
    session.expire_all()
    assert session.query(Stop_Word).filter(Stop_Word.validated.is_(False)).count() == 1

    # AD_STOP_WORD_VALIDATED=false: saved for a review
    session.query(Stop_Word).delete()
    session.commit()
    monkeypatch.setenv("AD_STOP_WORD_VALIDATED", "false")
    assert generate_ad_stop_words(session, duration=7, to_date=to_date) == 2
    assert session.query(Stop_Word).filter(Stop_Word.validated.is_(False)).count() == 2

    # one broadcast is not enough
    session.query(Stop_Word).delete()
    session.commit()
    assert save_ad_stop_word_candidates(session, []) == 0
    assert generate_ad_stop_words(session, duration=1, to_date=pd.Timestamp("2024-01-26 15:00").to_pydatetime()) == 0
