import logging

import pandas as pd
import pytest
from sqlalchemy import text

from postgres.insert_data import save_to_pg
from postgres.schemas.advertising.base import AdvertisingBase
from postgres.schemas.advertising.models import Ad, Ad_Occurrence
from postgres.schemas.models import (
    connect_to_db,
    create_tables,
    drop_tables,
    get_db_session,
    get_keyword,
    keywords_table,
)
from quotaclimat.data_processing.mediatree.ad_correction import (
    correct_keywords_with_ads,
    get_ad_windows,
    merge_ad_windows,
)
from quotaclimat.data_processing.mediatree.detect_keywords import (
    get_themes_keywords_duration,
    is_during_an_ad,
    keywords_outside_ads,
)

logging.getLogger().setLevel(logging.INFO)

start = pd.to_datetime("2024-01-26 12:18:43", utc=True).tz_convert("Europe/Paris")
start_ms = int(start.timestamp() * 1000)
# UTC without time zone, like advertising.ad_occurrence.occurrence_date
start_utc = start.tz_convert("UTC").tz_localize(None).to_pydatetime()
channel = "ad_correction_channel"

plaintext = "habitabilité de la planète conditions de vie sur terre"
srt = [
    {"duration_ms": 34, "cts_in_ms": start_ms + 6, "text": "habitabilité"},
    {"duration_ms": 34, "cts_in_ms": start_ms + 10, "text": "de"},
    {"duration_ms": 34, "cts_in_ms": start_ms + 11, "text": "la"},
    {"duration_ms": 34, "cts_in_ms": start_ms + 12, "text": "planète"},
    {"duration_ms": 34, "cts_in_ms": start_ms + 15000, "text": "conditions"},
    {"duration_ms": 34, "cts_in_ms": start_ms + 15010, "text": "de"},
    {"duration_ms": 34, "cts_in_ms": start_ms + 15015, "text": "vie"},
    {"duration_ms": 34, "cts_in_ms": start_ms + 15020, "text": "sur"},
    {"duration_ms": 34, "cts_in_ms": start_ms + 15025, "text": "terre"},
]

# names of the values returned by get_themes_keywords_duration (see filter_and_tag_by_theme)
RESULT_COLUMNS = [
    "theme", "keywords_with_timestamp", "number_of_keywords",
    "number_of_changement_climatique_constat", "number_of_changement_climatique_causes_directes",
    "number_of_changement_climatique_consequences", "number_of_attenuation_climatique_solutions_directes",
    "number_of_adaptation_climatique_solutions_directes", "number_of_ressources", "number_of_ressources_solutions",
    "number_of_biodiversite_concepts_generaux", "number_of_biodiversite_causes_directes",
    "number_of_biodiversite_consequences", "number_of_biodiversite_solutions_directes",
    "number_of_keywords_climat", "number_of_keywords_biodiversite", "number_of_keywords_ressources",
    "number_of_changement_climatique_constat_no_hrfp", "number_of_changement_climatique_causes_no_hrfp",
    "number_of_changement_climatique_consequences_no_hrfp", "number_of_attenuation_climatique_solutions_no_hrfp",
    "number_of_adaptation_climatique_solutions_no_hrfp", "number_of_ressources_no_hrfp",
    "number_of_ressources_solutions_no_hrfp", "number_of_biodiversite_concepts_generaux_no_hrfp",
    "number_of_biodiversite_causes_no_hrfp", "number_of_biodiversite_consequences_no_hrfp",
    "number_of_biodiversite_solutions_no_hrfp", "country",
]


def keywords_of(result):
    return sorted(k["keyword"] for k in result[1])


def test_merge_ad_windows():
    assert merge_ad_windows([(30, 40), (0, 10), (5, 20), (20, 25)]) == [(0, 25), (30, 40)]
    assert merge_ad_windows([]) == []


def test_keywords_outside_ads():
    windows = [(100, 200), (300, 400)]
    assert is_during_an_ad(100, windows)
    assert is_during_an_ad(200, windows)
    assert not is_during_an_ad(250, windows)
    assert not is_during_an_ad(50, windows)
    keywords = [
        {"keyword": "a", "timestamp": 150},
        {"keyword": "b", "timestamp": 250},
        # not found in the subtitles: no position, kept
        {"keyword": "c", "timestamp": 0},
    ]
    assert [k["keyword"] for k in keywords_outside_ads(keywords, windows)] == ["b", "c"]


def test_get_themes_keywords_duration_without_the_ads():
    without_ads = get_themes_keywords_duration(plaintext, srt, start)
    assert keywords_of(without_ads) == ["conditions de vie sur terre", "habitabilité de la planète"]

    # an ad from 10 s to 20 s: "conditions de vie sur terre" (15 s) is left out
    result = get_themes_keywords_duration(plaintext, srt, start, ad_windows=[(start_ms + 10000, start_ms + 20000)])
    assert keywords_of(result) == ["habitabilité de la planète"]

    # every keyword during an ad: no theme, the segment is not kept
    result = get_themes_keywords_duration(plaintext, srt, start, ad_windows=[(start_ms, start_ms + 20000)])
    assert result[0] is None


@pytest.fixture()
def ad_tables(monkeypatch):
    monkeypatch.setenv("AD_CORRECTION_START_DATE", "2024-01-01")
    drop_tables()
    create_tables()
    engine = connect_to_db()
    with engine.begin() as connection:
        connection.execute(text("CREATE SCHEMA IF NOT EXISTS advertising"))
    AdvertisingBase.metadata.create_all(engine, checkfirst=True)
    session = get_db_session(engine)
    session.query(Ad_Occurrence).filter(Ad_Occurrence.channel_name == channel).delete()
    session.query(Ad).filter(Ad.id.like("ad_correction_%")).delete(synchronize_session=False)
    session.add_all([
        Ad(id="ad_correction_spot", first_detection_date=start_utc, duration_sec=10, chunks=[], fragment_type="AD"),
        Ad(id="ad_correction_other", first_detection_date=start_utc, duration_sec=10, chunks=[], fragment_type="OTHER"),
    ])
    session.commit()

    result = get_themes_keywords_duration(plaintext, srt, start)
    row = dict(zip(RESULT_COLUMNS, result))
    row.update({
        "id": "ad_correction_segment",
        "start": start,
        "plaintext": plaintext,
        "srt": srt,
        "channel_name": channel,
        "channel_radio": False,
        "channel_program": "program",
        "channel_program_type": "program_type",
        "channel_title": "Channel",
        "country": "france",
    })
    assert save_to_pg(pd.DataFrame([row]), keywords_table, engine) == 1
    yield session
    session.query(Ad_Occurrence).filter(Ad_Occurrence.channel_name == channel).delete()
    session.query(Ad).filter(Ad.id.like("ad_correction_%")).delete(synchronize_session=False)
    session.commit()
    session.close()


def add_occurrence(session, occurrence_id, ad_id, seconds_after_start):
    session.add(Ad_Occurrence(
        id=occurrence_id,
        occurrence_date=start_utc + pd.Timedelta(seconds=seconds_after_start),
        channel_name=channel,
        ad_id=ad_id,
    ))
    session.commit()


def test_correct_keywords_with_ads(ad_tables):
    session = ad_tables
    # an OTHER fragment over "habitabilité de la planète": not an ad, ignored
    add_occurrence(session, "ad_correction_occ_other", "ad_correction_other", -1)
    assert correct_keywords_with_ads(session) == 0

    # a spot from 10 s to 20 s over "conditions de vie sur terre"
    add_occurrence(session, "ad_correction_occ_spot", "ad_correction_spot", 10)
    windows = get_ad_windows(session, start=start_utc, end=start_utc, channel_name=channel)
    assert windows == {channel: [(start_ms + 10000, start_ms + 20000)]}

    assert correct_keywords_with_ads(session) == 1
    keyword = get_keyword("ad_correction_segment", session)
    assert sorted(k["keyword"] for k in keyword.keywords_with_timestamp) == ["habitabilité de la planète"]
    # corrected: no longer selected
    assert correct_keywords_with_ads(session) == 0

    # the same spot over "habitabilité de la planète": no keyword left, the segment is deleted
    add_occurrence(session, "ad_correction_occ_spot_2", "ad_correction_spot", -1)
    assert correct_keywords_with_ads(session) == 1
    session.expire_all()
    assert get_keyword("ad_correction_segment", session) is None


def test_get_ad_windows_before_start_date(ad_tables, monkeypatch):
    session = ad_tables
    add_occurrence(session, "ad_correction_occ_spot", "ad_correction_spot", 10)
    monkeypatch.setenv("AD_CORRECTION_START_DATE", "2026-01-01")
    assert get_ad_windows(session, start=start_utc, end=start_utc, channel_name=channel) == {}
    monkeypatch.setenv("KEYWORDS_AD_FILTER", "false")
    monkeypatch.setenv("AD_CORRECTION_START_DATE", "2024-01-01")
    assert get_ad_windows(session, start=start_utc, end=start_utc, channel_name=channel) == {}
