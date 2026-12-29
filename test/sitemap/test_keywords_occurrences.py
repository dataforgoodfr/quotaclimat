import os
from datetime import datetime, timezone

import modin.pandas as modin_pd
import pandas
import pytest
from sqlalchemy import text

from postgres.schemas.models import (
    Keywords_Occurrences,
    Stop_Word,
    connect_to_db,
    create_tables,
    get_db_session,
)
from quotaclimat.data_processing.mediatree.channel_program import get_programs
from quotaclimat.data_processing.mediatree.detect_keywords import (
    get_keyword_occurrences,
    get_srt_word_offsets,
    get_stop_word_matcher,
    get_stopword_pattern,
    is_occurrence_in_stop_word,
)
from quotaclimat.data_processing.mediatree.i8n.country import BELGIUM_FLANDERS, FRANCE
from quotaclimat.data_processing.mediatree.keywords_occurrences import (
    get_occurrences_df,
    is_keywords_occurrences_enabled,
    save_occurrences,
    update_occurrences_stop_word_flag,
)
from quotaclimat.data_processing.mediatree.stop_word.main import get_stop_words

start = datetime(2026, 3, 2, 10, 0, tzinfo=timezone.utc)
start_ms = int(start.timestamp() * 1000)


def srt_of(plaintext: str, step_ms: int = 1000):
    return [{"text": word, "cts_in_ms": start_ms + i * step_ms, "duration_ms": 30} for i, word in enumerate(plaintext.split())]


def test_every_repetition_is_an_occurrence_with_its_own_timestamp():
    plaintext = "le réchauffement climatique avance " + "bla " * 40 + "le réchauffement climatique encore"
    occurrences = get_keyword_occurrences(plaintext, srt_of(plaintext), start)
    rechauffement = [o for o in occurrences if o["keyword"] == "réchauffement climatique"]
    assert len(rechauffement) == 2
    # the first word of each occurrence: "réchauffement" is the 2nd word, then the 46th
    assert [o["timestamp_ms"] for o in rechauffement] == [start_ms + 1000, start_ms + 45 * 1000]
    assert not any(o["is_timestamp_estimated"] for o in rechauffement)


def test_occurrence_inside_a_stop_word_is_flagged_not_removed():
    plaintext = "gaz de bordeaux pour la transition énergétique de votre maison et ici le réchauffement climatique"
    stop_words = ["Gaz de Bordeaux, pour la transition énergétique"]
    occurrences = get_keyword_occurrences(plaintext, srt_of(plaintext), start, stop_words=stop_words)
    flags = {o["keyword"]: o["is_in_stop_word"] for o in occurrences}
    assert flags["transition énergétique"] is True
    assert flags["réchauffement climatique"] is False


def test_keyword_contained_in_a_longer_one_is_dropped():
    plaintext = "les énergies renouvelables se développent"
    keywords = {o["keyword"] for o in get_keyword_occurrences(plaintext, srt_of(plaintext), start)}
    assert "énergie renouvelable" in keywords
    assert "énergie" not in keywords


def test_unk_words_and_missing_subtitles():
    plaintext = "<unk> <unk> le réchauffement climatique"
    offsets = get_srt_word_offsets("le réchauffement climatique", srt_of(plaintext))
    assert offsets[0] == (0, start_ms + 2000)
    occurrence = [o for o in get_keyword_occurrences(plaintext, srt_of(plaintext), start) if o["keyword"] == "réchauffement climatique"][0]
    assert occurrence["timestamp_ms"] == start_ms + 3000
    assert occurrence["matched_text"] == "réchauffement climatique"

    # no subtitle: timestamp from the position in the text, flagged as estimated
    occurrence = [o for o in get_keyword_occurrences(plaintext, [], start) if o["keyword"] == "réchauffement climatique"][0]
    assert occurrence["is_timestamp_estimated"] is True
    assert start_ms <= occurrence["timestamp_ms"] < start_ms + 120 * 1000


def test_other_languages_have_no_occurrence():
    assert get_keyword_occurrences("klimaatverandering", [], start, country=BELGIUM_FLANDERS) == []


def test_flag_recomputed_from_context_only():
    context = "xx gaz de bordeaux pour la transition énergétique yy"
    keyword_start = context.index("transition")
    keyword_end = keyword_start + len("transition énergétique")
    assert is_occurrence_in_stop_word(context, keyword_start, keyword_end, ["gaz de bordeaux pour la transition"])
    assert not is_occurrence_in_stop_word(context, keyword_start, keyword_end, ["gaz de bordeaux pour"])


def is_occurrence_in_stop_word_one_by_one(context, keyword_start, keyword_end, stop_words):
    """The former implementation, each stop word tested in turn: the reference of the matcher."""
    for stop_word in stop_words:
        compiled = get_stopword_pattern(stop_word)
        if compiled is None:
            continue
        longest_word, pattern = compiled
        if longest_word not in context:
            continue
        for match in pattern.finditer(context):
            if match.start() < keyword_end and match.end() > keyword_start:
                return True
    return False


def test_matcher_gives_the_same_flag_as_each_stop_word_in_turn():
    stop_words = [
        "gaz de bordeaux pour la transition",
        "gaz de bordeaux pour",
        "l' isolation de vos combles",
        "la transition, énergétique avec engie",
        "transition",  # same longest word as another stop word
        "...",  # no word: ignored
        "votre chaudière à 1 euro",
    ] + [f"publicité numéro {i} pour la planète" for i in range(2000)]
    contexts = [
        "xx gaz de bordeaux pour la transition énergétique yy",
        "avec l 'isolation de vos combles et la transition énergétique",
        "la transition énergétique avec engie, votre chaudière à 1 euro",
        "publicité numéro 1999 pour la planète et le climat",
        "rien à voir avec le climat",
    ]
    for context in contexts:
        for keyword in ["transition", "climat", "planète", "énergétique"]:
            if keyword not in context:
                continue
            keyword_start = context.index(keyword)
            keyword_end = keyword_start + len(keyword)
            for words in [stop_words, stop_words[:4], [], ["climat"]]:
                assert is_occurrence_in_stop_word(context, keyword_start, keyword_end, words) == \
                    is_occurrence_in_stop_word_one_by_one(context, keyword_start, keyword_end, words), (context, keyword)


def test_matcher_is_rebuilt_for_another_list():
    first = ["gaz de bordeaux"]
    second = ["autre chose"]
    assert get_stop_word_matcher(first) is get_stop_word_matcher(first)
    assert get_stop_word_matcher(second).stop_words is second
    context = "le gaz de bordeaux et la transition"
    assert is_occurrence_in_stop_word(context, 3, 6, first)
    assert not is_occurrence_in_stop_word(context, 3, 6, second)
    first.append("transition")  # a list changed in place is seen through its length
    assert is_occurrence_in_stop_word(context, context.index("transition"), len(context), first)


def test_switch(monkeypatch):
    monkeypatch.delenv("KEYWORDS_OCCURRENCES", raising=False)
    monkeypatch.delenv("OCCURRENCES_ONLY", raising=False)
    assert is_keywords_occurrences_enabled() is False
    monkeypatch.setenv("OCCURRENCES_ONLY", "true")
    assert is_keywords_occurrences_enabled() is True


@pytest.fixture(scope="module")
def occurrences_db():
    conn = connect_to_db()
    create_tables(conn)
    session = get_db_session(conn)
    session.query(Keywords_Occurrences).delete()
    session.commit()
    yield conn, session
    session.query(Keywords_Occurrences).delete()
    session.query(Stop_Word).filter(Stop_Word.id.like("test-occurrences-%")).delete(synchronize_session=False)
    session.commit()


def get_segments():
    # modin, as read_folder_from_s3 returns it
    return modin_pd.DataFrame(pandas.read_parquet("test/s3/one-day-one-channel.parquet"))


def test_occurrences_saved_for_every_segment_and_replaced(occurrences_db):
    conn, session = occurrences_db
    df = get_segments()
    occurrences = get_occurrences_df(df.copy(), stop_words=[], df_programs=get_programs(), country=FRANCE)
    assert occurrences is not None and len(occurrences) > 0
    assert occurrences["id"].is_unique
    saved = save_occurrences(occurrences, conn)
    assert session.query(Keywords_Occurrences).count() == saved == len(occurrences)

    # a segment saved again keeps only its new occurrences
    first_segment = occurrences["segment_id"].iloc[0]
    fewer = occurrences[occurrences["segment_id"] == first_segment].head(1)
    save_occurrences(fewer, conn)
    assert session.query(Keywords_Occurrences).filter(Keywords_Occurrences.segment_id == first_segment).count() == 1
    assert session.query(Keywords_Occurrences).count() == len(occurrences) - (occurrences["segment_id"] == first_segment).sum() + 1


def test_sudradio_of_old_s3_files_is_sud_radio():
    # S3 files of summer 2026 name Sud Radio "sudradio": the occurrences take the name of keywords and of the grid
    df = pandas.read_parquet("test/s3/one-day-one-channel.parquet")
    df["channel_name"] = "sudradio"
    df["channel_title"] = "Sud Radio"
    occurrences = get_occurrences_df(modin_pd.DataFrame(df), stop_words=[], df_programs=get_programs(), country=FRANCE)
    assert occurrences is not None and len(occurrences) > 0
    assert set(occurrences["channel_name"]) == {"sud-radio"}
    # same segment id as the rows of keywords, named "sud-radio"
    renamed = df.assign(channel_name="sud-radio")
    expected = get_occurrences_df(modin_pd.DataFrame(renamed), stop_words=[], df_programs=get_programs(), country=FRANCE)
    assert set(occurrences["segment_id"]) == set(expected["segment_id"])


def test_update_occurrences_stop_word_flag(occurrences_db):
    conn, session = occurrences_db
    # its own occurrences: the test also runs alone (CI job stop_word, -k stop_word)
    occurrences = get_occurrences_df(get_segments(), stop_words=[], df_programs=get_programs(), country=FRANCE)
    save_occurrences(occurrences, conn)
    occurrence = session.query(Keywords_Occurrences).filter(Keywords_Occurrences.is_in_stop_word.is_(False)).first()
    assert occurrence.is_in_stop_word is False
    stop_word = occurrence.context[occurrence.context_keyword_start:occurrence.context_keyword_start + len(occurrence.matched_text)]
    day = occurrence.segment_start.date()
    changed = update_occurrences_stop_word_flag(session, [stop_word], start_date=day, end_date=day)
    assert changed >= 1
    session.refresh(occurrence)
    assert occurrence.is_in_stop_word is True
    # no stop word any more: back to false
    update_occurrences_stop_word_flag(session, [], start_date=day, end_date=day)
    session.refresh(occurrence)
    assert occurrence.is_in_stop_word is False


def test_get_stop_words_without_ad_detection(occurrences_db):
    conn, session = occurrences_db
    session.add(Stop_Word(id="test-occurrences-ad", context="test occurrences ad context", validated=True,
                          country=FRANCE.name, source="ad_detection"))
    session.add(Stop_Word(id="test-occurrences-top", context="test occurrences top context", validated=True,
                          country=FRANCE.name, source=None))
    session.commit()
    all_stop_words = get_stop_words(session, country=FRANCE)
    historical = get_stop_words(session, country=FRANCE, exclude_ad_detection=True)
    assert "test occurrences ad context" in all_stop_words
    assert "test occurrences ad context" not in historical
    assert "test occurrences top context" in historical
