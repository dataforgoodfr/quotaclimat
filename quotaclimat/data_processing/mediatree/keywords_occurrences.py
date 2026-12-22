"""keywords_occurrences: one row per occurrence of a keyword in the raw transcript of a segment.

Written next to keywords by the import (api_import.get_and_save_s3_data_to_pg), read by dbt for the provisional
calculation (occurrences outside the stop words) and the nominal one (every occurrence, those said during a
classified ad left out). keywords and its historical counts are not changed.

Environment variables:
- KEYWORDS_OCCURRENCES=true: the import also writes the occurrences (off by default).
- OCCURRENCES_ONLY=true: the import writes only the occurrences, keywords and time_monitored untouched: catch-up of
  the past days from S3 (START_DATE, NUMBER_OF_PREVIOUS_DAYS, CHANNEL), without rewriting keywords with today's stop
  words.
- UPDATE_OCCURRENCES_STOP_WORDS=true (with UPDATE=true): recomputes is_in_stop_word of the saved occurrences from their
  context with the current stop words (START_DATE_UPDATE, END_DATE, CHANNEL), after the stop word job. No row deleted.
"""

import logging
import os
from datetime import datetime, timedelta
from typing import List, Optional

import pandas
from sqlalchemy import text
from sqlalchemy.orm import Session

from postgres.schemas.models import Keywords_Occurrences, keywords_occurrences_table
from quotaclimat.data_ingestion.scrap_sitemap import get_consistent_hash
from quotaclimat.data_processing.mediatree.channel_program import (
    update_programs_and_filter_out_of_scope_programs_from_df,
)
from quotaclimat.data_processing.mediatree.detect_keywords import (
    add_primary_key,
    get_keyword_occurrences,
    is_occurrence_in_stop_word,
)
from quotaclimat.data_processing.mediatree.i8n.country import FRANCE, CountryMediaTree

OCCURRENCE_COLUMNS = [
    "id",
    "segment_id",
    "segment_start",
    "channel_name",
    "channel_title",
    "channel_program",
    "channel_program_type",
    "program_metadata_id",
    "country",
    "keyword",
    "theme",
    "category",
    "timestamp_ms",
    "is_timestamp_estimated",
    "char_start",
    "matched_text",
    "context",
    "context_keyword_start",
    "is_in_stop_word",
]


def is_keywords_occurrences_enabled() -> bool:
    return os.environ.get("KEYWORDS_OCCURRENCES", "false") == "true" or is_occurrences_only()


def is_occurrences_only() -> bool:
    return os.environ.get("OCCURRENCES_ONLY", "false") == "true"


def to_pandas(df) -> pandas.DataFrame:
    """modin to pandas: the occurrences are exploded and saved with plain pandas"""
    if isinstance(df, pandas.DataFrame):
        return df
    return df._to_pandas()


def get_occurrence_id(row) -> str:
    return get_consistent_hash(f"{row['segment_id']}:{row['segment_start']}:{row['char_start']}:{row['theme']}:{row['keyword']}")


def get_occurrences_df(df, stop_words: List[str], df_programs=None, country: CountryMediaTree = FRANCE) -> Optional[pandas.DataFrame]:
    """Occurrences of the segments of df (raw rows read from S3: plaintext, srt, start, channel_name...), every
    segment and not only the ones kept by keywords. stop_words: every validated stop word, ad_detection included.
    Segments outside the program grid are left out, as for keywords. None when there is no occurrence."""
    if df is None or len(df) == 0 or country.language != "french":
        return None

    segments = df[["plaintext", "srt", "start", "channel_name", "channel_title"]].copy()
    # the files of S3 written before api_to_s3 normalised it (summer 2026) name Sud Radio "sudradio": the name of
    # keywords and of the program grid is "sud-radio", else the segment ids differ and no program day is found by dbt
    segments["channel_name"] = segments["channel_name"].apply(lambda name: "sud-radio" if name == "sudradio" else name)
    segments["occurrences"] = segments[["plaintext", "srt", "start"]].apply(
        lambda row: get_keyword_occurrences(*row, stop_words=stop_words, country=country),
        axis=1,
        result_type="reduce",
    )
    segments = to_pandas(segments.drop(columns=["plaintext", "srt"]))
    segments = segments[segments["occurrences"].apply(lambda occurrences: len(occurrences) > 0)].copy()
    if segments.empty:
        return None

    # segments is plain pandas here: a modin program grid (get_programs) would make every row of the mapping a
    # distributed query on Ray (about 0.2 s a row, 10 times the whole detection in production)
    if df_programs is not None:
        df_programs = to_pandas(df_programs)
    segments = update_programs_and_filter_out_of_scope_programs_from_df(segments, df_programs=df_programs)
    if segments.empty:
        return None
    if "program_metadata_id" not in segments.columns:
        segments["program_metadata_id"] = None
    for column in ["channel_program", "channel_program_type"]:
        if column not in segments.columns:
            segments[column] = None
    # same id as keywords (hash of start and channel_name), add_primary_key converts a Paris start to UTC
    segments["segment_id"] = segments.apply(lambda row: add_primary_key(row.copy()), axis=1)
    segments["segment_start"] = segments["start"]
    segments["country"] = country.name

    occurrences = segments.explode("occurrences", ignore_index=True)
    details = pandas.DataFrame(occurrences["occurrences"].tolist(), index=occurrences.index)
    occurrences = pandas.concat([occurrences.drop(columns=["occurrences", "start"]), details], axis=1)
    occurrences["id"] = occurrences.apply(get_occurrence_id, axis=1)
    occurrences = occurrences.drop_duplicates(subset=["id"], keep="last")
    logging.info(f"{len(occurrences)} keyword occurrences in {len(segments)} segments")
    return occurrences[OCCURRENCE_COLUMNS]


def save_occurrences(occurrences: pandas.DataFrame, conn) -> int:
    """Replaces the occurrences of the segments of occurrences: a segment processed again (new dictionary, new
    detection) keeps no stale occurrence."""
    if occurrences is None or occurrences.empty:
        return 0
    segments = occurrences[["segment_id", "segment_start"]].drop_duplicates()
    occurrences = occurrences.copy()
    occurrences["updated_at"] = datetime.now()
    with conn.begin() as connection:
        connection.execute(
            text(
                f"DELETE FROM {keywords_occurrences_table} "
                "WHERE segment_start BETWEEN :min_start AND :max_start AND segment_id = ANY(:segment_ids)"
            ),
            {
                "min_start": segments["segment_start"].min(),
                "max_start": segments["segment_start"].max(),
                "segment_ids": segments["segment_id"].tolist(),
            },
        )
        occurrences.to_sql(keywords_occurrences_table, con=connection, if_exists="append", index=False, chunksize=1000)
    logging.info(f"Saved {len(occurrences)} keyword occurrences of {len(segments)} segments")
    return len(occurrences)


def update_occurrences_stop_word_flag(session: Session, stop_words: List[str], start_date, end_date,
                                      channel: str = "", country: CountryMediaTree = FRANCE) -> int:
    """Recomputes is_in_stop_word of the occurrences from start_date to end_date (included, day by day) from their
    context, with the current stop words (every source). Returns the number of rows changed."""
    start_day = pandas.Timestamp(start_date).date()
    end_day = pandas.Timestamp(end_date).date()
    total_changed = 0
    day = start_day
    while day <= end_day:
        query = (
            session.query(
                Keywords_Occurrences.id,
                Keywords_Occurrences.context,
                Keywords_Occurrences.context_keyword_start,
                Keywords_Occurrences.matched_text,
                Keywords_Occurrences.is_in_stop_word,
            )
            .filter(Keywords_Occurrences.segment_start >= datetime.combine(day, datetime.min.time()))
            .filter(Keywords_Occurrences.segment_start < datetime.combine(day + timedelta(days=1), datetime.min.time()))
            .filter(Keywords_Occurrences.country == country.name)
        )
        if channel:
            query = query.filter(Keywords_Occurrences.channel_name == channel)
        changed = []
        for occurrence_id, context, keyword_start, matched_text, is_in_stop_word in query.all():
            new_flag = is_occurrence_in_stop_word(context, keyword_start, keyword_start + len(matched_text), stop_words)
            if new_flag != is_in_stop_word:
                changed.append({"occurrence_id": occurrence_id, "flag": new_flag})
        if changed:
            session.execute(
                text(
                    f"UPDATE {keywords_occurrences_table} SET is_in_stop_word = :flag, "
                    "updated_at = now() at time zone 'utc' WHERE id = :occurrence_id"
                ),
                changed,
            )
            session.commit()
        logging.info(f"is_in_stop_word: {len(changed)} occurrences changed on {day}")
        total_changed += len(changed)
        day += timedelta(days=1)
    return total_changed
