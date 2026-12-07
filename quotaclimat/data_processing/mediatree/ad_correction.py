"""Correction of the keywords with the ads detected by the advertising pipeline (quotaclimat/data_ingestion/advertising).

The stop words remove the ads from the text before the keywords are detected, but they miss part of them (see
my_dbt_project/models/advertising/ad_keyword_overlap.sql). The ad detection finds the ads by their sound, about a
week after their broadcast (weekly runs), and the classification gives their content type later (run by hand).
As soon as an ad is classified, the keywords said during its broadcasts are removed from public.keywords:

- the import (api_import.py) and the update (update_pg_keywords.py) leave out the keywords said during the
  classified ads already known (KEYWORDS_AD_FILTER, default true);
- the correction (AD_CORRECTION=true, run each night after the catchup import) recomputes the segments with a
  keyword said during a classified ad, the ones imported before the ad was known. A segment left without keyword
  is deleted. Once corrected, a segment is no longer selected: each run only recomputes what is new.

Same ads as the airtime removed from the denominator of the shares (dbt models ad_airtime_intervals,
ad_airtime_program_day): non-deleted occurrences of the non-deleted ads
whose content type is in AD_CORRECTION_CONTENT_TYPES, from AD_CORRECTION_START_DATE.
"""

import logging
import os
from datetime import date, datetime
from typing import Dict, List, Optional, Tuple, Union

import pandas as pd

from sqlalchemy import text
from sqlalchemy.orm import Session

from postgres.schemas.models import Keywords
from quotaclimat.data_processing.mediatree.detect_keywords import get_themes_keywords_duration
from quotaclimat.data_processing.mediatree.i8n.country import (
    FRANCE,
    CountryMediaTree,
    get_channel_title_for_name,
)

DEFAULT_CONTENT_TYPES = "AD,SPONSORSHIP,CHANNEL_PROMO,BUMPER"
DEFAULT_START_DATE = "2026-01-01"
# time zone of advertising.ad_occurrence.occurrence_date (timestamp without time zone, see the dbt var
# ad_occurrence_timezone)
DEFAULT_OCCURRENCE_TIMEZONE = "UTC"

AdWindows = Dict[str, List[Tuple[int, int]]]


def to_naive_datetime(value: Union[str, date, datetime, pd.Timestamp]) -> datetime:
    """A day or a time (string, date, datetime, pandas Timestamp) as a datetime without time zone."""
    return pd.Timestamp(value).to_pydatetime().replace(tzinfo=None)


def get_content_types() -> List[str]:
    value = os.environ.get("AD_CORRECTION_CONTENT_TYPES", DEFAULT_CONTENT_TYPES)
    return [content_type.strip() for content_type in value.split(",") if content_type.strip()]


def get_start_date() -> date:
    return date.fromisoformat(os.environ.get("AD_CORRECTION_START_DATE", DEFAULT_START_DATE))


def is_ad_filter_enabled() -> bool:
    return os.environ.get("KEYWORDS_AD_FILTER", "true") == "true"


def merge_ad_windows(windows: List[Tuple[int, int]]) -> List[Tuple[int, int]]:
    """Sorted, disjoint windows: overlapping ads (or ads of a tunnel touching each other) become one window."""
    merged: List[Tuple[int, int]] = []
    for start_ms, end_ms in sorted(windows):
        if merged and start_ms <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(merged[-1][1], end_ms))
        else:
            merged.append((start_ms, end_ms))
    return merged


def has_advertising_tables(session: Session) -> bool:
    # the databases of the other perimeters (extended perimeter, Corlab) have no advertising schema
    return session.execute(text("SELECT to_regclass('advertising.ad_occurrence') IS NOT NULL")).scalar()


def get_ad_windows(
    session: Session,
    start: datetime,
    end: Optional[datetime] = None,
    channel_name: Optional[str] = None,
    country: CountryMediaTree = FRANCE,
) -> AdWindows:
    """(start_ms, end_ms) of the classified ads broadcast between start and end (epoch in milliseconds, like the
    timestamps of the keywords), by channel, merged. Empty for the countries without ad detection, when the
    database has no advertising tables or before AD_CORRECTION_START_DATE."""
    if country != FRANCE or not is_ad_filter_enabled() or not has_advertising_tables(session):
        return {}
    floor = datetime.combine(get_start_date(), datetime.min.time())
    start = max(to_naive_datetime(start), floor)
    if end is not None and to_naive_datetime(end) < floor - pd.Timedelta(days=1):
        return {}
    timezone = os.environ.get("AD_OCCURRENCE_TIMEZONE", DEFAULT_OCCURRENCE_TIMEZONE)
    query = """
        SELECT
            o.channel_name,
            (EXTRACT(EPOCH FROM o.occurrence_date AT TIME ZONE :timezone) * 1000)::bigint AS start_ms,
            ((EXTRACT(EPOCH FROM o.occurrence_date AT TIME ZONE :timezone) + a.duration_sec) * 1000)::bigint AS end_ms
        FROM advertising.ad_occurrence o
        JOIN advertising.ad a ON a.id = o.ad_id
        WHERE o.deleted_at IS NULL
          AND a.deleted_at IS NULL
          AND a.fragment_type = ANY(:content_types)
          -- an ad of the day before can end after midnight
          AND o.occurrence_date >= CAST(:start AS timestamp) - interval '1 day'
    """
    params = {"timezone": timezone, "content_types": get_content_types(), "start": start}
    if end is not None:
        query += " AND o.occurrence_date < CAST(:end AS timestamp) + interval '1 day'"
        params["end"] = to_naive_datetime(end)
    if channel_name:
        query += " AND o.channel_name = :channel_name"
        params["channel_name"] = channel_name

    windows: Dict[str, List[Tuple[int, int]]] = {}
    for channel, start_ms, end_ms in session.execute(text(query), params):
        windows.setdefault(channel, []).append((start_ms, end_ms))
    merged = {channel: merge_ad_windows(channel_windows) for channel, channel_windows in windows.items()}
    logging.info(f"Ads to leave out of the keywords: {sum(len(w) for w in merged.values())} windows on {len(merged)} channels")
    return merged


def get_keywords_ids_said_during_ads(session: Session, country: CountryMediaTree = FRANCE) -> List[Tuple[str, datetime]]:
    """(id, start) of the segments of public.keywords with at least one keyword said during a classified ad, from
    AD_CORRECTION_START_DATE. Equality join on the channel and the minute, like the dbt model ad_keyword_overlap."""
    timezone = os.environ.get("AD_OCCURRENCE_TIMEZONE", DEFAULT_OCCURRENCE_TIMEZONE)
    query = text("""
        WITH occ AS (
            SELECT
                o.channel_name,
                o.occurrence_date AT TIME ZONE :timezone AS start_date,
                (o.occurrence_date AT TIME ZONE :timezone) + make_interval(secs => a.duration_sec) AS end_date
            FROM advertising.ad_occurrence o
            JOIN advertising.ad a ON a.id = o.ad_id
            WHERE o.deleted_at IS NULL
              AND a.deleted_at IS NULL
              AND a.fragment_type = ANY(:content_types)
              AND o.occurrence_date >= CAST(:start_date AS timestamp) - interval '1 day'
        ),
        occ_minutes AS (
            SELECT occ.*, m AS minute
            FROM occ
            CROSS JOIN LATERAL generate_series(
                date_trunc('minute', occ.start_date), date_trunc('minute', occ.end_date), interval '1 minute'
            ) m
        ),
        mentions AS (
            SELECT
                k.id,
                k.start,
                k.channel_name,
                to_timestamp((e.value ->> 'timestamp')::bigint / 1000.0) AS keyword_date
            FROM public.keywords k
            CROSS JOIN LATERAL json_array_elements(k.keywords_with_timestamp::json) AS e(value)
            WHERE k.country = :country
              AND k.start >= CAST(:start_date AS timestamp)
              AND k.channel_name IN (SELECT DISTINCT channel_name FROM occ)
              AND (e.value ->> 'timestamp')::bigint > 0
        )
        SELECT DISTINCT mentions.id, mentions.start
        FROM mentions
        JOIN occ_minutes om
          ON om.channel_name = mentions.channel_name
         AND om.minute = date_trunc('minute', mentions.keyword_date)
        WHERE mentions.keyword_date BETWEEN om.start_date AND om.end_date
        ORDER BY mentions.start, mentions.id
    """)
    rows = session.execute(
        query,
        {
            "timezone": timezone,
            "content_types": get_content_types(),
            "start_date": get_start_date(),
            "country": country.name,
        },
    ).fetchall()
    return [(row[0], row[1]) for row in rows]


def correct_keywords_with_ads(session: Session, country: CountryMediaTree = FRANCE, batch_size: int = 1000) -> int:
    """Recomputes the segments with a keyword said during a classified ad, without the keywords said during the
    ads (and with all the stop words, as the import). Returns the number of segments recomputed."""
    # imported here: update_pg_keywords imports the stop words module, which reads the Mediatree configuration
    from quotaclimat.data_processing.mediatree.stop_word.main import get_stop_words
    from quotaclimat.data_processing.mediatree.update_pg_keywords import update_keyword_row

    if country != FRANCE or not has_advertising_tables(session):
        logging.warning(f"No ad detection for {country.name} in this database, nothing to correct")
        return 0

    segments = get_keywords_ids_said_during_ads(session, country=country)
    if len(segments) == 0:
        logging.info("No keyword said during a classified ad, nothing to correct")
        return 0
    logging.info(f"{len(segments)} segments with a keyword said during a classified ad")

    windows = get_ad_windows(session, start=segments[0][1], end=segments[-1][1], country=country)
    stop_words = get_stop_words(session, validated_only=True, country=country)

    corrected = 0
    for batch_start in range(0, len(segments), batch_size):
        batch = segments[batch_start:batch_start + batch_size]
        ids = [segment_id for segment_id, _ in batch]
        rows = session.query(
            Keywords.id,
            Keywords.plaintext,
            Keywords.srt,
            Keywords.start,
            Keywords.channel_name,
            Keywords.channel_title,
        ).filter(
            Keywords.id.in_(ids),
            # partition pruning: keywords is partitioned by start
            Keywords.start >= batch[0][1],
            Keywords.start <= batch[-1][1],
        ).all()
        for keyword_id, plaintext, srt, start, channel_name, channel_title in rows:
            if channel_title is None:
                channel_title = get_channel_title_for_name(channel_name)
            result = get_themes_keywords_duration(
                plaintext, srt, start, stop_words=stop_words, country=country, ad_windows=windows.get(channel_name)
            )
            # same order as the update (update_pg_keywords.update_keywords); themes None: the row is deleted
            update_keyword_row(session, keyword_id, result[2], result[1], result[0], *result[3:14], channel_title, *result[14:28])
            corrected += 1
        session.commit()
        logging.info(f"Corrected {corrected} out of {len(segments)} segments")
    return corrected
