"""Stop words from the ads detected by the advertising pipeline (quotaclimat/data_ingestion/advertising).

The historical stop words (stop_word/main.py) are contexts of the top keywords repeated many times in a week: an ad
is guessed from its repetition. The ad detection knows when the ads were broadcast: the words of the subtitles of
public.keywords said during a classified ad (content types AD_STOP_WORD_CONTENT_TYPES, the dbt var
ad_keyword_content_types) are the text of the ad. Around each keyword of the methodology said in it, the context
(CONTEXT_TOTAL_LENGTH characters, cut inside the ad, so never on the program around it) is a stop word when it was
said in at least AD_STOP_WORD_MIN_REPETITION broadcasts.

Off unless AD_STOP_WORDS=true: the historical method of public.keywords stays free of the ad detection.

They are saved with validated = true (AD_STOP_WORD_VALIDATED, default true: used by the next import without a
review), source 'ad_detection' and their ad. A context already in stop_word is left as it is (insert or do nothing
on its id, the hash of the context): a stop word refused by hand (validated false) stays refused.

The stop words change public.keywords, the keywords of the historical method; the dbt models "hors pub"
(keywords_hors_pub, ad_airtime_intervals) remove the classified ads on top of them. The stop words also work where
the ads are not known: the weeks not classified yet and the channels without ad detection.
"""

import logging
import os
import re
from collections import Counter, defaultdict
from datetime import datetime, timedelta
from typing import Dict, List, Optional

from sqlalchemy import text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import Session

from postgres.schemas.models import Stop_Word
from quotaclimat.data_ingestion.scrap_sitemap import get_consistent_hash
from quotaclimat.data_processing.mediatree.detect_keywords import MEDIATREE_TRANSCRIPTION_PROBLEM
from quotaclimat.data_processing.mediatree.i8n.country import FRANCE, CountryMediaTree

AD_DETECTION_SOURCE = "ad_detection"
# content types of advertising.ad.fragment_type whose occurrences are ads (the dbt var ad_keyword_content_types)
DEFAULT_CONTENT_TYPES = "AD,SPONSORSHIP,CHANNEL_PROMO,BUMPER"
# time zone of advertising.ad_occurrence.occurrence_date (timestamp without time zone, dbt var ad_occurrence_timezone)
DEFAULT_OCCURRENCE_TIMEZONE = "UTC"
# characters kept before the keyword, as the historical stop words (before_context of stop_word/main.py)
BEFORE_CONTEXT = 35
# a context shorter than the keyword + this is too generic
MIN_LENGTH_CONTEXT = 20


def get_content_types() -> List[str]:
    value = os.environ.get("AD_STOP_WORD_CONTENT_TYPES", DEFAULT_CONTENT_TYPES)
    return [content_type.strip() for content_type in value.split(",") if content_type.strip()]


def has_advertising_tables(session: Session) -> bool:
    # the databases of the other perimeters may have no advertising schema
    return session.execute(text("SELECT to_regclass('advertising.ad_occurrence') IS NOT NULL")).scalar()


def is_validated() -> bool:
    # true: the candidates are used by the next import right away; false: they wait for a human review
    return os.environ.get("AD_STOP_WORD_VALIDATED", "true") == "true"


def is_ad_stop_words_enabled() -> bool:
    # off by default: the historical method (public.keywords) must not depend on the ad detection, to stay comparable
    # with the years before. The code is kept for the corrected method, which will read these stop words.
    return os.environ.get("AD_STOP_WORDS", "false") == "true"


def get_min_repetition() -> int:
    return int(os.environ.get("AD_STOP_WORD_MIN_REPETITION", 2))


def normalize_context(context: str) -> str:
    """Key of a context: its words in lower case, as the comparison of the stop words with the text
    (detect_keywords.remove_stopword): two transcription formats of the same words are the same candidate."""
    return " ".join(re.findall(r"\w+", context.lower()))


def get_ad_text(srt: List[dict], start_ms: int, end_ms: int) -> str:
    """Words of the subtitles said between start_ms and end_ms, without the Mediatree transcription problems."""
    words = [
        word.get("text", "")
        for word in srt or []
        if word.get("cts_in_ms") is not None and start_ms <= word["cts_in_ms"] <= end_ms
    ]
    ad_text = " ".join(word.strip() for word in words if word and word.strip())
    return ad_text.replace(MEDIATREE_TRANSCRIPTION_PROBLEM, "").replace(MEDIATREE_TRANSCRIPTION_PROBLEM.strip(), "").strip()


def get_keyword_context(ad_text: str, keyword: str, total_length: int = 80) -> Optional[str]:
    """Context of the keyword in the ad text: from BEFORE_CONTEXT characters before it, total_length characters,
    cut on whole words. None when the keyword is not in the text or the context is too short."""
    position = ad_text.lower().find(keyword.lower())
    if position < 0:
        return None
    start = max(position - BEFORE_CONTEXT, 0)
    end = min(start + total_length, len(ad_text))
    if end < position + len(keyword):
        # a long keyword: the context starts with it
        start, end = position, min(position + max(total_length, len(keyword)), len(ad_text))
    # whole words only: drop a word cut at the start or at the end
    if start > 0 and ad_text[start - 1].isalnum():
        next_space = ad_text.find(" ", start)
        start = next_space + 1 if 0 <= next_space < position else start
    if end < len(ad_text) and ad_text[end].isalnum():
        last_space = ad_text.rfind(" ", position + len(keyword), end)
        end = last_space if last_space > 0 else end
    context = ad_text[start:end].strip()
    if len(context) <= len(keyword) + MIN_LENGTH_CONTEXT:
        return None
    return context


def get_segments_during_ads(
    session: Session, from_date: datetime, to_date: datetime, country: CountryMediaTree = FRANCE
) -> List[dict]:
    """One row per classified ad occurrence broadcast between from_date and to_date and segment of public.keywords
    of its channel around it: the occurrence (epoch in milliseconds, like the subtitles), the subtitles and keywords
    of the segment."""
    timezone = os.environ.get("AD_OCCURRENCE_TIMEZONE", DEFAULT_OCCURRENCE_TIMEZONE)
    query = text("""
        WITH occ AS (
            SELECT
                o.id AS occurrence_id,
                o.ad_id,
                o.channel_name,
                o.occurrence_date AT TIME ZONE :timezone AS start_date,
                (o.occurrence_date AT TIME ZONE :timezone) + make_interval(secs => a.duration_sec) AS end_date
            FROM advertising.ad_occurrence o
            JOIN advertising.ad a ON a.id = o.ad_id
            WHERE o.deleted_at IS NULL
              AND a.deleted_at IS NULL
              AND a.fragment_type = ANY(:content_types)
              AND o.occurrence_date >= CAST(:from_date AS timestamp)
              AND o.occurrence_date < CAST(:to_date AS timestamp)
        )
        SELECT
            occ.occurrence_id,
            occ.ad_id,
            (EXTRACT(EPOCH FROM occ.start_date) * 1000)::bigint AS start_ms,
            (EXTRACT(EPOCH FROM occ.end_date) * 1000)::bigint AS end_ms,
            k.id AS keyword_id,
            k.channel_title,
            k.srt,
            k.keywords_with_timestamp
        FROM occ
        JOIN public.keywords k
          ON k.channel_name = occ.channel_name
         -- segments of 2 minutes: the ones overlapping the occurrence
         AND k.start < occ.end_date
         AND k.start > occ.start_date - interval '3 minutes'
        WHERE k.country = :country
          AND k.start >= CAST(:from_date AS timestamp) - interval '1 day'
          AND k.start < CAST(:to_date AS timestamp) + interval '1 day'
    """)
    rows = session.execute(
        query,
        {
            "timezone": timezone,
            "content_types": get_content_types(),
            "from_date": from_date,
            "to_date": to_date,
            "country": country.name,
        },
    ).mappings()
    return [dict(row) for row in rows]


def get_ad_stop_word_candidates(
    segments: List[dict], total_length: int = 80, min_repetition: int = 2, start_date: datetime = None
) -> List[dict]:
    """Contexts of the keywords said during the ads (see get_segments_during_ads) said in at least min_repetition
    occurrences, one per normalized context (the most frequent spelling)."""
    # normalized context -> occurrences, spellings, ads, keyword, channel, segment
    occurrences: Dict[str, set] = defaultdict(set)
    spellings: Dict[str, Counter] = defaultdict(Counter)
    ads: Dict[str, Counter] = defaultdict(Counter)
    details: Dict[str, dict] = {}
    for segment in segments:
        keywords = [
            k for k in (segment["keywords_with_timestamp"] or [])
            if k.get("timestamp") and segment["start_ms"] <= k["timestamp"] <= segment["end_ms"]
        ]
        if len(keywords) == 0:
            continue
        ad_text = get_ad_text(segment["srt"], segment["start_ms"], segment["end_ms"])
        for keyword in keywords:
            context = get_keyword_context(ad_text, keyword["keyword"], total_length=total_length)
            if context is None:
                continue
            key = normalize_context(context)
            occurrences[key].add(segment["occurrence_id"])
            spellings[key][context] += 1
            ads[key][segment["ad_id"]] += 1
            details.setdefault(key, {
                "keyword": keyword["keyword"],
                "channel_title": segment["channel_title"],
                "keyword_id": segment["keyword_id"],
            })

    candidates = []
    for key, occurrence_ids in occurrences.items():
        if len(occurrence_ids) < min_repetition:
            continue
        context = spellings[key].most_common(1)[0][0]
        candidates.append({
            "id": get_consistent_hash(context),
            "context": context,
            "count": len(occurrence_ids),
            "ad_id": ads[key].most_common(1)[0][0],
            "start_date": start_date,
            **details[key],
        })
    candidates.sort(key=lambda candidate: -candidate["count"])
    return candidates


def save_ad_stop_word_candidates(session: Session, candidates: List[dict], country: CountryMediaTree = FRANCE) -> int:
    """Inserts the stop words (validated: AD_STOP_WORD_VALIDATED); a context already known is left as it is."""
    if len(candidates) == 0:
        return 0
    rows = [
        {**candidate, "validated": is_validated(), "source": AD_DETECTION_SOURCE, "country": country.name}
        for candidate in candidates
    ]
    statement = insert(Stop_Word).values(rows).on_conflict_do_nothing(index_elements=["id"])
    result = session.execute(statement)
    session.commit()
    return result.rowcount


def generate_ad_stop_words(
    session: Session,
    duration: int = 7,
    to_date: datetime = None,
    total_length: int = 80,
    country: CountryMediaTree = FRANCE,
) -> int:
    """Stop word candidates from the classified ads broadcast in the `duration` days before to_date (now by
    default). Returns the number of new candidates."""
    if not is_ad_stop_words_enabled():
        logging.info("AD_STOP_WORDS is not true: no stop word candidate from the ads")
        return 0
    if country != FRANCE or not has_advertising_tables(session):
        logging.info(f"No ad detection for {country.name} in this database: no stop word candidate from the ads")
        return 0
    to_date = (to_date or datetime.utcnow()).replace(tzinfo=None)
    from_date = to_date - timedelta(days=duration)
    segments = get_segments_during_ads(session, from_date, to_date, country=country)
    logging.info(f"{len(segments)} ad occurrences and segments from {from_date} to {to_date}")
    candidates = get_ad_stop_word_candidates(
        segments, total_length=total_length, min_repetition=get_min_repetition(), start_date=to_date
    )
    saved = save_ad_stop_word_candidates(session, candidates, country=country)
    logging.info(f"{len(candidates)} stop words from the ads, {saved} new (validated {is_validated()})")
    return saved
