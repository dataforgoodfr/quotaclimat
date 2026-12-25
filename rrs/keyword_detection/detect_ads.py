"""Advertising texts of a subject, saved in the `ads` table.

Same logic as the stop word job of the main pipeline (quotaclimat/data_processing/mediatree/stop_word/main.py,
docs/stop_words.md), for one RRS subject, on the transcripts read from S3 instead of public.keywords:

1. the keywords of the subject are detected over the window (analyse_keywords.detect_keywords, so the same
   dictionary, lemma matching, weak keywords and high-risk exclusion as the segments);
2. the top keywords of each channel are kept (said in at least MIN_KEYWORD_COUNT segments, TOP_KEYWORDS per
   channel);
3. around each of these keywords, the context is the text from CONTEXT_BEFORE characters before it, cut to
   CONTEXT_LENGTH characters (1-2 letter words cut at the ends are dropped);
4. a context found in at least MIN_REPETITION segments, any channel, is an ad: it is upserted in `ads` with the
   keywords of the subject it contains and the first and last time it was seen.

Not for climate: its segments are imported from the main pipeline, whose stop words already clean them.
A context is compared lower case, without punctuation (the transcription format changed in August 2026).

Usage:
    poetry run python -m rrs.keyword_detection.detect_ads --subject insecurity [--days-prior 30] [--dry-run]

Environment variables: RRS_PG_* (database), BUCKET, BUCKET_SECRET, BUCKET_NAME (S3), SUBJECT, DAYS_PRIOR,
START_DATE, END_DATE, MIN_REPETITION, MIN_KEYWORD_COUNT, TOP_KEYWORDS, CONTEXT_LENGTH (same as the options).
"""

import argparse
import logging
import os
import re
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from typing import Iterable, Optional

import pandas as pd
from sqlalchemy import func, text as sql_text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import sessionmaker

from rrs.dictionary.upsert_subjects import subject_id as make_subject_id
from rrs.keyword_detection.analyse_keywords import (
    DEFAULT_SUBJECT_NAME,
    _get_engine,
    detect_keywords,
    get_keywords_by_subject,
)
from rrs.schemas.models import Ad
from rrs.utils.generate_id import get_consistent_hash

# climate is imported from the main pipeline, already without the stop words
EXCLUDED_SUBJECTS = ("climate",)
# Mediatree transcription pollution, removed before taking a context (detect_keywords.MEDIATREE_TRANSCRIPTION_PROBLEM)
TRANSCRIPTION_PROBLEM = "<unk> "

CONTEXT_BEFORE = 35  # characters kept before the keyword
CONTEXT_AFTER = 140  # characters after the start of the keyword (the keyword length is added)
MIN_CONTEXT_MARGIN = 20  # a context not longer than the keyword + this is too generic
DEFAULT_CONTEXT_LENGTH = 80
DEFAULT_MIN_REPETITION = 15
DEFAULT_MIN_KEYWORD_COUNT = 10
DEFAULT_TOP_KEYWORDS = 5
DEFAULT_DAYS_PRIOR = 30

_PUNCTUATION_AT_ENDS = re.compile(r"^\W+|\W+$")


def normalize_context(context: str) -> str:
    """Key of a context: its words in lower case, so two transcription formats of the same words are one ad."""
    return " ".join(re.findall(r"\w+", context.lower()))


def get_context(
    plaintext: str, keyword: str, context_length: int = DEFAULT_CONTEXT_LENGTH
) -> Optional[str]:
    """Context of the keyword in the plaintext, as the stop word job: from CONTEXT_BEFORE characters before the
    keyword, CONTEXT_AFTER + len(keyword) characters long, cut to context_length, then widened to the whole
    words at both edges (it can be longer than context_length). None when the keyword is not written as such in the text (a lemma match, "pesticide" for
    "pesticides") or when the context is too short to be specific."""
    text = (plaintext or "").replace(TRANSCRIPTION_PROBLEM, "").lower()
    keyword = keyword.lower()
    position = text.find(keyword)
    if position < 0:
        return None
    start = max(position - CONTEXT_BEFORE, 0)
    end = min(start + min(CONTEXT_AFTER + len(keyword), context_length), len(text))
    while start > 0 and not text[start - 1].isspace() and not text[start].isspace():
        start -= 1
    while end < len(text) and not text[end - 1].isspace() and not text[end].isspace():
        end += 1
    context = _PUNCTUATION_AT_ENDS.sub("", text[start:end])
    if len(context) <= len(keyword) + MIN_CONTEXT_MARGIN:
        return None
    return context


@dataclass
class ContextStats:
    segments: set = field(default_factory=set)  # one entry per segment where the context was said
    spellings: Counter = field(default_factory=Counter)
    keywords: set = field(default_factory=set)  # keywords the context was taken around
    first_seen: Optional[datetime] = None
    last_seen: Optional[datetime] = None


class AdCandidates:
    """Contexts around the keywords of a window, accumulated day after day (add_day), then filtered (get_ads)."""

    def __init__(self, context_length: int = DEFAULT_CONTEXT_LENGTH):
        self.context_length = context_length
        self.keyword_segments: dict[tuple[str, str], int] = Counter()  # (channel, keyword) -> segments
        self.contexts: dict[tuple[str, str], ContextStats] = defaultdict(ContextStats)  # (keyword, key)
        self.not_located = 0

    def add_day(self, df: pd.DataFrame) -> None:
        for row in df.itertuples(index=False):
            keywords = {k.lower() for k in (row.keywords_found or [])}
            if not keywords:
                continue
            segment = (row.channel_name, str(row.start))
            for keyword in keywords:
                self.keyword_segments[(row.channel_name, keyword)] += 1
                context = get_context(row.plaintext, keyword, self.context_length)
                if context is None:
                    self.not_located += 1
                    continue
                stats = self.contexts[(keyword, normalize_context(context))]
                stats.segments.add(segment)
                stats.spellings[context] += 1
                stats.keywords.add(keyword)
                start = pd.Timestamp(row.start).to_pydatetime()
                stats.first_seen = start if stats.first_seen is None else min(stats.first_seen, start)
                stats.last_seen = start if stats.last_seen is None else max(stats.last_seen, start)

    def get_top_keywords(self, top: int = DEFAULT_TOP_KEYWORDS, min_count: int = DEFAULT_MIN_KEYWORD_COUNT) -> set:
        """The `top` keywords of each channel said in at least min_count segments."""
        by_channel: dict[str, list] = defaultdict(list)
        for (channel, keyword), count in self.keyword_segments.items():
            if count >= min_count:
                by_channel[channel].append((count, keyword))
        top_keywords = set()
        for ranking in by_channel.values():
            ranking.sort(key=lambda item: (-item[0], item[1]))
            top_keywords.update(keyword for _, keyword in ranking[:top])
        return top_keywords

    def get_ads(
        self,
        subject_keywords: Iterable[str],
        top: int = DEFAULT_TOP_KEYWORDS,
        min_count: int = DEFAULT_MIN_KEYWORD_COUNT,
        min_repetition: int = DEFAULT_MIN_REPETITION,
    ) -> dict[str, dict]:
        """{key: ad}: the contexts of the top keywords said in at least min_repetition segments, same text
        counted once whatever the keyword it was found around."""
        top_keywords = self.get_top_keywords(top=top, min_count=min_count)
        merged: dict[str, ContextStats] = {}
        for (keyword, key), stats in self.contexts.items():
            if keyword not in top_keywords:
                continue
            into = merged.setdefault(key, ContextStats())
            into.segments |= stats.segments
            into.spellings.update(stats.spellings)
            into.keywords |= stats.keywords
            into.first_seen = min(filter(None, [into.first_seen, stats.first_seen]))
            into.last_seen = max(filter(None, [into.last_seen, stats.last_seen]))

        keyword_patterns = [
            (keyword, re.compile(rf"(?<!\w){re.escape(keyword)}(?!\w)"))
            for keyword in sorted({k.lower() for k in subject_keywords if k})
        ]
        ads = {}
        for key, stats in merged.items():
            if len(stats.segments) < min_repetition:
                continue
            ad_text = stats.spellings.most_common(1)[0][0]
            contained = {k for k, pattern in keyword_patterns if pattern.search(ad_text)} | stats.keywords
            ads[key] = {
                "text": ad_text,
                "keywords_contained": sorted(contained),
                "first_seen": stats.first_seen,
                "last_seen": stats.last_seen,
                "count": len(stats.segments),
            }
        return ads


def get_ad_id(subject_id: str, key: str) -> str:
    return get_consistent_hash(f"{subject_id}:{key}")


def save_ads(ads: dict[str, dict], subject_id: str) -> int:
    """Upsert the ads: a known ad (same subject and text) keeps its first_seen if older, gets the new last_seen
    if later, and the union of the keywords."""
    if not ads:
        return 0
    rows = [
        {
            "ad_id": get_ad_id(subject_id, key),
            "subject_id": subject_id,
            "text": ad["text"],
            "keywords_contained": ad["keywords_contained"],
            "first_seen": ad["first_seen"],
            "last_seen": ad["last_seen"],
        }
        for key, ad in ads.items()
    ]
    statement = insert(Ad).values(rows)
    statement = statement.on_conflict_do_update(
        index_elements=["ad_id"],
        set_={
            "text": statement.excluded.text,
            "keywords_contained": sql_text(
                "ARRAY(SELECT DISTINCT unnest(ads.keywords_contained || excluded.keywords_contained) ORDER BY 1)"
            ),
            "first_seen": func.least(Ad.first_seen, statement.excluded.first_seen),
            "last_seen": func.greatest(Ad.last_seen, statement.excluded.last_seen),
            "updated_at": sql_text("now() at time zone 'utc'"),
        },
    )
    Session = sessionmaker(bind=_get_engine())
    with Session() as session:
        session.execute(statement)
        session.commit()
    return len(rows)


def detect_ads(
    subject: str,
    start_date: date,
    end_date: date,
    channels: Optional[list[str]] = None,
    context_length: int = DEFAULT_CONTEXT_LENGTH,
    top: int = DEFAULT_TOP_KEYWORDS,
    min_keyword_count: int = DEFAULT_MIN_KEYWORD_COUNT,
    min_repetition: int = DEFAULT_MIN_REPETITION,
    dry_run: bool = False,
) -> dict[str, dict]:
    if subject in EXCLUDED_SUBJECTS:
        raise ValueError(f"'{subject}' is imported from the main pipeline, already without the stop words.")
    subject_id = make_subject_id(subject)
    candidates = AdCandidates(context_length=context_length)
    for day, df in detect_keywords(
        start_date=start_date, end_date=end_date, channels=channels, subject=subject,
        exclude_ads=False,  # the known ads must be found again, to keep their last_seen up to date
        literal=True,  # no lemmatization (slow): get_context needs the keyword as written
    ):
        candidates.add_day(df)
    if candidates.not_located:
        logging.info(f"{candidates.not_located} keyword matches without a context")

    keywords_by_subject = get_keywords_by_subject(subject_name=subject)
    validated, _high_risk, non_validated = keywords_by_subject.get(subject_id, ([], [], []))
    ads = candidates.get_ads(
        validated + non_validated, top=top, min_count=min_keyword_count, min_repetition=min_repetition
    )
    logging.info(f"{len(ads)} ads for '{subject}' from {start_date} to {end_date}")
    for ad in sorted(ads.values(), key=lambda a: -a["count"]):
        logging.info(f"  {ad['count']:>4}x {ad['text']!r} {ad['keywords_contained']}")
    if dry_run:
        logging.info("Dry run: nothing saved.")
    else:
        logging.info(f"{save_ads(ads, subject_id)} ads upserted in the ads table.")
    return ads


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    parser = argparse.ArgumentParser(description="Find the advertising texts of one subject and save them in `ads`.")
    parser.add_argument("--subject", default=os.environ.get("SUBJECT", DEFAULT_SUBJECT_NAME),
                        help="Subject (not climate; env SUBJECT)")
    parser.add_argument("--channel", nargs="*", help="Channel(s) to process (default: all France channels)")
    parser.add_argument("--days-prior", type=int, default=int(os.environ.get("DAYS_PRIOR", DEFAULT_DAYS_PRIOR)),
                        help=f"Days before end-date (default {DEFAULT_DAYS_PRIOR}, env DAYS_PRIOR)")
    parser.add_argument("--start-date", default=os.environ.get("START_DATE"),
                        help="YYYY-MM-DD, overrides --days-prior (env START_DATE)")
    parser.add_argument("--end-date", default=os.environ.get("END_DATE"),
                        help="YYYY-MM-DD inclusive (default today, env END_DATE)")
    parser.add_argument("--min-repetition", type=int,
                        default=int(os.environ.get("MIN_REPETITION", DEFAULT_MIN_REPETITION)),
                        help="Segments where a context must be said (default 15, env MIN_REPETITION)")
    parser.add_argument("--min-keyword-count", type=int,
                        default=int(os.environ.get("MIN_KEYWORD_COUNT", DEFAULT_MIN_KEYWORD_COUNT)),
                        help="Segments where a keyword must be said to be checked (default 10, env MIN_KEYWORD_COUNT)")
    parser.add_argument("--top-keywords", type=int, default=int(os.environ.get("TOP_KEYWORDS", DEFAULT_TOP_KEYWORDS)),
                        help="Keywords checked per channel (default 5, env TOP_KEYWORDS)")
    parser.add_argument("--context-length", type=int,
                        default=int(os.environ.get("CONTEXT_LENGTH", DEFAULT_CONTEXT_LENGTH)),
                        help="Characters of an ad text (default 80, env CONTEXT_LENGTH)")
    parser.add_argument("--dry-run", action="store_true", help="Log the ads without saving them")
    args = parser.parse_args()

    end = date.fromisoformat(args.end_date) if args.end_date else date.today()
    start = date.fromisoformat(args.start_date) if args.start_date else end - timedelta(days=args.days_prior)
    detect_ads(
        subject=args.subject, start_date=start, end_date=end, channels=args.channel or None,
        context_length=args.context_length, top=args.top_keywords, min_keyword_count=args.min_keyword_count,
        min_repetition=args.min_repetition, dry_run=args.dry_run,
    )
