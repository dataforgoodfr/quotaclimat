"""Exclusion of the known ads (the `ads` table, see detect_ads.py) from the transcripts before the keyword
detection of a subject.

An ad is taken into account when it was seen (`last_seen`) in the AD_LOOKBACK_DAYS (15) days before the earliest
segment processed, or later. Its text is cut out of the plaintext of a segment (same matching as the stop words of the
main pipeline: case, punctuation and spaces ignored, first and last words may be cut) and the keywords are detected
again on what is left: a segment whose keywords were all in an ad is not a match any more, so it is not saved.
"""

import logging
import os
import re
from datetime import date, datetime, time, timedelta, timezone
from functools import lru_cache
from typing import Iterable

from sqlalchemy import text as sql_text
from sqlalchemy.orm import sessionmaker

from quotaclimat.data_processing.mediatree.detect_keywords import (
    get_stopword_pattern,
)

AD_LOOKBACK_DAYS = int(os.environ.get("AD_LOOKBACK_DAYS", "15"))
# climate is imported from the main pipeline, already without its stop words: it has no ads
SUBJECTS_WITHOUT_ADS = ("climate",)


def get_ads(subject_id: str, earliest: date, lookback_days: int = AD_LOOKBACK_DAYS, engine=None) -> list[str]:
    """Texts of the ads of the subject seen since `lookback_days` days before `earliest` (the earliest segment
    processed), longest first so that a long ad is removed before the shorter ones it may contain."""
    if engine is None:
        from rrs.keyword_detection.analyse_keywords import _get_engine

        engine = _get_engine()
    since = datetime.combine(earliest, time.min, tzinfo=timezone.utc) - timedelta(days=lookback_days)
    with sessionmaker(bind=engine)() as session:
        rows = session.execute(
            sql_text("SELECT text FROM ads WHERE subject_id = :subject_id AND last_seen >= :since"),
            {"subject_id": subject_id, "since": since},
        ).all()
    texts = sorted({row[0] for row in rows if row[0]}, key=len, reverse=True)
    logging.info(f"{len(texts)} ad(s) of '{subject_id}' seen since {since:%Y-%m-%d}")
    return texts


# every ad is tried on every segment: without this cache, more than 512 ads (the size of the cache of `re`)
# means compiling each pattern again for each segment
_ad_pattern = lru_cache(maxsize=None)(get_stopword_pattern)


def remove_ads(plaintext: str, ads: Iterable[str]) -> str:
    """The plaintext in lower case without the ads: each ad is replaced by a space, so the words around it are
    not glued together into a new match."""
    text = (plaintext or "").lower()
    for ad in ads:
        compiled = _ad_pattern(ad)
        if compiled is None:
            continue
        longest_word, pattern = compiled
        if longest_word in text:  # cheap check first: most ads are not in a segment
            text = pattern.sub(" ", text)
    return text


def _words(text: str) -> str:
    return " ".join(re.findall(r"\w+", text.lower()))


def keywords_still_present(keywords: Iterable[str], plaintext: str) -> list[str]:
    """The keywords written, as whole words, in the plaintext (case and punctuation ignored)."""
    words = f" {_words(plaintext)} "
    return [keyword for keyword in keywords if f" {_words(keyword)} " in words]
