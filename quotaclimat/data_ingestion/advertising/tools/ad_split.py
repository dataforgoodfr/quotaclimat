"""Ads split by s04_consolidation/e03_split_mixed_ads.

A split ad is kept, with its classification and the occurrences that were not moved, but its fingerprints are
removed (`chunks = []`, the former ones saved in its `split_mixed_ad` prediction entry): the detection no longer
matches broadcasts to it, and the recomputation of the fingerprints (s02_exportation/recompute_saved_chunks.py)
does not give them back.
"""

from sqlalchemy import Text, case, cast, func
from sqlalchemy.dialects.postgresql import JSONB

from postgres.schemas.advertising.models import Ad

SPLIT_STAGE = "split_mixed_ad"
# the entry written on a split ad (the new ads have a split_mixed_ad entry without new_ad_ids)
_SPLIT_AD_ENTRY = f'$[*] ? (@.stage == "{SPLIT_STAGE}" && exists(@.new_ad_ids))'


def is_split_ad():
    """SQL condition: the ad was split by e03_split_mixed_ads. The JSON is parsed only when its text names
    new_ad_ids: a cast of every prediction to jsonb is slow on all the ads."""
    return case(
        (
            cast(Ad.prediction, Text).like('%"new_ad_ids"%'),
            func.coalesce(
                func.jsonb_path_exists(cast(Ad.prediction, JSONB), _SPLIT_AD_ENTRY),
                False,
            ),
        ),
        else_=False,
    )
