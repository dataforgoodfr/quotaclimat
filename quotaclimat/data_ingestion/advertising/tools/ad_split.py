"""Ads whose fingerprints were handed over to other ads: split as mixed ads
(s04_consolidation/e03_split_ad_occs_by_transcript), or past their period (tools/ad_period.py, handed over to their
child).

A split ad is kept, with its classification and the occurrences that were not moved, but its fingerprints are
removed (`chunks = []`, the former ones saved in its `split_mixed_ad` prediction entry): the detection no longer
matches broadcasts to it, and the recomputation of the fingerprints (s02_exportation/recompute_saved_chunks.py)
does not give them back. An ad past its period also has empty chunks, its fingerprints are its child's.
"""

from sqlalchemy import Text, bindparam, case, cast, func, literal_column
from sqlalchemy.dialects.postgresql import JSONB

from postgres.schemas.advertising.models import Ad

SPLIT_STAGE = "split_mixed_ad"
# tools/ad_period.py: the entry of an ad past its period names its child
PERIOD_STAGE = "ad_period"
CHILD_KEY = "child_ad_id"
# the entry written on a split ad (the new ads have a split_mixed_ad entry without new_ad_ids, a child an
# ad_period entry without child_ad_id)
_SPLIT_AD_ENTRY = (
    f'$[*] ? ((@.stage == "{SPLIT_STAGE}" && exists(@.new_ad_ids))'
    f' || (@.stage == "{PERIOD_STAGE}" && exists(@.{CHILD_KEY})))'
)


def is_split_ad():
    """SQL condition: the fingerprints of the ad were handed over to other ads (split as a mixed ad by
    e03_split_ad_occs_by_transcript, or past its period). The JSON is parsed only when its text names new_ad_ids or child_ad_id: a cast of every
    prediction to jsonb is slow on all the ads."""
    text = cast(Ad.prediction, Text)
    return case(
        (
            text.like('%"new_ad_ids"%') | text.like(f'%"{CHILD_KEY}"%'),
            func.coalesce(
                func.jsonb_path_exists(cast(Ad.prediction, JSONB), _SPLIT_AD_ENTRY),
                False,
            ),
        ),
        else_=False,
    )


# Stages of the entries of the splits, kept by a stage that starts the prediction over
# (s03_classification/sector_and_brand/e1_classify_ad.py)
SPLIT_STAGES = (SPLIT_STAGE, PERIOD_STAGE)
_SPLIT_ENTRIES = literal_column(
    "COALESCE((SELECT jsonb_agg(entry) FROM jsonb_array_elements("
    "CASE WHEN json_typeof(prediction) = 'array' THEN prediction::jsonb ELSE '[]'::jsonb END"
    ") AS entry WHERE entry->>'stage' IN ("
    + ", ".join(f"'{stage}'" for stage in SPLIT_STAGES)
    + ")), '[]'::jsonb)",
    type_=JSONB,
)


def prediction_restarted_with(entry: dict):
    """SQL value of `prediction` (in an UPDATE of advertising.ad) for a stage that starts the prediction over:
    the entries of the splits of the ad, then `entry`. An ad whose child was created before its classification
    keeps its link to the child (child_ad_id), which leaves it out of the detection and of the fingerprint
    recomputation."""
    return cast(
        _SPLIT_ENTRIES.op("||")(bindparam("restarted_entry", [entry], type_=JSONB)),
        Ad.prediction.type,
    )
