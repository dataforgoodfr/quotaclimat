import hashlib
import json
import logging
from datetime import datetime

from sqlalchemy import and_, delete
from sqlalchemy.dialects.postgresql import insert

from postgres.database_connection import get_db_session
from postgres.schemas.advertising.models import Ad, Ad_Occurrence
from quotaclimat.data_ingestion.advertising.tools.ad_period import prepare_children

from .e04_group_chunks import canonical
from .e05_classify_fragments import Fragment

logger = logging.getLogger(__name__)

AD_CLASSIFICATIONS = {"already_known_ad", "new_ad", "jingle"}
BULK_PAGE_SIZE = 1000


# -----------------------
# ----- First we clean pre_existing ad_occurrences in order to fill a fresh slot in database
# ----- This should be done as close to the insertions as possible to efficiently address parallel execution (which should not happen in normal cases)
# ----- In case of parallel execution, having step e03 executed before the previous execution e06 have terminated is not completely problematic but unwanted. Better to clean and restart (launch again is ok)


def clean_pre_existing_detections(
    start_date: datetime, end_date: datetime, channel: str
) -> int:
    """Delete all Ad_Occurrence rows whose occurrence_date falls within
    any the given window.

    Returns the number of rows deleted.
    """
    condition = and_(
        Ad_Occurrence.channel_name == channel,
        Ad_Occurrence.occurrence_date >= start_date,
        Ad_Occurrence.occurrence_date < end_date,
    )

    session = get_db_session()
    try:
        result = session.execute(delete(Ad_Occurrence).where(condition))
        session.commit()
        count = result.rowcount
        logger.info(f"Deleted {count} Ad_Occurrence rows.")
        return count
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()


# -----------------------
# ----- Then: insertion into the database
# ----- In case of parallel execution, having step e03 executed before the previous execution e06 have terminated (ads inserted) is not completely problematic but unwanted.
# ----- Better to clean and restart (launch again is ok)


def _log_duplicates(label: str, rows, key_fn) -> None:
    seen = {}
    for row in rows:
        k = row.id
        if k in seen:
            logger.warning(
                f"Duplicate {label} id={k}: {key_fn(row)} (also: {key_fn(seen[k])})"
            )
        else:
            seen[k] = row


def _bulk_insert_pages(session, model, rows: list[dict]) -> None:
    for i in range(0, len(rows), BULK_PAGE_SIZE):
        stmt = insert(model).on_conflict_do_nothing(index_elements=["id"])
        session.execute(stmt, rows[i : i + BULK_PAGE_SIZE])


def _ad_id_from_chunks(chunks) -> str:
    """Generate a stable Ad ID from the chunk audio pairs."""
    all_pair_values = sorted(
        p for chunk in chunks for p in (chunk.fingerprint.pairs or [])
    )
    raw = json.dumps(all_pair_values, separators=(",", ":"))
    return hashlib.sha256(raw.encode()).hexdigest()[:32]


def _occurrence_id(ad_id: str, occurrence_sec: float, channel: str) -> str:
    raw = f"{ad_id}|{occurrence_sec}|{channel}"
    return hashlib.sha256(raw.encode()).hexdigest()[:32]


def database_storage_save(fragments: list[Fragment], fingerprint_hash: str):
    ad_fragments = [f for f in fragments if f.classification in AD_CLASSIFICATIONS]

    if not ad_fragments:
        logger.info("No ad fragments to save.")
        return

    # Group fragments by group_id (same group_id = same ad repeated)
    groups: dict[str, list[Fragment]] = {}
    ungrouped: list[Fragment] = []
    for fragment in ad_fragments:
        if fragment.group_id is not None:
            groups.setdefault(fragment.group_id, []).append(fragment)
        else:
            ungrouped.append(fragment)

    session = get_db_session()
    try:
        ads: list[Ad] = []
        occurrences: list[Ad_Occurrence] = []

        # A known ad is matched only for AD_PERIOD after its first detection: the broadcasts after its period go
        # to its child, created here with its fingerprints (tools/ad_period.py)
        known_dates = {
            group_id: [datetime.fromtimestamp(f.start_sec) for f in group_fragments]
            for group_id, group_fragments in groups.items()
            if any(f.classification == "already_known_ad" for f in group_fragments)
        }
        routes = (
            prepare_children(session, known_dates, origin="detection")
            if known_dates
            else {}
        )

        for group_id, group_fragments in groups.items():
            if group_id in known_dates:
                # We reuse the group_id because it should be the ad id. We jump to the occurence creation.
                ad_id = group_id
            else:
                # Each fragment has the same number of chunks; build one canonical
                # chunk per position by comparing the nth chunk across all fragments.
                chunks_by_position = zip(*(f.chunks or [] for f in group_fragments))
                canonical_chunks = [
                    canonical(list(position)) for position in chunks_by_position
                ]

                ad_id = _ad_id_from_chunks(canonical_chunks)
                first_fragment = min(group_fragments, key=lambda f: f.start_sec)

                fragment_type = (
                    "jingle"
                    if all(f.classification == "jingle" for f in group_fragments)
                    else "advertising"
                )

                ads.append(
                    Ad(
                        id=ad_id,
                        first_detection_date=datetime.fromtimestamp(
                            first_fragment.start_sec
                        ),
                        duration_sec=(
                            first_fragment.end_sec - first_fragment.start_sec
                        ),
                        chunks=[
                            Ad.generate_chunk_dict(
                                fingerprint_hash,
                                [c.fingerprint for c in canonical_chunks],
                            )
                        ],
                        fragment_type=fragment_type,
                    )
                )

            for fragment in group_fragments:
                occurrence_date = datetime.fromtimestamp(fragment.start_sec)
                fragment_ad_id = ad_id
                if ad_id in routes:
                    period_end, child_id = routes[ad_id]
                    if occurrence_date >= period_end:
                        fragment_ad_id = child_id
                fragment.group_id = fragment_ad_id
                occ_id = _occurrence_id(
                    fragment_ad_id, fragment.start_sec, fragment.channel
                )
                occurrences.append(
                    Ad_Occurrence(
                        id=occ_id,
                        occurrence_date=occurrence_date,
                        channel_name=fragment.channel,
                        ad_id=fragment_ad_id,
                    )
                )

        for fragment in ungrouped:
            chunks = fragment.chunks or []
            ad_id = _ad_id_from_chunks(chunks)
            fragment.group_id = ad_id
            fragment_type = (
                "jingle" if fragment.classification == "jingle" else "advertising"
            )

            ads.append(
                Ad(
                    id=ad_id,
                    first_detection_date=datetime.fromtimestamp(fragment.start_sec),
                    duration_sec=(fragment.end_sec - fragment.start_sec),
                    chunks=[
                        Ad.generate_chunk_dict(
                            fingerprint_hash, [c.fingerprint for c in chunks]
                        )
                    ],
                    fragment_type=fragment_type,
                )
            )

            occ_id = _occurrence_id(ad_id, fragment.start_sec, fragment.channel)
            occurrences.append(
                Ad_Occurrence(
                    id=occ_id,
                    occurrence_date=datetime.fromtimestamp(fragment.start_sec),
                    channel_name=fragment.channel,
                    ad_id=ad_id,
                )
            )

        _log_duplicates(
            "Ad",
            ads,
            lambda a: {
                "id": a.id,
                "first_detection_date": a.first_detection_date,
                "fragment_type": a.fragment_type,
            },
        )
        _log_duplicates(
            "Ad_Occurrence",
            occurrences,
            lambda o: {
                "id": o.id,
                "occurrence_date": o.occurrence_date,
                "channel_name": o.channel_name,
                "ad_id": o.ad_id,
            },
        )

        _bulk_insert_pages(
            session,
            Ad,
            [ad.attributes() for ad in ads],
        )
        session.flush()

        _bulk_insert_pages(
            session,
            Ad_Occurrence,
            [occ.attributes() for occ in occurrences],
        )
        session.commit()

        logger.info(f"Saved {len(ads)} ads and {len(occurrences)} occurrences.")

    except Exception:
        session.rollback()
        raise
    finally:
        session.close()
