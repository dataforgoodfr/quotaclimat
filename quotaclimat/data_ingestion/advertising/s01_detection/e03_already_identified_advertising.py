import logging
import time
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta

from sqlalchemy import Row, exists, func, or_, select

from postgres.database_connection import get_db_session
from postgres.schemas.advertising.models import Ad, Ad_Occurrence
from quotaclimat.data_ingestion.advertising.tools.fingerprint_tools.compare import (
    FingerprintsCompare,
)

from .tools.common_objects import Chunk, Fingerprint, Fragment
from .tools.parallel import PackedFingerprints, ordered_map, worker_state

logger = logging.getLogger(__name__)

CURSOR_BATCH_SIZE = 1000

# The comparison to the ads of the database is the longest step of the detection and
# grows with the table: its progress is logged every PROGRESS_LOG_INTERVAL_SEC seconds
PROGRESS_LOG_INTERVAL_SEC = 30

# fragment_type of the ads: "advertising" from the detection, then the content type of the
# classification (s03_classification/sector_and_brand/e1_classify_ad.py), "AD" for an advertising
ADVERTISING_FRAGMENT_TYPES = {"advertising", "AD"}

# Only the ads detected (on any channel) less than this before the start of the processed
# window are searched for: older ads are no longer broadcast, and comparing with them costs
# time and false matches. An ad that comes back after this delay is detected again as a new ad.
KNOWN_AD_MAX_AGE = timedelta(days=90)


@dataclass
class AdChunkMatch:
    ad: Row  # id, duration_sec, fragment_type and chunks of an Ad
    chunk_entry_index: int  # index in ad.chunks list (the entry matching params_hash)
    chunk_index: int  # index within that entry's "fingerprints" list
    # FingerprintsCompare score of the local chunk and this chunk of the ad (above the
    # similarity threshold), to choose between several ads matching the same broadcast
    similarity: float = 0.0


@dataclass
class _FragmentMatch:
    chunk_match: AdChunkMatch  # match of the first local chunk of the fragment
    next_index: int  # index of the first local chunk after the fragment
    rank: int  # position of chunk_match in _sort_chunk_matches_by_importance


def _compare_to_local_chunks(
    fp_dicts: list[dict],
) -> tuple[int, list[tuple[int, int, float]]]:
    """
    Task run in the workers: compares fingerprints of the database to the chunks of the week.
    Returns the number of candidate chunks and the (index in fp_dicts, chunk index, score)
    similar.
    """
    local_fingerprints, local_index, compare = worker_state()
    candidates = 0
    found = []
    for k, fp_dict in enumerate(fp_dicts):
        db_fp = Fingerprint.from_dict(fp_dict)
        local_candidates = local_index.get_similar_indices(db_fp)
        candidates += len(local_candidates)
        for local_idx in local_candidates:
            score = compare.matching_score(local_fingerprints.get(local_idx), db_fp)
            if score is not None:
                found.append((k, local_idx, score))
    return candidates, found


async def run_chunk_identification(
    chunks: list[Chunk],
    params_hash: str,
    compare: FingerprintsCompare,
    reference_date: datetime,
    num_workers: int = 1,
) -> tuple[list[Fragment], list[Chunk]]:
    """
    Identifie les chunks déjà connus (présents dans la DB) et les chunks inconnus.

    Pour chaque chunk local, recherche les Ad de la DB dont les chunks correspondent
    (via acoustic pre-filter + distance-based scoring). Plusieurs Ad peuvent correspondre
    à un même chunk — toutes sont conservées dans KnownChunk.matching_ads, avec les indices
    exacts du chunk dans l'Ad (chunk_entry_index, chunk_index) et le score de la comparaison.
    Quand plusieurs Ad correspondent à tout un fragment, la plus semblable est choisie
    (voir _select_fragment_match).

    Le traitement est fait page par page pour limiter la mémoire utilisée.

    Args:
        chunks: Les chunks locaux à identifier.
        params_hash: Hash des paramètres ChunkCreator, pour filtrer les chunks DB compatibles.
        compare: FingerprintsCompare configuré avec les tolérances/seuils à utiliser.
        reference_date: début de la fenêtre traitée. Seules les Ad détectées depuis
            reference_date - KNOWN_AD_MAX_AGE (dernière occurrence non supprimée, toutes
            chaînes, ou première détection) sont recherchées.
        num_workers: nombre de processus qui comparent les fingerprints de la DB aux
            chunks (une tâche par page de CURSOR_BATCH_SIZE Ad).

    Returns:
        (known_chunks, unknown_chunks): chunks reconnus (avec leurs Ad correspondantes) et inconnus.
    """
    # matches[local_idx] accumulates AdChunkMatch across all pages
    matches: dict[int, list[AdChunkMatch]] = defaultdict(list)

    # Build inverted index over local chunks once — queried for each DB fingerprint —,
    # and pack their fingerprints for the workers
    started = time.monotonic()
    local_index = compare.build_similarity_index([c.fingerprint for c in chunks])
    local_fingerprints = PackedFingerprints.pack([c.fingerprint for c in chunks])
    logger.info(
        f"Chunks identification: index of the {len(chunks)} chunks of the week built "
        f"in {time.monotonic() - started:.0f}s"
    )

    compared_ads = 0
    total_db_fingerprints = 0
    total_candidates = 0
    total_matches = 0
    last_progress_log = time.monotonic()
    cutoff = reference_date - KNOWN_AD_MAX_AGE
    searched_ads = (
        Ad.deleted_at.is_(None),
        or_(
            Ad.first_detection_date >= cutoff,
            exists().where(
                Ad_Occurrence.ad_id == Ad.id,
                Ad_Occurrence.deleted_at.is_(None),
                Ad_Occurrence.occurrence_date >= cutoff,
            ),
        ),
    )

    def tasks(partitions):
        # One task per page of ads: their fingerprints with params_hash, without the
        # peaks (not compared). The context kept here gives the ad of each fingerprint.
        for ads in partitions:
            keys = []
            fp_dicts = []
            for ad in ads:
                for entry_idx, chunk_entry in enumerate(ad.chunks or []):
                    if chunk_entry.get("hash") != params_hash:
                        continue
                    for fp_idx, fp_dict in enumerate(
                        chunk_entry.get("fingerprints", [])
                    ):
                        keys.append((ad, entry_idx, fp_idx))
                        fp_dicts.append(
                            {k: v for k, v in fp_dict.items() if k != "peaks"}
                        )
            yield (len(ads), keys), fp_dicts

    with get_db_session() as session:
        total_ads = session.scalar(
            select(func.count()).select_from(Ad).where(*searched_ads)
        )
        logger.info(
            f"Chunks identification: comparing the chunks to the fingerprints of the "
            f"{total_ads} ads of the database detected since {cutoff}, "
            f"on {num_workers} processes"
        )

        # Only the columns used here: the transcript and the prediction of the ads are
        # not read, and no ORM object is built for the hundreds of thousands of ads
        partitions = session.execute(
            select(Ad.id, Ad.duration_sec, Ad.fragment_type, Ad.chunks)
            .where(*searched_ads)
            .execution_options(yield_per=CURSOR_BATCH_SIZE)
        ).partitions()
        for (page_ads, keys), (page_candidates, found) in ordered_map(
            _compare_to_local_chunks,
            tasks(partitions),
            state=(local_fingerprints, local_index, compare),
            num_workers=num_workers,
        ):
            for k, local_idx, score in found:
                ad, entry_idx, fp_idx = keys[k]
                matches[local_idx].append(
                    AdChunkMatch(
                        ad=ad,
                        chunk_entry_index=entry_idx,
                        chunk_index=fp_idx,
                        similarity=score,
                    )
                )
            compared_ads += page_ads
            total_db_fingerprints += len(keys)
            total_candidates += page_candidates
            total_matches += len(found)

            if time.monotonic() - last_progress_log >= PROGRESS_LOG_INTERVAL_SEC:
                last_progress_log = time.monotonic()
                logger.info(
                    f"Chunks identification: {compared_ads}/{total_ads} ads compared "
                    f"({total_db_fingerprints} fingerprints, {total_candidates} candidate "
                    f"chunks, {total_matches} matching chunks) "
                    f"in {time.monotonic() - started:.0f}s"
                )

    logger.info(
        f"Chunks identification: {compared_ads} ads compared ({total_db_fingerprints} "
        f"fingerprints with params_hash={params_hash}, {total_candidates} candidate "
        f"chunks, {total_matches} matching chunks) in {time.monotonic() - started:.0f}s"
    )

    # --- Build final lists ---
    known_fragments: list[Fragment] = []
    unknown_chunks: list[Chunk] = []

    # Chunks should be sorted by start_time
    local_idx = 0
    while local_idx < len(chunks):
        chunk = chunks[local_idx]
        chunk_matches = matches.get(local_idx, [])

        if not chunk_matches:
            unknown_chunks.append(chunk)
            local_idx += 1
            continue

        chunk_is_start_of_segment = local_idx == 0 or (
            (chunk.start_sec - chunks[local_idx - 1].end_sec) > 1.0
        )

        selected = _select_fragment_match(
            chunk_matches, chunk_is_start_of_segment, chunks, local_idx, matches
        )
        if selected is None:
            # No match was good enough to consider the fragment as already known, we consider this chunk as unknown
            unknown_chunks.append(chunk)
            local_idx += 1
            continue

        # We consider this fragment as already known, we add it to the known fragments list and skip all its chunks in the local list
        chunk_match, next_index = selected.chunk_match, selected.next_index
        db_ad = chunk_match.ad
        db_fingerprint_count = len(
            db_ad.chunks[chunk_match.chunk_entry_index].get("fingerprints", [])
        )
        if chunk_match.chunk_index == 0:
            start_sec = chunk.start_sec
            end_sec = chunk.start_sec + db_ad.duration_sec
        else:
            # We compute end_sec from the last chunk that match
            end_sec = chunks[
                local_idx + db_fingerprint_count - chunk_match.chunk_index - 1
            ].end_sec
            start_sec = end_sec - db_ad.duration_sec
        known_fragments.append(
            Fragment(
                start_sec=start_sec,
                end_sec=end_sec,
                channel=chunk.channel,
                classification="already_known_ad",
                group_id=db_ad.id,
                chunks=chunks[local_idx:next_index],
            )
        )
        local_idx = next_index  # skip all chunks of this fragment in the local list

    logger.info(
        f"Chunks identification: {len(known_fragments)} fragments known, {len(unknown_chunks)} chunks unknown "
        f"(out of {len(chunks)} total)"
    )

    return known_fragments, unknown_chunks


def _match_class(chunk_match: AdChunkMatch) -> tuple[bool, bool]:
    """Hard priorities between matches, whatever their similarity: the ads (advertising
    fragment types) before the other content, then the start of an ad (chunk_index 0)
    before a broadcast cut in the middle of an ad."""
    return (
        chunk_match.ad.fragment_type not in ADVERTISING_FRAGMENT_TYPES,
        chunk_match.chunk_index > 0,
    )


def _fragment_similarity(
    chunk_match: AdChunkMatch,
    current_local_idx: int,
    next_index: int,
    all_chunk_matches: dict[int, list[AdChunkMatch]],
) -> float:
    """Mean score of the local chunks of a matched fragment with the chunks of the ad."""
    total = 0.0
    for offset in range(next_index - current_local_idx):
        total += max(
            (
                m.similarity
                for m in all_chunk_matches.get(current_local_idx + offset, [])
                if m.ad.id == chunk_match.ad.id
                and m.chunk_entry_index == chunk_match.chunk_entry_index
                and m.chunk_index == chunk_match.chunk_index + offset
            ),
            default=0.0,
        )
    return total / max(next_index - current_local_idx, 1)


def _select_fragment_match(
    chunk_matches: list[AdChunkMatch],
    chunk_is_start_of_segment: bool,
    local_chunks: list[Chunk],
    current_local_idx: int,
    all_chunk_matches: dict[int, list[AdChunkMatch]],
) -> _FragmentMatch | None:
    """
    Chooses the ad of the fragment starting at the local chunk current_local_idx, None if no
    ad matches the whole fragment (_current_fragment_is_a_match).

    The matches are tried in the order of _sort_chunk_matches_by_importance. Every ad that
    matches the whole fragment in the first class (_match_class) with such an ad is a
    candidate, with its first alignment in this order (an ad alone gives the result of the
    first match found). Between several ads, the one that covers the most local chunks wins
    (a longer version of a spot over its shorter version that is its beginning), then the most
    similar one (mean score of its matched chunks: two spots of an advertiser sharing their
    music or voice both match), then the first one in the order of importance.
    """
    candidates: list[_FragmentMatch] = []
    selected_class = None
    for rank, chunk_match in enumerate(
        _sort_chunk_matches_by_importance(chunk_matches)
    ):
        match_class = _match_class(chunk_match)
        if candidates and match_class != selected_class:
            break  # an ad of a class of higher priority matches the fragment
        if chunk_match.chunk_index > 0 and not chunk_is_start_of_segment:
            # we matched a chunk that is in the middle of a fragment, we cannot use it
            continue
        if any(c.chunk_match.ad.id == chunk_match.ad.id for c in candidates):
            continue  # this ad already matches with an alignment tried before

        # Now we check if all following chunks in the same db fragment also match the next chunks in the local list
        db_fingerprint_count = len(
            chunk_match.ad.chunks[chunk_match.chunk_entry_index].get("fingerprints", [])
        )
        match, next_index = _current_fragment_is_a_match(
            chunk_match,
            db_fingerprint_count,
            local_chunks,
            current_local_idx,
            all_chunk_matches,
        )
        if match:
            candidates.append(_FragmentMatch(chunk_match, next_index, rank))
            selected_class = match_class

    if len(candidates) <= 1:
        return candidates[0] if candidates else None
    return min(
        candidates,
        key=lambda c: (
            -(c.next_index - current_local_idx),
            -_fragment_similarity(
                c.chunk_match, current_local_idx, c.next_index, all_chunk_matches
            ),
            c.rank,
        ),
    )


def _current_fragment_is_a_match(
    chunk_match: AdChunkMatch,
    db_fingerprint_count: int,
    local_chunks: list[Chunk],
    current_local_idx: int,
    all_chunk_matches: dict[int, list[AdChunkMatch]],
) -> tuple[bool, int | None]:
    number_of_chunks_to_match = db_fingerprint_count - chunk_match.chunk_index
    for offset in range(1, number_of_chunks_to_match):
        next_local_idx = current_local_idx + offset
        if next_local_idx >= len(local_chunks):
            # We reached the end of the local chunks, we consider it a match (the local fragment is shorter than the DB one)
            return True, next_local_idx
        prev_chunk = local_chunks[next_local_idx - 1]
        next_chunk = local_chunks[next_local_idx]

        if next_chunk.start_sec - prev_chunk.end_sec > 1.0:
            # Too much time between the chunks, we consider it a match (the local fragment has a gap, but is still similar to the DB one)
            return True, next_local_idx

        next_chunk_matches = all_chunk_matches.get(next_local_idx, [])
        if not any(
            m.ad.id == chunk_match.ad.id
            and m.chunk_entry_index == chunk_match.chunk_entry_index
            and m.chunk_index == chunk_match.chunk_index + offset
            for m in next_chunk_matches
        ):
            # We did not find a match for the next chunk in the DB fragment, we consider the whole fragment as not matching (to avoid partial matches)
            return False, None
    # All following chunks in the DB fragment also match the next local chunks, we consider it a match
    return True, current_local_idx + number_of_chunks_to_match


def _sort_chunk_matches_by_importance(
    matches: list[AdChunkMatch],
) -> list[AdChunkMatch]:
    # We sort the matches to try the most important ones first (to maximize the chances to match a whole fragment and not a part of it)
    # The importance is first given from the type, then to the duration of the ad (longer is more interesting than shorter),
    # then by chunk_index ascending so chunk_index=0 is tried first (ensures full fragment match before partial)
    return sorted(
        (m for m in matches if m.ad.fragment_type in ADVERTISING_FRAGMENT_TYPES),
        key=lambda m: (m.chunk_index, -m.ad.duration_sec),
    ) + sorted(
        (m for m in matches if m.ad.fragment_type not in ADVERTISING_FRAGMENT_TYPES),
        key=lambda m: (m.chunk_index, -m.ad.duration_sec),
    )
