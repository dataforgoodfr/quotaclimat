import asyncio
import logging
import os
import shutil
import tempfile
from dataclasses import dataclass, field, replace
from datetime import date, datetime
from zoneinfo import ZoneInfo

import s3fs
from sqlalchemy import exists, func, select
from sqlalchemy.dialects.postgresql import insert

from postgres.database_connection import get_db_session
from postgres.schemas.advertising.models import (
    Ad,
    Ad_Merge,
    Ad_Occurrence,
    Ad_Screenshot,
)
from quotaclimat.data_ingestion.advertising.s02_exportation.ad_bucket import (
    MARGIN_ON_MEDIA_EXPORT_HISTORY,
    ad_media_s3_key,
    get_margin_from_detection_date,
)
from quotaclimat.data_ingestion.advertising.tools.prediction_status import (
    FINAL_PREDICTION_STATUSES,
)
from quotaclimat.data_ingestion.advertising.s05_enrichment.e02_screenshots.frames import (
    build_mosaic,
    extract_frame,
    frame_offsets,
    frame_positions_in_parts,
    video_duration,
)
from quotaclimat.data_ingestion.advertising.tools.interactive_tqdm import (
    interactive_tqdm,
)
from quotaclimat.data_ingestion.advertising.tools.mediatree.bucket_mediatree import (
    cleanup_day_media_parts,
    download_media_parts,
    get_s3_filesystem,
    list_available_part_starts,
)
from quotaclimat.utils.logger import getLogger
from quotaclimat.utils.sentry import sentry_init

logger = logging.getLogger(__name__)


BUCKET_NAME = os.environ.get("ADVERTISING_BUCKET_NAME")
REGION = os.environ.get("ADVERTISING_BUCKET_REGION", "fr-par")
SCREENSHOT_S3_PREFIX = "screenshots"
# "public-read" lets Metabase show the image from its URL (Display as image); "private" keeps it
# reachable only with the bucket credentials.
SCREENSHOT_ACL = os.environ.get("SCREENSHOT_ACL", "public-read")

MAX_CONCURRENT_JOBS = 10
BATCH_SIZE = 50
# Occurrences are processed by batches of ads, the longest cumulated broadcast time first: within a batch,
# the occurrences sharing the same mediatree archives are still processed together.
ADS_PER_OCCURRENCE_BATCH = int(os.environ.get("ADS_PER_OCCURRENCE_BATCH", 20))
LOCAL_CACHE_DIR = "./.cache/screenshots"


@dataclass
class Filters:
    start_date: datetime | None = None
    end_date: datetime | None = None
    # empty: every channel
    channels: list[str] = field(default_factory=list)
    ad_ids: list[str] = field(default_factory=list)
    # None: every ad, whatever its classification
    prediction_statuses: tuple[str, ...] | None = FINAL_PREDICTION_STATUSES
    limit: int | None = None
    # only the occurrences broadcast from this date (the ads keep start_date / end_date on their detection)
    occurrences_from: datetime | None = None
    # also redo the targets already marked missing_source (errors are always retried)
    retry_missing: bool = False
    # a merged ad (advertising.ad_merge) without its own video: mosaic from the videos of the ads
    # it was merged from (see screenshot_merged_ad_from_sources)
    merged_from_sources: bool = False


@dataclass
class SourceAd:
    """An ad a merged ad was made from, in broadcast order."""

    ad_id: str
    duration_sec: float
    first_detection_date: datetime


@dataclass
class ScreenshotResult:
    target_type: str
    target_id: str
    ad_id: str
    status: str
    source: str
    image_url: str | None = None
    frame_offsets_sec: list[float] | None = None
    nb_frames: int | None = None
    details: dict | None = None


def screenshot_s3_key(target_type: str, target_id: str) -> str:
    folder = "ads" if target_type == "ad" else "occurrences"
    return f"{BUCKET_NAME}/{SCREENSHOT_S3_PREFIX}/{folder}/{target_id}.jpg"


def screenshot_public_url(target_type: str, target_id: str) -> str:
    key = screenshot_s3_key(target_type, target_id).removeprefix(f"{BUCKET_NAME}/")
    return f"https://{BUCKET_NAME}.s3.{REGION}.scw.cloud/{key}"


def _not_already_done(target_type: str, target_id_column, retry_missing: bool):
    skipped_statuses = ["done"] if retry_missing else ["done", "missing_source"]
    return ~exists().where(
        Ad_Screenshot.target_type == target_type,
        Ad_Screenshot.target_id == target_id_column,
        Ad_Screenshot.status.in_(skipped_statuses),
    )


def _ad_filters(filters: Filters) -> list:
    # a soft deleted ad (manual fusion) has no live occurrence and is left out of the visual checks
    conditions = [Ad.deleted_at.is_(None)]
    if filters.ad_ids:
        conditions.append(Ad.id.in_(filters.ad_ids))
    if filters.prediction_statuses is not None:
        conditions.append(Ad.prediction_status.in_(filters.prediction_statuses))
    return conditions


def _occurrence_counts(filters: Filters):
    """Number of occurrences of each ad (on the channels and from occurrences_from when set), from
    which the priority of the ads is computed (see _most_broadcast_first)."""
    query = select(Ad_Occurrence.ad_id, func.count().label("nb_occurrences")).where(
        Ad_Occurrence.deleted_at.is_(None)
    )
    if filters.occurrences_from:
        query = query.where(Ad_Occurrence.occurrence_date >= filters.occurrences_from)
    if filters.channels:
        query = query.where(Ad_Occurrence.channel_name.in_(filters.channels))
    return query.group_by(Ad_Occurrence.ad_id).subquery()


def _most_broadcast_first(counts) -> list:
    """Order of the ads: the longest cumulated broadcast time first (duration of the ad x number of
    occurrences), so that a long ad broadcast less often is not left behind short ones broadcast
    more; then the number of occurrences, and the id for a stable order."""
    broadcast_sec = counts.c.nb_occurrences * func.coalesce(Ad.duration_sec, 0)
    return [
        broadcast_sec.desc().nulls_last(),
        counts.c.nb_occurrences.desc().nulls_last(),
        Ad.id,
    ]


def ads_query(filters: Filters):
    """Ads to screenshot, the longest cumulated broadcast time first. With channels or occurrences_from, only the ads
    broadcast there."""
    counts = _occurrence_counts(filters)
    query = select(Ad.id, Ad.duration_sec, Ad.first_detection_date).join(
        counts,
        counts.c.ad_id == Ad.id,
        isouter=not (filters.channels or filters.occurrences_from),
    )
    query = query.where(
        *_ad_filters(filters),
        _not_already_done("ad", Ad.id, filters.retry_missing),
    )
    if filters.start_date:
        query = query.where(Ad.first_detection_date >= filters.start_date)
    if filters.end_date:
        query = query.where(Ad.first_detection_date < filters.end_date)
    return query.order_by(*_most_broadcast_first(counts)).limit(filters.limit)


def ranked_ad_ids_query(filters: Filters):
    """Ids of the ads having occurrences, the longest cumulated broadcast time first: the order of
    the occurrence batches."""
    counts = _occurrence_counts(filters)
    return (
        select(Ad.id)
        .join(counts, counts.c.ad_id == Ad.id)
        .where(*_ad_filters(filters))
        .order_by(*_most_broadcast_first(counts))
    )


def occurrences_query(filters: Filters):
    """Occurrences to screenshot, ordered by channel and date so that the occurrences sharing
    the same mediatree archives are processed together.
    """
    query = (
        select(
            Ad_Occurrence.id,
            Ad_Occurrence.ad_id,
            Ad_Occurrence.channel_name,
            Ad_Occurrence.occurrence_date,
            Ad.duration_sec,
        )
        .join(Ad, Ad.id == Ad_Occurrence.ad_id)
        .where(
            Ad_Occurrence.deleted_at.is_(None),
            *_ad_filters(filters),
            _not_already_done("occurrence", Ad_Occurrence.id, filters.retry_missing),
        )
    )
    if filters.start_date:
        query = query.where(Ad_Occurrence.occurrence_date >= filters.start_date)
    if filters.end_date:
        query = query.where(Ad_Occurrence.occurrence_date < filters.end_date)
    if filters.occurrences_from:
        query = query.where(Ad_Occurrence.occurrence_date >= filters.occurrences_from)
    if filters.channels:
        query = query.where(Ad_Occurrence.channel_name.in_(filters.channels))
    return query.order_by(
        Ad_Occurrence.channel_name, Ad_Occurrence.occurrence_date
    ).limit(filters.limit)


def save_results(session, results: list[ScreenshotResult]) -> None:
    # no commit without rows: it would close the cursor of a streamed query of the same session
    if not results:
        return
    upsert_results(session, results)
    session.commit()


def upsert_results(session, results: list[ScreenshotResult]) -> None:
    """Insert or update the rows, without committing (to write them in the caller's transaction)."""
    if not results:
        return
    rows = [r.__dict__ for r in results]
    stmt = insert(Ad_Screenshot).values(rows)
    stmt = stmt.on_conflict_do_update(
        index_elements=["target_type", "target_id"],
        set_={
            "ad_id": stmt.excluded.ad_id,
            "status": stmt.excluded.status,
            "source": stmt.excluded.source,
            "image_url": stmt.excluded.image_url,
            "frame_offsets_sec": stmt.excluded.frame_offsets_sec,
            "nb_frames": stmt.excluded.nb_frames,
            "details": stmt.excluded.details,
            "updated_at": func.now(),
        },
    )
    session.execute(stmt)


async def _upload_mosaic(
    fs: s3fs.S3FileSystem, local_path: str, target_type: str, target_id: str
) -> str:
    await fs._put_file(
        local_path,
        screenshot_s3_key(target_type, target_id),
        ACL=SCREENSHOT_ACL,
        ContentType="image/jpeg",
    )
    return screenshot_public_url(target_type, target_id)


async def _mosaic_from_frames(
    fs: s3fs.S3FileSystem,
    frames: list[tuple[str, float] | None],
    work_dir: str,
    target_type: str,
    target_id: str,
) -> tuple[str, int]:
    """Extract each (video path, offset) frame, tile them and upload the mosaic.

    Returns the image url and the number of frames found (a frame outside its video, or without a
    video, is a black tile).
    """
    frame_paths = []
    for i, frame in enumerate(frames):
        frame_path = os.path.join(work_dir, f"frame_{i:03d}.jpg")
        if frame is not None and await extract_frame(frame[0], frame[1], frame_path):
            frame_paths.append(frame_path)
        else:
            frame_paths.append(None)

    nb_frames = sum(p is not None for p in frame_paths)
    if nb_frames == 0:
        raise RuntimeError("no frame could be extracted from the video")

    mosaic_path = os.path.join(work_dir, "mosaic.jpg")
    await build_mosaic(frame_paths, os.path.join(work_dir, "tiles"), mosaic_path)
    return await _upload_mosaic(fs, mosaic_path, target_type, target_id), nb_frames


def export_margin_sec(
    ad_duration_sec: float,
    first_detection_date: datetime,
    video_duration_sec: float | None,
) -> float:
    """Margin the exportation (s02) put before (and after) the ad in raw.mp4, in seconds.

    It changed over time (MARGIN_ON_MEDIA_EXPORT_HISTORY, 1s then 0.1s). The detection date gives the
    margin of the first export, but an ad exported later (merged ad, mp4 exported again) has the
    margin of its export: when the video duration is known, the margin of the history closest to
    (video duration - ad duration) / 2 is used, the detection date otherwise.
    """
    known_margins = {m.total_seconds() for _, m in MARGIN_ON_MEDIA_EXPORT_HISTORY}
    if video_duration_sec is not None:
        measured = (video_duration_sec - ad_duration_sec) / 2
        return min(known_margins, key=lambda m: abs(m - measured))
    margin = get_margin_from_detection_date(first_detection_date)
    return margin.total_seconds() if margin is not None else 0.0


def _ad_result(ad_id: str, duration_sec: float) -> ScreenshotResult:
    return ScreenshotResult(
        target_type="ad",
        target_id=ad_id,
        ad_id=ad_id,
        status="done",
        source="ad_export",
        frame_offsets_sec=frame_offsets(duration_sec),
    )


async def screenshot_ad_from_video(
    fs: s3fs.S3FileSystem,
    ad_id: str,
    duration_sec: float,
    video_path: str,
    margin_sec: float,
    work_dir: str,
) -> ScreenshotResult:
    """Mosaic of the ad from a local copy of its exported video (raw.mp4), which starts margin_sec
    before the ad. Used by the exportation (s02) right after it cuts the video, and by screenshot_ad.

    Never raises: a failure gives an `error` result, so that the caller's own work goes on.
    work_dir receives the frames and the mosaic; the caller deletes it.
    """
    result = _ad_result(ad_id, duration_sec)
    try:
        frames = [
            (video_path, margin_sec + offset) for offset in result.frame_offsets_sec
        ]
        result.image_url, result.nb_frames = await _mosaic_from_frames(
            fs, frames, work_dir, "ad", ad_id
        )
        result.details = {"margin_sec": margin_sec}
    except Exception as e:
        logger.error(f"Failed to screenshot ad {ad_id}: {e}")
        result.status = "error"
        result.details = {"error": str(e)[:2000]}
    return result


def source_positions(
    offsets: list[float], merged_duration_sec: float, sources: list[SourceAd]
) -> list[tuple[int, float]]:
    """(index of the source, offset in the source) of each offset of the merged ad. The sources are
    put end to end, scaled to the duration of the merged ad: the gaps between the pieces (short
    segments of the merge) are not known, so a frame can be off by as much as them."""
    total = sum(s.duration_sec for s in sources)
    scale = total / merged_duration_sec if merged_duration_sec > 0 else 1.0
    positions = []
    for offset in offsets:
        t = min(offset * scale, total)
        start = 0.0
        for i, source in enumerate(sources):
            if t < start + source.duration_sec or i == len(sources) - 1:
                positions.append((i, min(t - start, source.duration_sec)))
                break
            start += source.duration_sec
    return positions


async def screenshot_merged_ad_from_sources(
    fs: s3fs.S3FileSystem,
    ad_id: str,
    duration_sec: float,
    sources: list[SourceAd],
    work_dir: str,
) -> ScreenshotResult:
    """Mosaic of a merged ad from the videos of the ads it was merged from (ads/<id>/raw.mp4 of each
    piece), for a merged ad without its own video: the frames are taken at the same offsets as for
    any ad of this duration (frame_offsets), mapped to the pieces by source_positions. A piece
    without video gives black tiles; no video at all gives missing_source."""
    result = _ad_result(ad_id, duration_sec)
    result.source = "merged_sources"
    videos: dict[int, tuple[str, float]] = {}  # source index -> (video path, margin)
    missing = []
    for i, source in enumerate(sources):
        video_path = os.path.join(work_dir, f"source_{i}.mp4")
        try:
            await fs._get_file(ad_media_s3_key(source.ad_id, "mp4"), video_path)
        except FileNotFoundError:
            missing.append(source.ad_id)
            continue
        margin = export_margin_sec(
            source.duration_sec,
            source.first_detection_date,
            await video_duration(video_path),
        )
        videos[i] = (video_path, margin)
    result.details = {
        "sources": [s.ad_id for s in sources],
        "missing_sources": missing,
    }
    if not videos:
        result.status = "missing_source"
        return result
    frames = []
    for i, offset in source_positions(result.frame_offsets_sec, duration_sec, sources):
        frames.append((videos[i][0], videos[i][1] + offset) if i in videos else None)
    result.image_url, result.nb_frames = await _mosaic_from_frames(
        fs, frames, work_dir, "ad", ad_id
    )
    return result


async def screenshot_ad(
    fs: s3fs.S3FileSystem,
    ad_id: str,
    duration_sec: float,
    first_detection_date: datetime,
    sources: list[SourceAd] | None = None,
) -> ScreenshotResult:
    """Mosaic of the ad, from the video saved by the exportation (s02): ads/<ad_id>/raw.mp4.

    The exportation makes the mosaic of the ads it exports; this catches up the others (exported
    before, or whose mosaic failed). With sources (a merged ad, Filters.merged_from_sources), an ad
    without its own video gets the mosaic of the videos of its pieces.
    """
    work_dir = tempfile.mkdtemp(dir=LOCAL_CACHE_DIR)
    try:
        video_path = os.path.join(work_dir, "raw.mp4")
        try:
            await fs._get_file(ad_media_s3_key(ad_id, "mp4"), video_path)
        except FileNotFoundError:
            if sources:
                return await screenshot_merged_ad_from_sources(
                    fs, ad_id, duration_sec, sources, work_dir
                )
            result = _ad_result(ad_id, duration_sec)
            result.status = "missing_source"
            result.details = {"missing": ad_media_s3_key(ad_id, "mp4")}
            return result

        # raw.mp4 starts a margin before the occurrence it was cut from
        margin = export_margin_sec(
            duration_sec, first_detection_date, await video_duration(video_path)
        )
        return await screenshot_ad_from_video(
            fs, ad_id, duration_sec, video_path, margin, work_dir
        )
    except Exception as e:
        logger.error(f"Failed to screenshot ad {ad_id}: {e}")
        result = _ad_result(ad_id, duration_sec)
        result.status = "error"
        result.details = {"error": str(e)[:2000]}
        return result
    finally:
        shutil.rmtree(work_dir, ignore_errors=True)


async def _screenshot_occurrence(
    fs: s3fs.S3FileSystem,
    occurrence,
    positions: list[tuple[datetime, float]],
    offsets: list[float],
    parts: dict[datetime, dict[str, str]],
) -> ScreenshotResult:
    result = ScreenshotResult(
        target_type="occurrence",
        target_id=occurrence.id,
        ad_id=occurrence.ad_id,
        status="done",
        source="mediatree_archive",
        frame_offsets_sec=offsets,
    )
    work_dir = tempfile.mkdtemp(dir=LOCAL_CACHE_DIR)
    try:
        frames = [
            (parts[part_start]["mp4"], offset_in_part) if part_start in parts else None
            for part_start, offset_in_part in positions
        ]
        result.image_url, result.nb_frames = await _mosaic_from_frames(
            fs, frames, work_dir, "occurrence", occurrence.id
        )
    except Exception as e:
        logger.error(f"Failed to screenshot occurrence {occurrence.id}: {e}")
        result.status = "error"
        result.details = {"error": str(e)[:2000]}
    finally:
        shutil.rmtree(work_dir, ignore_errors=True)
    return result


async def screenshot_occurrence_group(
    fs: s3fs.S3FileSystem,
    channel: str,
    occurrences: list,
    semaphore: asyncio.Semaphore,
) -> list[ScreenshotResult]:
    """Mosaics of the occurrences of one channel and day, from the 2-minutes mediatree archives.

    The archives are first listed: an occurrence whose frames fall in an archive missing from the
    bucket is marked missing_source without downloading anything. The archives of the other
    occurrences are downloaded once for the whole group.
    """
    results = []
    planned = []
    available_by_day: dict[date, set[datetime]] = {}
    for occurrence in occurrences:
        occurrence_start = occurrence.occurrence_date.replace(tzinfo=ZoneInfo("UTC"))
        offsets = frame_offsets(occurrence.duration_sec)
        positions = frame_positions_in_parts(occurrence_start, offsets)

        needed_parts = {part_start for part_start, _ in positions}
        for day in {p.date() for p in needed_parts} - available_by_day.keys():
            available_by_day[day] = await list_available_part_starts(fs, channel, day)
        missing_parts = sorted(
            p for p in needed_parts if p not in available_by_day[p.date()]
        )

        if missing_parts:
            results.append(
                ScreenshotResult(
                    target_type="occurrence",
                    target_id=occurrence.id,
                    ad_id=occurrence.ad_id,
                    status="missing_source",
                    source="mediatree_archive",
                    frame_offsets_sec=offsets,
                    details={"missing_parts": [p.isoformat() for p in missing_parts]},
                )
            )
        else:
            planned.append((occurrence, positions, offsets))

    if not planned:
        return results

    part_starts = {p for _, positions, _ in planned for p, _ in positions}
    local_dir = tempfile.mkdtemp(dir=LOCAL_CACHE_DIR, prefix=f"{channel}_")
    try:
        parts = await download_media_parts(
            fs,
            channel,
            part_starts,
            local_dir,
            formats=("mp4",),
            max_concurrent_downloads=MAX_CONCURRENT_JOBS,
            disable_progress=True,
        )

        async def _limited(occurrence, positions, offsets):
            async with semaphore:
                return await _screenshot_occurrence(
                    fs, occurrence, positions, offsets, parts
                )

        results += await asyncio.gather(
            *(_limited(*p) for p in planned), return_exceptions=False
        )
    finally:
        cleanup_day_media_parts(local_dir)
    return results


def iter_occurrences_by_channel_day(session, query, page_size: int = 1000):
    """Stream the occurrences of the query (ordered by channel and date) from Postgres with a
    server-side cursor, one (channel, UTC day) group at a time: only one group is held in memory.
    The UTC day matches how mediatree lays out its bucket.
    """
    result = session.execute(query, execution_options={"stream_results": True})
    current_key = None
    current_group = []
    for occurrence in result.yield_per(page_size):
        key = (occurrence.channel_name, occurrence.occurrence_date.date())
        if current_key is not None and key != current_key:
            yield current_key, current_group
            current_group = []
        current_key = key
        current_group.append(occurrence)
    if current_group:
        yield current_key, current_group


def _log_counts(label: str, statuses: list[str]) -> None:
    counts: dict[str, int] = {}
    for status in statuses:
        counts[status] = counts.get(status, 0) + 1
    logger.info(f"{label}: {counts}")


def merge_sources(session, ad_ids: list[str]) -> dict[str, list[SourceAd]]:
    """Merged ad id -> the ads it was merged from, in broadcast order (advertising.ad_merge, whatever
    the status of the merge)."""
    merges = session.execute(
        select(Ad_Merge.merged_ad_id, Ad_Merge.source_ad_ids).where(
            Ad_Merge.merged_ad_id.in_(ad_ids)
        )
    ).all()
    source_ids = {i for _, ids in merges for i in ids}
    ads = {
        a.id: SourceAd(a.id, a.duration_sec, a.first_detection_date)
        for a in session.execute(
            select(Ad.id, Ad.duration_sec, Ad.first_detection_date).where(
                Ad.id.in_(source_ids)
            )
        ).all()
    }
    return {
        merged_ad_id: [ads[i] for i in ids if i in ads] for merged_ad_id, ids in merges
    }


async def run_ads(session, fs: s3fs.S3FileSystem, filters: Filters) -> None:
    ads = session.execute(ads_query(filters)).all()
    logger.info(f"{len(ads)} ads to screenshot")
    sources = (
        merge_sources(session, [ad[0] for ad in ads])
        if filters.merged_from_sources and ads
        else {}
    )

    semaphore = asyncio.Semaphore(MAX_CONCURRENT_JOBS)
    progress = interactive_tqdm(total=len(ads), desc="Screenshots of ads")
    all_results = []

    async def _limited(ad_id, duration_sec, first_detection_date):
        async with semaphore:
            result = await screenshot_ad(
                fs, ad_id, duration_sec, first_detection_date, sources.get(ad_id)
            )
            progress.count(result.status)
            progress.update(1)
            return result

    try:
        for i in range(0, len(ads), BATCH_SIZE):
            batch = ads[i : i + BATCH_SIZE]
            results = await asyncio.gather(*(_limited(*ad) for ad in batch))
            save_results(session, results)
            all_results += [r.status for r in results]
    finally:
        progress.close()
    _log_counts("Ads", all_results)


def occurrence_batches(session, filters: Filters) -> list[Filters]:
    """Filters of the successive passes over the occurrences.

    With a date window (START_DATE / END_DATE), one pass over every occurrence of the window, one
    (channel, day) group at a time: each mediatree archive is downloaded once. Without one (catch-up
    of the whole history), batches of ADS_PER_OCCURRENCE_BATCH ads, the longest cumulated broadcast
    time first, so that their checks are complete first; an archive shared by two batches is then
    downloaded twice.
    """
    if filters.start_date or filters.end_date:
        return [filters]
    ranked_ad_ids = session.execute(ranked_ad_ids_query(filters)).scalars().all()
    logger.info(
        f"{len(ranked_ad_ids)} ads by batches of {ADS_PER_OCCURRENCE_BATCH}, "
        "the most broadcast first"
    )
    return [
        replace(filters, ad_ids=ranked_ad_ids[i : i + ADS_PER_OCCURRENCE_BATCH])
        for i in range(0, len(ranked_ad_ids), ADS_PER_OCCURRENCE_BATCH)
    ]


async def run_occurrences(
    read_session, write_session, fs: s3fs.S3FileSystem, filters: Filters
) -> None:
    """Screenshot the occurrences, pass by pass (see occurrence_batches), one (channel, day) group at
    a time within a pass."""
    total = write_session.execute(
        select(func.count()).select_from(occurrences_query(filters).subquery())
    ).scalar()
    if filters.limit is not None:
        total = min(total, filters.limit)
    logger.info(f"{total} occurrences to screenshot")

    semaphore = asyncio.Semaphore(MAX_CONCURRENT_JOBS)
    progress = interactive_tqdm(total=total, desc="Screenshots of occurrences")
    all_results = []
    try:
        for batch_filters in occurrence_batches(write_session, filters):
            remaining = (
                None if filters.limit is None else filters.limit - len(all_results)
            )
            if remaining is not None and remaining <= 0:
                break
            groups = iter_occurrences_by_channel_day(
                read_session, occurrences_query(replace(batch_filters, limit=remaining))
            )
            for (channel, _), group in groups:
                results = await screenshot_occurrence_group(
                    fs, channel, group, semaphore
                )
                # written with another session: a commit would close the streaming cursor
                save_results(write_session, results)
                for r in results:
                    progress.count(r.status)
                progress.update(len(results))
                all_results += [r.status for r in results]
    finally:
        progress.close()
    _log_counts("Occurrences", all_results)


async def run_ads_by_ids(
    ad_ids: list[str], merged_from_sources: bool = False, batch_size: int = 1000
) -> None:
    """Mosaics of these ads, whatever their classification, the missing_source ones retried: for a
    script that needs the mosaics of a list of ads (s04_consolidation/duplicate_ads)."""
    os.makedirs(LOCAL_CACHE_DIR, exist_ok=True)
    fs = get_s3_filesystem()
    with get_db_session() as session:
        for start in range(0, len(ad_ids), batch_size):
            await run_ads(
                session,
                fs,
                Filters(
                    ad_ids=ad_ids[start : start + batch_size],
                    prediction_statuses=None,
                    retry_missing=True,
                    merged_from_sources=merged_from_sources,
                ),
            )


async def run(filters: Filters, targets: set[str]) -> None:
    os.makedirs(LOCAL_CACHE_DIR, exist_ok=True)
    # The mediatree bucket and the advertising bucket share the endpoint and credentials
    fs = get_s3_filesystem()
    with get_db_session() as read_session, get_db_session() as write_session:
        if "ads" in targets:
            await run_ads(write_session, fs, filters)
        if "occurrences" in targets:
            await run_occurrences(read_session, write_session, fs, filters)


def _parse_date(name: str) -> datetime | None:
    value = os.environ.get(name)
    if not value:
        return None
    return datetime.fromisoformat(value).replace(tzinfo=ZoneInfo("Europe/Paris"))


def filters_from_env() -> Filters:
    statuses = os.environ.get("PREDICTION_STATUSES", "classified")
    if statuses == "all":
        prediction_statuses = None
    elif statuses == "classified":
        # same statuses as analytics.publicites: the ads whose metadata is shown in Metabase
        prediction_statuses = FINAL_PREDICTION_STATUSES
    else:
        prediction_statuses = tuple(s.strip() for s in statuses.split(","))

    limit = os.environ.get("LIMIT")
    # CHANNEL (one channel) kept for the jobs already set up with it
    channels = [
        c.strip()
        for c in f"{os.environ.get('CHANNELS', '')},{os.environ.get('CHANNEL', '')}".split(
            ","
        )
        if c.strip()
    ]
    return Filters(
        start_date=_parse_date("START_DATE"),
        end_date=_parse_date("END_DATE"),
        channels=channels,
        ad_ids=[
            a.strip() for a in os.environ.get("AD_IDS", "").split(",") if a.strip()
        ],
        prediction_statuses=prediction_statuses,
        limit=int(limit) if limit else None,
        occurrences_from=_parse_date("OCCURRENCES_FROM"),
        retry_missing=os.environ.get("RETRY_MISSING", "false").lower() == "true",
        merged_from_sources=os.environ.get("MERGED_FROM_SOURCES", "false").lower()
        == "true",
    )


if __name__ == "__main__":
    getLogger()
    sentry_init()

    # the ad mosaics are made by the exportation (s02_exportation) and run_ads_by_ids:
    # TARGETS=ads,occurrences only for a catch-up of the ads
    targets = {t.strip() for t in os.environ.get("TARGETS", "occurrences").split(",")}
    asyncio.run(run(filters_from_env(), targets))
