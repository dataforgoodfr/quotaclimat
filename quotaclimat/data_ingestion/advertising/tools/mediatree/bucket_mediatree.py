import asyncio
import logging
import os
import shutil
import tarfile
import tempfile
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

import s3fs
from dotenv import load_dotenv

from ..interactive_tqdm import interactive_tqdm
from . import overlay_correction

logger = logging.getLogger(__name__)

load_dotenv()

ACCESS_KEY = os.environ.get("BUCKET")
SECRET_KEY = os.environ.get("BUCKET_SECRET")
BUCKET_NAME = os.environ.get("MEDIATREE_BUCKET_NAME", "mediatree-videos-prod")
REGION = "fr-par"
ENDPOINT_URL = f"https://s3.{REGION}.scw.cloud"
AD_S3_PREFIX = "ads"
# Storage class of the archives moved to cold storage by mediatree/bucket_videos/bucket_retention: not downloadable
GLACIER_STORAGE_CLASS = "GLACIER"

# libx264 settings of the videos cut or rebuilt for the ads. The default preset (medium) took most of the
# CPU of the exportation; veryfast encodes ~40% faster for a file of about the same size. Each ffmpeg is
# limited to a few threads so that the concurrent exports share the CPUs of the job instead of each one
# starting a thread per CPU (and their buffers, which count in the memory of a Scaleway job).
VIDEO_PRESET = os.environ.get("VIDEO_PRESET", "veryfast")
FFMPEG_THREADS = os.environ.get("FFMPEG_THREADS", "2")
VIDEO_ENCODER_ARGS = [
    "-c:v",
    "libx264",
    "-preset",
    VIDEO_PRESET,
    "-threads",
    FFMPEG_THREADS,
]

# Our channel name -> name of its folder and files in mediatree's bucket, when they differ
MEDIATREE_CHANNEL_MAPPING = {"sud-radio": "sudradio"}

# For a while, mediatree sent fr3-idf (France 3 Paris Île-de-France) in the folder of
# france3 (the national channel). A day without any fr3-idf file is read from france3.
MEDIATREE_CHANNEL_FALLBACKS = {"fr3-idf": ["france3"]}


def _mediatree_channels(channel: str) -> list[str]:
    """Names of the bucket folders holding `channel`, the usual one first."""
    return [
        MEDIATREE_CHANNEL_MAPPING.get(channel, channel),
        *MEDIATREE_CHANNEL_FALLBACKS.get(channel, []),
    ]


def get_s3_filesystem(**kwargs) -> s3fs.S3FileSystem:
    """`kwargs` go to `s3fs.S3FileSystem` (e.g. `asynchronous`, `skip_instance_cache`).

    The instance cache is skipped by default: a cached instance keeps the aiohttp
    session of the event loop it was first used in, so the next `asyncio.run` of the
    same process (the next channel of a detection run) fails with "Event loop is closed".
    """
    kwargs.setdefault("skip_instance_cache", True)
    return s3fs.S3FileSystem(
        key=ACCESS_KEY,
        secret=SECRET_KEY,
        client_kwargs={"endpoint_url": ENDPOINT_URL, "region_name": REGION},
        **kwargs,
    )


def _get_s3_folder(mediatree_channel: str, day: date) -> str:
    # /mediatree-videos-prod/output/franceinfotv/2026/09/07/
    return f"/{BUCKET_NAME}/output/{mediatree_channel}/{day.strftime('%Y/%m/%d')}"


def _get_s3_file_basename(
    mediatree_channel: str, start_date: datetime, end_date: datetime
) -> str:
    # franceinfotv_2026-09-07T04-36-00Z_2026-09-07T04-38-00Z.tar
    start_date_utc = start_date.astimezone(tz=ZoneInfo("UTC"))
    end_date_utc = end_date.astimezone(tz=ZoneInfo("UTC"))
    return f"{mediatree_channel}_{start_date_utc.strftime('%Y-%m-%dT%H-%M-%SZ')}_{end_date_utc.strftime('%Y-%m-%dT%H-%M-%SZ')}"


def _get_s3_archive_keys_for_part(
    channel: str, start_date: datetime, end_date: datetime
) -> list[str]:
    # /mediatree-videos-prod/output/franceinfotv/2026/09/07/franceinfotv_2026-09-07T04-36-00Z_2026-09-07T04-38-00Z.tar
    # One key per folder that may hold the channel, the usual one first

    keys = []
    for mediatree_channel in _mediatree_channels(channel):
        folder = _get_s3_folder(mediatree_channel, start_date.date())
        basename = _get_s3_file_basename(mediatree_channel, start_date, end_date)
        keys.append(f"{folder}/{basename}.tar")
    return keys


async def _ls_day_archives(
    fs: s3fs.S3FileSystem,
    channel: str,
    day: date,
    refresh: bool = False,
    readable_only: bool = False,
) -> list[str]:
    """Keys of the 2-minutes archives of `channel` on `day` (UTC calendar date). When the
    usual folder has none, the fallback folders are tried (see MEDIATREE_CHANNEL_FALLBACKS).
    Raises FileNotFoundError when no folder exists for that day.

    With `readable_only`, archives in the GLACIER storage class (moved there by
    `mediatree.bucket_videos.bucket_retention` after a few months) are left out: they cannot be downloaded
    without being restored first.
    """
    usual_channel, *fallbacks = _mediatree_channels(channel)
    folder_found = False
    for mediatree_channel in [usual_channel, *fallbacks]:
        try:
            folder = _get_s3_folder(mediatree_channel, day)
            if readable_only:
                entries = await fs._ls(folder, detail=True, refresh=refresh)
                keys = [
                    entry["name"]
                    for entry in entries
                    if entry.get("StorageClass") != GLACIER_STORAGE_CLASS
                ]
            else:
                keys = await (
                    fs._ls(folder, refresh=True) if refresh else fs._ls(folder)
                )
        except FileNotFoundError:
            continue
        folder_found = True
        keys = [key for key in keys if key.endswith(".tar")]
        if keys:
            if mediatree_channel != usual_channel:
                logger.warning(
                    f"No {usual_channel} file on {day}, using the {mediatree_channel} folder"
                )
            return keys

    if not folder_found:
        raise FileNotFoundError(f"No mediatree folder for {channel} on {day}")
    return []


def get_datetime_from_basename(basename: str) -> datetime:
    # franceinfotv_2026-09-07T04-36-00Z_2026-09-07T04-38-00Z.tar
    # Extract the start and end datetime from the basename
    channel, start_str, end_str = basename.split("_")
    start_dt = datetime.strptime(start_str, "%Y-%m-%dT%H-%M-%SZ").replace(
        tzinfo=ZoneInfo("UTC")
    )
    end_dt = datetime.strptime(end_str, "%Y-%m-%dT%H-%M-%SZ").replace(
        tzinfo=ZoneInfo("UTC")
    )
    return start_dt, end_dt


def _floor_to_2_minutes(dt: datetime) -> datetime:
    """Round down to the start of the 2-minutes interval containing dt."""
    return dt.replace(minute=dt.minute - dt.minute % 2, second=0, microsecond=0)


def _split_segment_into_parts(
    start_date: datetime, end_date: datetime
) -> list[tuple[datetime, datetime]]:
    """Return a list of start and end dates for each 2-minutes file that covers the given segment.

    Start and end are aligned to the enclosing 2-minutes interval, so the segment is never
    truncated: e.g. 00:05 -> 00:04, and an end date already at 00:06 stays at 00:06.
    """
    aligned_start = _floor_to_2_minutes(start_date)

    part_start_dates = []
    current_start_dt = aligned_start
    while current_start_dt < end_date:
        part_start_dates.append(current_start_dt)
        current_start_dt += timedelta(minutes=2)

    return [(start, start + timedelta(minutes=2)) for start in part_start_dates]


def _extract_audio_from_archive(
    archive_path: str, dest_dir: str, audio_name: str
) -> str:
    # Each tar also contains per-part thumbnail jpgs and an mp4; extract only the mp3
    # rather than everything, so callers sharing one dest_dir across many tars don't
    # get flooded with unrelated files.
    with tarfile.open(archive_path) as tar:
        tar.extract(audio_name, dest_dir, filter="data")

    return os.path.join(dest_dir, audio_name)


async def _download_part(fs: s3fs.S3FileSystem, s3_key: str, dest_dir: str) -> str:
    basename = os.path.basename(s3_key)
    archive_path = os.path.join(dest_dir, basename)
    try:
        await fs._get_file(s3_key, archive_path)
    except Exception as e:
        logger.error(f"Error downloading {s3_key} from S3: {e}")
        raise

    extract_dir = os.path.join(dest_dir, os.path.splitext(basename)[0])
    audio_name = f"{os.path.splitext(basename)[0]}.mp3"
    os.makedirs(extract_dir, exist_ok=True)
    part_path = await asyncio.to_thread(
        _extract_audio_from_archive, archive_path, extract_dir, audio_name
    )
    return part_path


async def _download_and_extract_audio(
    fs: s3fs.S3FileSystem, s3_key: str, archive_dir: str, audio_dir: str
) -> str:
    basename = os.path.basename(s3_key)
    archive_path = os.path.join(archive_dir, basename)
    try:
        await fs._get_file(s3_key, archive_path)
    except Exception as e:
        logger.error(f"Error downloading {s3_key} from S3: {e}")
        raise

    audio_name = f"{os.path.splitext(basename)[0]}.mp3"
    try:
        return await asyncio.to_thread(
            _extract_audio_from_archive, archive_path, audio_dir, audio_name
        )
    finally:
        os.remove(archive_path)


async def list_channels(fs: s3fs.S3FileSystem) -> list[str]:
    """Return every channel that has a folder in mediatree's bucket, with our channel names."""
    our_channel_names = {v: k for k, v in MEDIATREE_CHANNEL_MAPPING.items()}
    folders = await fs._ls(f"/{BUCKET_NAME}/output")
    return sorted(
        our_channel_names.get(name, name)
        for name in (folder.rstrip("/").split("/")[-1] for folder in folders)
    )


async def list_days_parts(
    fs: s3fs.S3FileSystem, channel: str, days: list[date]
) -> list[tuple[datetime, datetime]]:
    """Return the UTC (start, end) of every 2-minutes archive present in the bucket for
    `channel` on each of `days` (UTC calendar dates), without downloading anything.
    A day without any folder is treated as empty rather than as an error.
    """

    async def _ls_day(day: date) -> list[str]:
        try:
            return await _ls_day_archives(fs, channel, day)
        except FileNotFoundError:
            return []

    keys_per_day = await asyncio.gather(*(_ls_day(day) for day in days))
    return sorted(
        get_datetime_from_basename(os.path.splitext(os.path.basename(key))[0])
        for keys in keys_per_day
        for key in keys
    )


async def list_days_archives(
    fs: s3fs.S3FileSystem,
    channel: str,
    days: list[date],
    only_parts: set[tuple[datetime, datetime]] | None = None,
) -> list[str]:
    """S3 keys of the 2-minutes tar archives for `channel` on each of `days` (UTC
    calendar dates, matching how mediatree lays out its S3 bucket), sorted
    chronologically, without downloading them.

    With `only_parts` (UTC (start, end) of 2-minutes parts), archives that are not in
    this set are skipped. A day without any folder is treated as empty.
    """

    async def _ls_day(day: date) -> list[str]:
        try:
            return await _ls_day_archives(fs, channel, day)
        except FileNotFoundError:
            logger.warning(f"No folder in mediatree's bucket for {channel} on {day}")
            return []

    keys_per_day = await asyncio.gather(*(_ls_day(day) for day in days))
    s3_keys = sorted(key for keys in keys_per_day for key in keys)
    if only_parts is not None:
        listed = len(s3_keys)
        s3_keys = [key for key in s3_keys if archive_part(key) in only_parts]
        logger.info(
            f"{len(s3_keys)} of the {listed} archives listed for {channel} are kept, "
            f"{listed - len(s3_keys)} are outside the expected parts"
        )
    return s3_keys


def archive_part(s3_key: str) -> tuple[datetime, datetime]:
    """UTC (start, end) of the part of an archive key."""
    return get_datetime_from_basename(os.path.splitext(os.path.basename(s3_key))[0])


def archive_audio_path(s3_key: str, dest_dir: str) -> str:
    """Local path of the mp3 that `download_audio_archives` extracts from an archive."""
    return os.path.join(
        dest_dir, f"{os.path.splitext(os.path.basename(s3_key))[0]}.mp3"
    )


async def download_audio_archives(
    fs: s3fs.S3FileSystem,
    s3_keys: list[str],
    dest_dir: str,
    max_concurrent_downloads: int = 10,
    disable_progress: bool = False,
    skip_failures: bool = False,
) -> list[str]:
    """Download the given tar archives and extract each one's mp3 into `dest_dir`
    (at `archive_audio_path`). Only the extracted mp3s are kept; the tar archives
    themselves are discarded once extracted. Parts whose mp3 is already present in
    `dest_dir` are left untouched rather than re-downloaded.

    Returns the mp3 path of every part, in the order of `s3_keys`. With
    `skip_failures`, an archive that fails is logged and left out instead of failing
    every download.
    """
    os.makedirs(dest_dir, exist_ok=True)
    inflight = asyncio.Semaphore(max_concurrent_downloads)

    progress = interactive_tqdm(
        total=len(s3_keys),
        desc="Downloading mediatree parts",
        unit="file",
        disable=disable_progress,
    )

    async def _bounded_download(s3_key: str, archive_dir: str) -> str | None:
        audio_path = archive_audio_path(s3_key, dest_dir)
        try:
            if os.path.isfile(audio_path):
                progress.count("cached")
                return audio_path

            async with inflight:
                result = await _download_and_extract_audio(
                    fs, s3_key, archive_dir, dest_dir
                )
                progress.count("downloaded")
                return result
        except Exception as e:
            if not skip_failures:
                raise
            logger.warning(f"Skipping missing/unreadable part {s3_key}: {e}")
            progress.count("failed")
            return None
        finally:
            progress.update(1)

    try:
        with tempfile.TemporaryDirectory(dir=dest_dir) as archive_dir:
            paths = await asyncio.gather(
                *(_bounded_download(s3_key, archive_dir) for s3_key in s3_keys)
            )
            return [path for path in paths if path is not None]
    finally:
        progress.close()


async def download_days_audio_parts(
    fs: s3fs.S3FileSystem,
    channel: str,
    days: list[date],
    dest_dir: str,
    max_concurrent_downloads: int = 10,
    only_parts: set[tuple[datetime, datetime]] | None = None,
) -> list[str]:
    """Download every 2-minutes archive for `channel` on each of `days` (see
    `list_days_archives`) and extract each one's mp3 into `dest_dir` (see
    `download_audio_archives`). Returns the mp3 paths, sorted chronologically.
    """
    s3_keys = await list_days_archives(fs, channel, days, only_parts)
    return await download_audio_archives(
        fs, s3_keys, dest_dir, max_concurrent_downloads
    )


async def _run_ffmpeg_tool(*args: str) -> tuple[int, str, str]:
    process = await asyncio.create_subprocess_exec(
        *args,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    stdout, stderr = await process.communicate()
    return (
        process.returncode,
        stdout.decode(errors="replace"),
        stderr.decode(errors="replace"),
    )


async def _probed_as_mp3(path: str) -> bool:
    """Whether ffmpeg, guessing the format from the content, reads `path` as mp3.

    A sound mp3 of mediatree can hold, in its audio data, bytes that look like the start of a
    CAVS video (00 00 01 B0 ...): ffmpeg then takes it for a `cavsvideo` without audio, and a
    merge fails with "Output file #0 does not contain any stream" (tf1 2026-11-04 19:40 UTC).
    """
    returncode, stdout, _ = await _run_ffmpeg_tool(
        "ffprobe",
        "-v",
        "error",
        "-show_entries",
        "format=format_name",
        "-of",
        "csv=p=0",
        path,
    )
    return returncode == 0 and stdout.strip() == "mp3"


async def _remux_mp3_to_mka(
    path: str, dest_dir: str, inpoint: timedelta | None = None
) -> str:
    """Copy (no re-encoding) the mp3 part `path`, read as mp3, into a Matroska file of `dest_dir`,
    whose format ffmpeg cannot mistake. Returns its path.

    `inpoint` is skipped here, by the mp3 demuxer, which cuts it exactly: the concat demuxer cuts a
    Matroska file at its clusters and would keep the audio before an inpoint longer than a frame.
    """
    mka_path = os.path.join(
        dest_dir, f"{os.path.splitext(os.path.basename(path))[0]}.mka"
    )
    returncode, _, stderr = await _run_ffmpeg_tool(
        "ffmpeg",
        "-v",
        "error",
        "-y",
        "-f",
        "mp3",
        *(["-ss", str(inpoint.total_seconds())] if inpoint else []),
        "-i",
        path,
        "-c",
        "copy",
        mka_path,
    )
    if returncode != 0:
        raise RuntimeError(f"ffmpeg failed to remux {path} to Matroska: {stderr}")
    return mka_path


async def _merge_audio_parts(
    part_paths: list[str],
    output_path: str,
    trim_start: timedelta,
    trim_duration: timedelta,
) -> None:
    """Losslessly concatenate audio parts (in order) into a single file.

    Uses ffmpeg's concat demuxer rather than raw byte concatenation, which can
    introduce glitches/gaps at part boundaries for compressed formats like mp3.
    Every part but the first has its leading encoder-delay frame, plus any detected
    duplicate audio, skipped via the demuxer's `inpoint` directive for gapless joins
    (see `overlay_correction`).

    `trim_start`/`trim_duration` cut the concatenated audio down to the originally
    requested segment, since the parts cover the enclosing 2-minutes intervals and
    can therefore extend before/after the requested start/end dates.

    The concat demuxer guesses the format of each part from its content, and cannot be told it.
    When a part is not read as mp3 (see `_probed_as_mp3`), every part is first copied into
    Matroska (`_remux_mp3_to_mka`, no re-encoding), its inpoint skipped by that copy: all of them,
    since parts in different containers break the timestamps of the concatenation. Measured on
    noise, the result has the start and the length of the mp3 path to one frame (24 ms): the same
    audio with ffmpeg 6.1 and the usual inpoint (encoder delay), not bit for bit with ffmpeg 5.1
    (the images). The other merges are unchanged.
    """
    overlaps = await asyncio.gather(
        *(
            overlay_correction.detect_overlap(prev_path, next_path)
            for prev_path, next_path in zip(part_paths, part_paths[1:])
        )
    )

    total_overlap = sum(overlaps, timedelta())
    if total_overlap > timedelta():
        logger.warning(
            "Removed %.3fs of duplicate audio across %d part boundaries in %s; "
            "the merged output will fall short of the requested %.3fs by that amount.",
            total_overlap.total_seconds(),
            sum(1 for o in overlaps if o > timedelta()),
            output_path,
            trim_duration.total_seconds(),
        )

    inpoints = [None] + [overlay_correction.ENCODER_DELAY + o for o in overlaps]
    remux_dir = None
    try:
        probed = await asyncio.gather(*(_probed_as_mp3(p) for p in part_paths))
        if not all(probed):
            logger.warning(
                "%s not read as mp3 by ffmpeg: parts copied into Matroska to merge %s",
                ", ".join(p for p, ok in zip(part_paths, probed) if not ok),
                output_path,
            )
            remux_dir = tempfile.mkdtemp(
                dir=os.path.dirname(os.path.abspath(output_path)), prefix="remux_"
            )
            part_paths = await asyncio.gather(
                *(
                    _remux_mp3_to_mka(p, remux_dir, inpoint)
                    for p, inpoint in zip(part_paths, inpoints)
                )
            )
            inpoints = [None] * len(part_paths)  # already skipped

        with tempfile.NamedTemporaryFile(
            mode="w", suffix=".txt", delete=False
        ) as filelist:
            for part_path, inpoint in zip(part_paths, inpoints):
                filelist.write(f"file '{os.path.abspath(part_path)}'\n")
                if inpoint is not None:
                    filelist.write(f"inpoint {inpoint.total_seconds()}\n")
            filelist_path = filelist.name

        try:
            returncode, _, stderr = await _run_ffmpeg_tool(
                "ffmpeg",
                "-y",
                "-f",
                "concat",
                "-safe",
                "0",
                "-i",
                filelist_path,
                "-ss",
                str(trim_start.total_seconds()),
                "-t",
                str(trim_duration.total_seconds()),
                "-c",
                "copy",
                output_path,
            )
            if returncode != 0:
                raise RuntimeError(
                    f"ffmpeg failed to merge audio parts into {output_path}: {stderr}"
                )
        finally:
            os.remove(filelist_path)
    finally:
        if remux_dir is not None:
            shutil.rmtree(remux_dir, ignore_errors=True)


async def _merge_video_parts(
    part_paths: list[str],
    output_path: str,
    trim_start: timedelta,
    trim_duration: timedelta,
) -> None:
    """Concatenate video parts (in order) and trim down to the requested segment.

    Re-encodes rather than stream-copying so the trim lands on the exact requested
    boundaries instead of the nearest keyframe (VIDEO_ENCODER_ARGS: the encoding is most of
    the CPU of the exportation).
    """
    with tempfile.NamedTemporaryFile(mode="w", suffix=".txt", delete=False) as filelist:
        for part_path in part_paths:
            filelist.write(f"file '{os.path.abspath(part_path)}'\n")
        filelist_path = filelist.name

    try:
        process = await asyncio.create_subprocess_exec(
            "ffmpeg",
            "-y",
            "-f",
            "concat",
            "-safe",
            "0",
            "-i",
            filelist_path,
            "-ss",
            str(trim_start.total_seconds()),
            "-t",
            str(trim_duration.total_seconds()),
            *VIDEO_ENCODER_ARGS,
            "-c:a",
            "aac",
            output_path,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        _, stderr = await process.communicate()
        if process.returncode != 0:
            raise RuntimeError(
                f"ffmpeg failed to merge video parts into {output_path}: "
                f"{stderr.decode(errors='replace')}"
            )
    finally:
        os.remove(filelist_path)


EXPORT_MEDIA_FORMATS = ("mp3", "mp4")


def _extract_media_from_archive(
    archive_path: str, dest_dir: str, basename: str, formats: tuple[str, ...]
) -> dict[str, str]:
    paths = {}
    with tarfile.open(archive_path) as tar:
        for media_format in formats:
            member_name = f"{basename}.{media_format}"
            tar.extract(member_name, dest_dir, filter="data")
            paths[media_format] = os.path.join(dest_dir, member_name)
    return paths


async def _download_and_extract_media(
    fs: s3fs.S3FileSystem,
    s3_key: str,
    archive_dir: str,
    dest_dir: str,
    formats: tuple[str, ...],
) -> dict[str, str]:
    basename = os.path.splitext(os.path.basename(s3_key))[0]
    archive_path = os.path.join(archive_dir, os.path.basename(s3_key))
    try:
        await fs._get_file(s3_key, archive_path)
    except Exception as e:
        logger.error(f"Error downloading {s3_key} from S3: {e}")
        raise

    try:
        return await asyncio.to_thread(
            _extract_media_from_archive, archive_path, dest_dir, basename, formats
        )
    finally:
        os.remove(archive_path)


def required_part_starts(
    segments: list[tuple[datetime, datetime]],
) -> set[datetime]:
    """Return the set of 2-minutes part start datetimes covering every (start, end)
    segment, for use with `download_media_parts`.
    """
    starts: set[datetime] = set()
    for start_date, end_date in segments:
        starts.update(
            window_start
            for window_start, _ in _split_segment_into_parts(start_date, end_date)
        )
    return starts


async def download_media_parts(
    fs: s3fs.S3FileSystem,
    channel: str,
    part_starts: set[datetime],
    dest_dir: str,
    formats: tuple[str, ...] = EXPORT_MEDIA_FORMATS,
    max_concurrent_downloads: int = 10,
    disable_progress: bool = False,
    failures: dict[datetime, str] | None = None,
) -> dict[datetime, dict[str, str]]:
    """Download and extract exactly the given 2-minutes tar archives for `channel`
    (each identified by its UTC start datetime, 2-minutes aligned) into `dest_dir`,
    rather than every archive for a whole day -- see `required_part_starts` to compute
    this set from a list of ad segments, so only the parts actually needed are fetched.

    This is meant to back a short-lived local cache: call `cleanup_day_media_parts`
    once every segment needing these parts has been extracted and uploaded, rather than
    keeping the files around.

    Returns a mapping from each part's UTC start datetime to its {format: path} dict.
    With `failures`, fills it with the error of each part that could not be downloaded
    ({UTC start datetime: error}).
    """
    os.makedirs(dest_dir, exist_ok=True)
    inflight = asyncio.Semaphore(max_concurrent_downloads)

    sorted_starts = sorted(part_starts)
    progress = interactive_tqdm(
        total=len(sorted_starts),
        desc=f"Downloading {channel} parts",
        unit="file",
        disable=disable_progress,
    )

    parts: dict[datetime, dict[str, str]] = {}

    async def _download_first_existing(
        s3_keys: list[str], archive_dir: str
    ) -> dict[str, str]:
        # The part may only be in a fallback folder (see MEDIATREE_CHANNEL_FALLBACKS)
        s3_key = s3_keys[-1]
        for candidate in s3_keys[:-1]:
            if await fs._exists(candidate):
                s3_key = candidate
                break
        return await _download_and_extract_media(
            fs, s3_key, archive_dir, dest_dir, formats
        )

    async def _bounded_download(part_start: datetime, archive_dir: str) -> None:
        s3_keys = _get_s3_archive_keys_for_part(
            channel, part_start, part_start + timedelta(minutes=2)
        )
        s3_key = s3_keys[0]
        try:
            async with inflight:
                try:
                    parts[part_start] = await _download_first_existing(
                        s3_keys, archive_dir
                    )
                    progress.count("downloaded")
                except Exception as e:
                    # Some parts are legitimately absent from mediatree's bucket (e.g.
                    # short/low-priority archives that were never purchased). Leaving
                    # this part out of `parts` rather than failing the whole batch lets
                    # every other part still download, and ads that don't need this
                    # specific part still get exported -- extract_segment already
                    # treats a missing part as "can't export this ad" on its own.
                    logger.warning(f"Skipping missing/unreadable part {s3_key}: {e}")
                    if failures is not None:
                        failures[part_start] = str(e)
                    progress.count("missing")
        finally:
            progress.update(1)

    try:
        with tempfile.TemporaryDirectory(dir=dest_dir) as archive_dir:
            await asyncio.gather(
                *(_bounded_download(s, archive_dir) for s in sorted_starts)
            )
    finally:
        progress.close()

    return parts


async def list_available_part_starts(
    fs: s3fs.S3FileSystem, channel: str, day: date
) -> set[datetime]:
    """UTC start datetimes of the 2-minutes archives in the bucket for `channel` on `day`
    (UTC calendar date), without downloading them. Empty when the day folder doesn't exist.
    Archives in GLACIER are not available (see `_ls_day_archives`).
    """
    try:
        keys = await _ls_day_archives(
            fs, channel, day, refresh=True, readable_only=True
        )
    except FileNotFoundError:
        return set()

    starts = set()
    for key in keys:
        basename = os.path.basename(key)
        try:
            start_date, _ = get_datetime_from_basename(os.path.splitext(basename)[0])
        except ValueError:
            logger.warning(f"Unexpected archive name in mediatree bucket: {key}")
            continue
        starts.add(start_date)
    return starts


def cleanup_day_media_parts(dest_dir: str) -> None:
    """Delete every file downloaded/extracted by `download_media_parts` for a group."""
    shutil.rmtree(dest_dir, ignore_errors=True)


async def extract_segment(
    parts: dict[datetime, dict[str, str]],
    start_date: datetime,
    end_date: datetime,
    media_format: str,
    output_path: str,
) -> bool:
    """Extract [start_date, end_date) for `media_format` out of the downloaded parts
    (see `download_media_parts`), writing the merged/trimmed result to `output_path`.

    Returns False (and writes nothing) if any 2-minutes part covering the segment is
    missing from `parts` -- e.g. it wasn't included in the requested part_starts, or a
    part failed to download.
    """
    windows = _split_segment_into_parts(start_date, end_date)
    part_paths = []
    for window_start, _ in windows:
        part = parts.get(window_start)
        if part is None or media_format not in part:
            return False
        part_paths.append(part[media_format])

    trim_start = start_date - windows[0][0]
    trim_duration = end_date - start_date

    if media_format == "mp3":
        await _merge_audio_parts(part_paths, output_path, trim_start, trim_duration)
    elif media_format == "mp4":
        await _merge_video_parts(part_paths, output_path, trim_start, trim_duration)
    else:
        raise ValueError(f"Unsupported media format: {media_format}")

    return True
