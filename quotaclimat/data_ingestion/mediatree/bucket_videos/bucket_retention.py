"""Retention of mediatree's video bucket, by day folder (output/<channel>/YYYY/MM/DD/).

The age of a day is counted from the date of its folder (a UTC day, as mediatree lays out the bucket), not
from the upload date of its files: days copied or delivered late age like the others.

- a day older than GLACIER_AFTER_DAYS (90 by default) has its files moved to the GLACIER storage class
  (Scaleway's cold storage: cheaper, but a file must be restored before it can be read again);
- a day older than DELETE_AFTER_DAYS (366 by default) is deleted, every file of its folder.

"Older than N days" means strictly more than N days between the day of the folder and today (UTC). Only
the prefix output/ is touched, and with --channels only the listed channel folders. With
--keep-everything-since, the days from that date on are never touched, whatever their age. The files are read again from the jobs (exportation, manual corrections,
screenshots): a day in GLACIER is no longer available to them, as if its archives were gone.

Usage:
    poetry run python -m quotaclimat.data_ingestion.mediatree.bucket_videos.bucket_retention \
        [--glacier-after-days 90] [--delete-after-days 366] [--channels tf1,france2] \
        [--keep-everything-since 2026-09-01] [--dry-run]

Env vars:
    BUCKET, BUCKET_SECRET      credentials (list, copy and delete objects in the bucket)
    MEDIATREE_BUCKET_NAME      default mediatree-videos-prod
    REGION                     default fr-par
    MAX_WORKERS                days processed in parallel, default 16

The run can be restarted: a file already in GLACIER is not moved again. A copy refused because its file is
already in GLACIER (InvalidObjectState, likely a copy retried by boto3 after a first attempt that went through
with its answer lost) is checked with head_object and counted as already in GLACIER; a file listed but gone at
the time of its copy (NoSuchKey) is logged and skipped. Neither fails the day; any other refusal does. The last line of stdout is the
summary of the run, prefixed with ::windmill-result:: (shown as the result of the Windmill step).
"""

import argparse
import json
import logging
import os
import re
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import asdict, dataclass, field
from datetime import UTC, date, datetime

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
from dotenv import load_dotenv

logger = logging.getLogger(__name__)

ROOT_PREFIX = "output"
GLACIER = "GLACIER"
DELETE_BATCH_SIZE = 1000  # maximum number of keys of a DeleteObjects request
MAX_COPY_SIZE = (
    5 * 1024**3
)  # above, CopyObject is refused: a multipart copy would be needed

_YEAR = re.compile(r"^\d{4}$")
_MONTH_OR_DAY = re.compile(r"^\d{2}$")


@dataclass
class DayResult:
    channel: str
    day: date
    action: str  # "glacier" or "delete"
    files: int = 0  # files moved or deleted (or to move or delete in dry run)
    size_bytes: int = 0
    already_in_glacier: int = 0
    vanished: int = 0  # files listed but gone at the time of their copy
    error: str | None = None


@dataclass
class Summary:
    dry_run: bool
    today: str
    glacier_after_days: int
    delete_after_days: int
    keep_everything_since: str | None = None
    channels_processed: list[str] = field(default_factory=list)
    channels_not_found: list[str] = field(default_factory=list)  # asked, no folder
    channels_left_alone: list[str] = field(default_factory=list)  # folder, not asked
    days_moved_to_glacier: int = 0
    files_moved_to_glacier: int = 0
    gb_moved_to_glacier: float = 0.0
    days_deleted: int = 0
    files_deleted: int = 0
    gb_deleted: float = 0.0
    files_vanished: int = 0  # listed, gone at the time of their copy (NoSuchKey)
    errors: list[str] = field(default_factory=list)


def _client(key: str, secret: str, region: str):
    return boto3.client(
        service_name="s3",
        region_name=region,
        aws_access_key_id=key,
        aws_secret_access_key=secret,
        endpoint_url=f"https://s3.{region}.scw.cloud",
        config=Config(
            max_pool_connections=64, retries={"max_attempts": 10, "mode": "adaptive"}
        ),
    )


def _sub_folders(client, bucket: str, prefix: str) -> list[str]:
    """Names of the folders directly under `prefix` (which ends with /)."""
    names = []
    for page in client.get_paginator("list_objects_v2").paginate(
        Bucket=bucket, Prefix=prefix, Delimiter="/"
    ):
        for common in page.get("CommonPrefixes", []):
            names.append(common["Prefix"][len(prefix) :].rstrip("/"))
    return sorted(names)


def list_channels(client, bucket: str) -> list[str]:
    """Folder names under output/ (mediatree's names, e.g. sudradio)."""
    return _sub_folders(client, bucket, f"{ROOT_PREFIX}/")


def list_days(client, bucket: str, channel: str) -> list[date]:
    """Every day folder of `channel` (output/<channel>/YYYY/MM/DD/). A folder that is not a date is
    logged and left alone."""
    days = []
    channel_prefix = f"{ROOT_PREFIX}/{channel}/"
    for year in _sub_folders(client, bucket, channel_prefix):
        if not _YEAR.match(year):
            logger.warning(f"Unexpected folder left alone: {channel_prefix}{year}/")
            continue
        for month in _sub_folders(client, bucket, f"{channel_prefix}{year}/"):
            if not _MONTH_OR_DAY.match(month):
                logger.warning(
                    f"Unexpected folder left alone: {channel_prefix}{year}/{month}/"
                )
                continue
            for day in _sub_folders(client, bucket, f"{channel_prefix}{year}/{month}/"):
                try:
                    if not _MONTH_OR_DAY.match(day):
                        raise ValueError(day)
                    days.append(date(int(year), int(month), int(day)))
                except ValueError:
                    logger.warning(
                        f"Unexpected folder left alone: {channel_prefix}{year}/{month}/{day}/"
                    )
    return days


def day_prefix(channel: str, day: date) -> str:
    return f"{ROOT_PREFIX}/{channel}/{day.strftime('%Y/%m/%d')}/"


def action_for_day(
    day: date,
    today: date,
    glacier_after_days: int,
    delete_after_days: int,
    keep_everything_since: date | None = None,
) -> str | None:
    """'delete', 'glacier' or None (too recent, or kept) for a day folder."""
    if keep_everything_since is not None and day >= keep_everything_since:
        return None
    age = (today - day).days
    if age > delete_after_days:
        return "delete"
    if age > glacier_after_days:
        return "glacier"
    return None


def _list_objects(client, bucket: str, prefix: str) -> list[dict]:
    objects = []
    for page in client.get_paginator("list_objects_v2").paginate(
        Bucket=bucket, Prefix=prefix
    ):
        objects.extend(page.get("Contents", []))
    return objects


def move_day_to_glacier(
    client, bucket: str, channel: str, day: date, dry_run: bool
) -> DayResult:
    """Copy every file of the day folder onto itself with the GLACIER storage class (metadata kept)."""
    result = DayResult(channel=channel, day=day, action="glacier")
    for obj in _list_objects(client, bucket, day_prefix(channel, day)):
        if obj.get("StorageClass") == GLACIER:
            result.already_in_glacier += 1
            continue
        if obj["Size"] > MAX_COPY_SIZE:
            raise ValueError(f"{obj['Key']} is larger than 5 GB, not moved")
        if not dry_run:
            try:
                client.copy_object(
                    Bucket=bucket,
                    Key=obj["Key"],
                    CopySource={"Bucket": bucket, "Key": obj["Key"]},
                    StorageClass=GLACIER,
                    MetadataDirective="COPY",
                )
            except ClientError as e:
                outcome = _copy_error_outcome(client, bucket, obj["Key"], e)
                if outcome == "already_in_glacier":
                    result.already_in_glacier += 1
                else:
                    result.vanished += 1
                continue
        result.files += 1
        result.size_bytes += obj["Size"]
    return result


def _copy_error_outcome(client, bucket: str, key: str, error: ClientError) -> str:
    """'already_in_glacier' or 'vanished' for a copy refused by the bucket, or raise the error.

    InvalidObjectState: the source is in a cold storage class, e.g. after a retry of a copy that went through
    (the first answer lost). Accepted only if the file is really in GLACIER now.
    NoSuchKey: the file was deleted or replaced between the listing and the copy."""
    code = error.response.get("Error", {}).get("Code")
    if code == "InvalidObjectState":
        storage_class = client.head_object(Bucket=bucket, Key=key).get("StorageClass")
        if storage_class == GLACIER:
            logger.info(
                f"{key} already in GLACIER (copy retried after it went through)"
            )
            return "already_in_glacier"
        raise error
    if code == "NoSuchKey":
        logger.warning(f"{key} listed but gone at the time of its copy, skipped")
        return "vanished"
    raise error


def delete_day(
    client, bucket: str, channel: str, day: date, dry_run: bool
) -> DayResult:
    """Delete every file of the day folder."""
    result = DayResult(channel=channel, day=day, action="delete")
    objects = _list_objects(client, bucket, day_prefix(channel, day))
    for i in range(0, len(objects), DELETE_BATCH_SIZE):
        batch = objects[i : i + DELETE_BATCH_SIZE]
        if not dry_run:
            response = client.delete_objects(
                Bucket=bucket,
                Delete={"Objects": [{"Key": o["Key"]} for o in batch], "Quiet": True},
            )
            errors = response.get("Errors", [])
            if errors:
                first = errors[0]
                raise RuntimeError(
                    f"{len(errors)} files not deleted, e.g. {first.get('Key')}: "
                    f"{first.get('Code')} {first.get('Message')}"
                )
        result.files += len(batch)
        result.size_bytes += sum(o["Size"] for o in batch)
    return result


def _process_day(client, bucket, channel, day, action, dry_run) -> DayResult:
    try:
        if action == "delete":
            return delete_day(client, bucket, channel, day, dry_run)
        return move_day_to_glacier(client, bucket, channel, day, dry_run)
    except Exception as e:
        logger.exception(f"{channel} {day}: {action} failed")
        return DayResult(channel=channel, day=day, action=action, error=str(e))


def run(
    client,
    bucket: str,
    today: date,
    glacier_after_days: int,
    delete_after_days: int,
    channels: list[str] | None = None,
    dry_run: bool = False,
    max_workers: int = 16,
    keep_everything_since: date | None = None,
) -> Summary:
    if not 0 < glacier_after_days < delete_after_days:
        raise ValueError(
            "Expected 0 < glacier_after_days < delete_after_days, got "
            f"{glacier_after_days} and {delete_after_days}"
        )
    summary = Summary(
        dry_run=dry_run,
        today=today.isoformat(),
        glacier_after_days=glacier_after_days,
        delete_after_days=delete_after_days,
        keep_everything_since=(
            keep_everything_since.isoformat() if keep_everything_since else None
        ),
    )

    bucket_channels = list_channels(client, bucket)
    if channels:
        # a listed channel without folder (e.g. not delivered anymore) is only reported, so that the list
        # can cover every channel of a kind
        summary.channels_not_found = sorted(set(channels) - set(bucket_channels))
        if summary.channels_not_found:
            logger.warning(
                f"No folder in the bucket for {', '.join(summary.channels_not_found)}"
            )
        summary.channels_left_alone = [c for c in bucket_channels if c not in channels]
        bucket_channels = [c for c in bucket_channels if c in channels]
    summary.channels_processed = bucket_channels
    logger.info(
        f"Channels processed: {', '.join(bucket_channels)}. Left alone: "
        f"{', '.join(summary.channels_left_alone) or 'none'}"
    )

    tasks = []
    for channel in bucket_channels:
        for day in list_days(client, bucket, channel):
            action = action_for_day(
                day, today, glacier_after_days, delete_after_days, keep_everything_since
            )
            if action:
                tasks.append((channel, day, action))
    logger.info(
        f"{len(bucket_channels)} channels, {sum(a == 'glacier' for *_, a in tasks)} days to check for "
        f"GLACIER, {sum(a == 'delete' for *_, a in tasks)} days to delete"
        + (" (dry run: nothing is changed)" if dry_run else "")
    )

    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        futures = [
            pool.submit(_process_day, client, bucket, channel, day, action, dry_run)
            for channel, day, action in tasks
        ]
        for future in as_completed(futures):
            result = future.result()
            if result.error:
                summary.errors.append(
                    f"{result.channel} {result.day} {result.action}: {result.error}"
                )
                continue
            if result.files:
                logger.info(
                    f"{result.channel} {result.day}: {result.files} files "
                    f"({result.size_bytes / 1024**3:.2f} GB) "
                    + ("to " if dry_run else "")
                    + ("delete" if result.action == "delete" else "move to GLACIER")
                )
            summary.files_vanished += result.vanished
            if result.action == "delete" and result.files:
                summary.days_deleted += 1
                summary.files_deleted += result.files
                summary.gb_deleted += result.size_bytes / 1024**3
            elif result.action == "glacier" and result.files:
                summary.days_moved_to_glacier += 1
                summary.files_moved_to_glacier += result.files
                summary.gb_moved_to_glacier += result.size_bytes / 1024**3

    summary.gb_deleted = round(summary.gb_deleted, 2)
    summary.gb_moved_to_glacier = round(summary.gb_moved_to_glacier, 2)
    return summary


def main(argv: list[str] | None = None) -> int:
    load_dotenv()
    logging.basicConfig(
        level=os.environ.get("LOGLEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(message)s",
    )
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--glacier-after-days", type=int, default=90)
    parser.add_argument("--delete-after-days", type=int, default=366)
    parser.add_argument(
        "--channels",
        default="",
        help="Comma-separated folder names under output/ (mediatree's names, e.g. sudradio). Default: all.",
    )
    parser.add_argument(
        "--keep-everything-since",
        type=date.fromisoformat,
        default=None,
        help="YYYY-MM-DD: the day folders from this date on are never touched. Default: none.",
    )
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)

    region = os.environ.get("REGION", "fr-par")
    bucket = os.environ.get("MEDIATREE_BUCKET_NAME", "mediatree-videos-prod")
    client = _client(os.environ["BUCKET"], os.environ["BUCKET_SECRET"], region)
    summary = run(
        client,
        bucket,
        today=datetime.now(UTC).date(),
        glacier_after_days=args.glacier_after_days,
        delete_after_days=args.delete_after_days,
        channels=[c for c in args.channels.split(",") if c] or None,
        dry_run=args.dry_run,
        max_workers=int(os.environ.get("MAX_WORKERS", "16")),
        keep_everything_since=args.keep_everything_since,
    )
    result = asdict(summary)
    result["errors"] = summary.errors[:50]  # every error is in the logs
    result["nb_errors"] = len(summary.errors)
    logger.info(f"Summary: {json.dumps(result)}")
    print(f"::windmill-result::{json.dumps(result)}", flush=True)
    if summary.errors:
        logger.error(f"{len(summary.errors)} days failed: {summary.errors[:20]}")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
