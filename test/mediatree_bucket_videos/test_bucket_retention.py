from datetime import date

import pytest
from botocore.exceptions import ClientError

from quotaclimat.data_ingestion.mediatree.bucket_videos.bucket_retention import (
    action_for_day,
    list_days,
    run,
)

BUCKET = "mediatree-videos-prod"
TODAY = date(2026, 12, 3)


class FakePaginator:
    def __init__(self, client):
        self.client = client

    def paginate(self, Bucket, Prefix, Delimiter=None):
        keys = sorted(k for k in self.client.objects if k.startswith(Prefix))
        if Delimiter is None:
            yield {"Contents": [{"Key": k, **self.client.objects[k]} for k in keys]}
            return
        prefixes = sorted(
            {
                Prefix + k[len(Prefix) :].split(Delimiter)[0] + Delimiter
                for k in keys
                if Delimiter in k[len(Prefix) :]
            }
        )
        yield {"CommonPrefixes": [{"Prefix": p} for p in prefixes]}


class FakeS3Client:
    """The part of boto3's S3 client used by bucket_retention."""

    def __init__(self, keys, glacier=()):
        self.objects = {
            k: {"Size": 10, "StorageClass": "GLACIER" if k in glacier else "STANDARD"}
            for k in keys
        }
        self.copies = []
        self.deleted = []

    def get_paginator(self, name):
        assert name == "list_objects_v2"
        return FakePaginator(self)

    def copy_object(self, Bucket, Key, CopySource, StorageClass, MetadataDirective):
        assert CopySource == {"Bucket": Bucket, "Key": Key}
        assert MetadataDirective == "COPY"
        self.objects[Key]["StorageClass"] = StorageClass
        self.copies.append(Key)

    def head_object(self, Bucket, Key):
        if Key not in self.objects:
            raise ClientError({"Error": {"Code": "404"}}, "HeadObject")
        storage_class = self.objects[Key]["StorageClass"]
        # like S3, no StorageClass in the answer for STANDARD
        return {} if storage_class == "STANDARD" else {"StorageClass": storage_class}

    def delete_objects(self, Bucket, Delete):
        for obj in Delete["Objects"]:
            del self.objects[obj["Key"]]
            self.deleted.append(obj["Key"])
        return {}


def key(channel, day, name="a.tar"):
    return f"output/{channel}/{day:%Y/%m/%d}/{name}"


RECENT = date(2026, 11, 1)  # 32 days
OLD = date(2026, 8, 1)  # 124 days
VERY_OLD = date(2025, 11, 1)  # 397 days


@pytest.mark.parametrize(
    "day,expected",
    [
        (date(2026, 9, 4), None),  # exactly 90 days: kept
        (date(2026, 9, 3), "glacier"),  # 91 days
        (date(2025, 12, 2), "glacier"),  # exactly 366 days: not deleted yet
        (date(2025, 12, 1), "delete"),  # 367 days
    ],
)
def test_action_for_day(day, expected):
    assert action_for_day(day, TODAY, 90, 366) == expected


def test_list_days_ignores_unexpected_folders():
    client = FakeS3Client(
        [
            key("tf1", OLD),
            "output/tf1/2026/08/xx/a.tar",
            "output/tf1/tmp/a.tar",
            "output/tf1/2026/13/01/a.tar",
        ]
    )
    assert list_days(client, BUCKET, "tf1") == [OLD]


def test_run_moves_old_days_and_deletes_very_old_ones():
    client = FakeS3Client(
        [
            key("tf1", RECENT),
            key("tf1", OLD, "a.tar"),
            key("tf1", OLD, "b.tar"),
            key("sudradio", OLD),
            key("tf1", VERY_OLD, "a.tar"),
            key("tf1", VERY_OLD, "b.tar"),
            "ads/tf1/2025/01/01/a.mp4",  # outside output/: never touched
        ],
        glacier=[key("tf1", OLD, "b.tar")],
    )
    summary = run(client, BUCKET, TODAY, 90, 366)

    assert sorted(client.copies) == [key("sudradio", OLD), key("tf1", OLD, "a.tar")]
    assert sorted(client.deleted) == [
        key("tf1", VERY_OLD, "a.tar"),
        key("tf1", VERY_OLD, "b.tar"),
    ]
    assert client.objects[key("tf1", RECENT)]["StorageClass"] == "STANDARD"
    assert "ads/tf1/2025/01/01/a.mp4" in client.objects
    assert summary.days_moved_to_glacier == 2
    assert summary.files_moved_to_glacier == 2
    assert summary.days_deleted == 1
    assert summary.files_deleted == 2
    assert summary.errors == []

    # a second run has nothing left to do
    client.copies.clear()
    again = run(client, BUCKET, TODAY, 90, 366)
    assert client.copies == []
    assert again.files_moved_to_glacier == 0
    assert again.files_deleted == 0


def test_dry_run_changes_nothing():
    client = FakeS3Client([key("tf1", OLD), key("tf1", VERY_OLD)])
    summary = run(client, BUCKET, TODAY, 90, 366, dry_run=True)
    assert client.copies == [] and client.deleted == []
    assert summary.files_moved_to_glacier == 1
    assert summary.files_deleted == 1


def test_channels_filter():
    client = FakeS3Client([key("tf1", OLD), key("sudradio", OLD)])
    summary = run(client, BUCKET, TODAY, 90, 366, channels=["tf1", "france3"])
    assert client.copies == [key("tf1", OLD)]
    assert summary.channels_processed == ["tf1"]
    assert summary.channels_not_found == ["france3"]
    assert summary.channels_left_alone == ["sudradio"]


def test_keep_everything_since():
    keep_since = date(2025, 11, 1)
    assert action_for_day(date(2025, 11, 1), TODAY, 90, 366, keep_since) is None
    assert action_for_day(date(2025, 10, 31), TODAY, 90, 366, keep_since) == "delete"
    client = FakeS3Client(
        [key("tf1", OLD), key("tf1", VERY_OLD), key("tf1", date(2025, 10, 31))]
    )
    summary = run(client, BUCKET, TODAY, 90, 366, keep_everything_since=keep_since)
    assert client.copies == []
    assert client.deleted == [key("tf1", date(2025, 10, 31))]
    assert summary.keep_everything_since == "2025-11-01"


def test_a_failed_day_does_not_stop_the_others():
    client = FakeS3Client([key("tf1", OLD), key("france2", OLD)])
    copy = client.copy_object

    def failing_copy(**kwargs):
        if "/tf1/" in kwargs["Key"]:
            raise RuntimeError("boom")
        copy(**kwargs)

    client.copy_object = failing_copy
    summary = run(client, BUCKET, TODAY, 90, 366)
    assert client.copies == [key("france2", OLD)]
    assert len(summary.errors) == 1 and "tf1" in summary.errors[0]


@pytest.mark.parametrize("glacier,delete", [(0, 366), (366, 366), (400, 366)])
def test_invalid_thresholds(glacier, delete):
    with pytest.raises(ValueError):
        run(FakeS3Client([]), BUCKET, TODAY, glacier, delete)


def _copy_refused(code):
    return ClientError({"Error": {"Code": code, "Message": "refused"}}, "CopyObject")


def test_copy_retried_after_it_went_through_is_already_in_glacier():
    """boto3 retries a copy whose answer was lost: the file is in GLACIER, the copy is refused."""
    client = FakeS3Client([key("tf1", OLD, "a.tar"), key("tf1", OLD, "b.tar")])
    copy = client.copy_object

    def copy_then_refuse(**kwargs):
        if kwargs["Key"].endswith("a.tar"):
            copy(**kwargs)  # went through on the bucket's side
            raise _copy_refused("InvalidObjectState")  # the retry
        copy(**kwargs)

    client.copy_object = copy_then_refuse
    summary = run(client, BUCKET, TODAY, 90, 366)
    assert summary.errors == []
    assert client.objects[key("tf1", OLD, "b.tar")]["StorageClass"] == "GLACIER"
    assert summary.files_moved_to_glacier == 1  # b.tar; a.tar counted as already there


def test_invalid_object_state_on_a_file_not_in_glacier_fails_the_day():
    client = FakeS3Client([key("tf1", OLD)])

    def refuse(**kwargs):
        raise _copy_refused("InvalidObjectState")

    client.copy_object = refuse
    summary = run(client, BUCKET, TODAY, 90, 366)
    assert len(summary.errors) == 1 and "InvalidObjectState" in summary.errors[0]


def test_file_gone_before_its_copy_is_skipped():
    client = FakeS3Client([key("tf1", OLD, "a.tar"), key("tf1", OLD, "b.tar")])
    copy = client.copy_object

    def gone(**kwargs):
        if kwargs["Key"].endswith("a.tar"):
            raise _copy_refused("NoSuchKey")
        copy(**kwargs)

    client.copy_object = gone
    summary = run(client, BUCKET, TODAY, 90, 366)
    assert summary.errors == []
    assert summary.files_vanished == 1
    assert client.copies == [key("tf1", OLD, "b.tar")]


def test_other_copy_errors_still_fail_the_day():
    client = FakeS3Client([key("tf1", OLD)])

    def denied(**kwargs):
        raise _copy_refused("AccessDenied")

    client.copy_object = denied
    summary = run(client, BUCKET, TODAY, 90, 366)
    assert len(summary.errors) == 1 and "AccessDenied" in summary.errors[0]
