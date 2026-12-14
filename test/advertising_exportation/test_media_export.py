"""advertising.ad.media_export: the exportation (s02) reads in the database which ads are left to export, and
records the export of each ad (exported or found in the bucket)."""

import asyncio
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from sqlalchemy.orm import Session

from postgres.database_connection import connect_to_db
from postgres.schemas.advertising.models import Ad, Ad_Occurrence, AdvertisingBase
from quotaclimat.data_ingestion.advertising.s02_exportation import run as export

T0 = datetime(2026, 9, 1, 20, 0, 0)


@pytest.fixture
def session():
    engine = connect_to_db(use_custom_json_serializer=True)
    AdvertisingBase.metadata.drop_all(engine)
    AdvertisingBase.metadata.create_all(engine, checkfirst=True)
    with Session(engine) as session:
        yield session
    engine.dispose()


def _ad(session, ad_id, media_export=None, fragment_type="AD", duration_sec=10.0):
    session.add(
        Ad(
            id=ad_id,
            first_detection_date=T0,
            duration_sec=duration_sec,
            chunks=[],
            fragment_type=fragment_type,
            media_export=media_export,
        )
    )
    session.add(
        Ad_Occurrence(
            id=f"{ad_id}-1", occurrence_date=T0, channel_name="tf1", ad_id=ad_id
        )
    )
    session.flush()


def test_only_the_ads_left_to_export_are_taken(session):
    enough = int(export._min_mp4_bytes(10.0)) + 1
    _ad(session, "unknown")
    _ad(session, "exported", export.media_export_info(enough, 0.1))
    _ad(session, "too_small", export.media_export_info(1000, 0.1))
    _ad(session, "size_unknown", export.media_export_info(None, 0.1))
    # cut by this job: trusted whatever its size (cut again, it gives the same file)
    _ad(
        session,
        "too_small_cut_here",
        export.media_export_info(1000, 0.1, method="mediatree_cut"),
    )
    _ad(
        session,
        "too_small_rebuilt_here",
        export.media_export_info(1000, 0.1, method="merged_rebuild"),
    )
    session.commit()

    ids = {ad.id for ad, _ in session.execute(export._base_ads_query(None, None))}
    assert ids == {"unknown", "too_small"}
    assert export.count_ads_since(session, None, None) == 2


def test_window_is_on_the_broadcasts_not_the_first_detection(session):
    """START_DATE / END_DATE take the ads broadcast in the window (an occurrence not soft deleted),
    whatever their first detection; the ad is still cut from its most recent occurrence.
    """
    start, end = T0 + timedelta(days=10), T0 + timedelta(days=20)
    for ad_id, occurrences in [
        # detected before the window, broadcast again in it
        ("rebroadcast", [(T0, None), (T0 + timedelta(days=15), None)]),
        # broadcast in the window and after it: cut from the occurrence after it
        (
            "in_and_after",
            [(T0 + timedelta(days=12), None), (T0 + timedelta(days=25), None)],
        ),
        # broadcast in the window only by a soft deleted occurrence
        ("deleted_in_window", [(T0, None), (T0 + timedelta(days=15), T0)]),
        ("before", [(T0, None)]),
        ("after", [(T0 + timedelta(days=25), None)]),
    ]:
        session.add(
            Ad(
                id=ad_id,
                first_detection_date=occurrences[0][0],
                duration_sec=10.0,
                chunks=[],
                fragment_type="AD",
            )
        )
        for i, (occurrence_date, deleted_at) in enumerate(occurrences):
            session.add(
                Ad_Occurrence(
                    id=f"{ad_id}-{i}",
                    occurrence_date=occurrence_date,
                    channel_name="tf1",
                    ad_id=ad_id,
                    deleted_at=deleted_at,
                )
            )
    session.commit()

    rows = {
        ad.id: occurrence.id
        for ad, occurrence in session.execute(export._base_ads_query(start, end))
    }
    assert rows == {"rebroadcast": "rebroadcast-1", "in_and_after": "in_and_after-1"}
    assert export.count_ads_since(session, start, end) == 2
    assert {
        ad.id for ad, _ in session.execute(export._base_ads_query(start, None))
    } == {"rebroadcast", "in_and_after", "after"}


def test_failed_exports_are_not_taken_again(session):
    _ad(session, "unknown")
    _ad(
        session,
        "failed",
        export.media_export_failed_info("parts missing", [T0], {T0: "GLACIER"}),
    )
    session.commit()

    ids = {ad.id for ad, _ in session.execute(export._base_ads_query(None, None))}
    assert ids == {"unknown"}


def test_export_ad_names_the_missing_parts(tmp_path):
    ad = SimpleNamespace(id="a", duration_sec=10.0)
    occurrence = SimpleNamespace(channel_name="tf1")
    from_date = datetime(2026, 3, 25, 12, 51, 59, tzinfo=timezone.utc)
    to_date = datetime(2026, 3, 25, 12, 52, 30, tzinfo=timezone.utc)
    parts = {datetime(2026, 3, 25, 12, 50, tzinfo=timezone.utc): {"mp3": "x"}}

    with pytest.raises(export.MissingMediatreeParts) as error:
        asyncio.run(
            export._export_ad(
                ad, occurrence, from_date, to_date, parts, str(tmp_path), None
            )
        )
    # the 12:50 part is there, not the 12:52 one
    assert error.value.missing == [datetime(2026, 3, 25, 12, 52, tzinfo=timezone.utc)]


def test_media_export_none_is_sql_null(session):
    _ad(session, "a", export.media_export_info(1, 0.1))
    session.commit()
    ad = session.get(Ad, "a")
    ad.media_export = None
    session.commit()
    ids = {ad.id for ad, _ in session.execute(export._base_ads_query(None, None))}
    assert ids == {"a"}


def test_save_exports_writes_the_ads_and_resets_no_data(session):
    _ad(session, "a")
    _ad(session, "b", fragment_type="no_data")
    session.commit()
    info = export.media_export_info(5_000_000, 0.1, method="mediatree_cut")

    export._save_exports(session, {"a": info, "b": info}, ["b"])

    session.expire_all()
    assert session.get(Ad, "a").media_export == info
    assert session.get(Ad, "b").fragment_type == "advertising"
    assert export.count_ads_since(session, None, None) == 0


class FakeBucket:
    def __init__(self, files: dict, folders=()):
        self.files = files  # {ad_id: (size, LastModified)}
        self.folders = set(folders)
        self.requests = 0

    async def _info(self, key):
        self.requests += 1
        ad_id = key.split("/")[-2]
        if ad_id not in self.files:
            raise FileNotFoundError(key)
        size, modified = self.files[ad_id]
        return {"size": size, "LastModified": modified}

    async def _exists(self, path):
        return path.split("/")[-1] in self.folders


def _check(ad, fs):
    return asyncio.run(export._check_in_bucket(ad, fs))


def test_check_in_bucket():
    old = datetime(2026, 1, 5, tzinfo=timezone.utc)  # margin 1 s then
    recent = datetime(2026, 11, 1, tzinfo=timezone.utc)  # margin 0.1 s
    fs = FakeBucket(
        {
            "old": (5_000_000, old),
            "recent": (5_000_000, recent),
            "small": (1000, recent),
        },
        folders={"mp3_only"},
    )

    def ad(ad_id, media_export=None):
        return SimpleNamespace(id=ad_id, duration_sec=10.0, media_export=media_export)

    needs, found = _check(ad("old"), fs)
    assert not needs
    assert found == {
        "exported_at": old.isoformat(),
        "mp4_bytes": 5_000_000,
        "margin_sec": 1.0,
    }
    assert _check(ad("recent"), fs)[1]["margin_sec"] == 0.1
    assert _check(ad("small"), fs) == (True, None)
    assert _check(ad("missing"), fs) == (True, None)
    # a folder without raw.mp4 (export stopped after its raw.mp3): exported again
    assert _check(ad("mp3_only"), fs) == (True, None)

    # known as exported with a too small mp4: exported again without a request
    requests = fs.requests
    assert _check(ad("x", {"mp4_bytes": 10}), fs) == (True, None)
    assert fs.requests == requests


class _Progress:
    def __init__(self):
        self.counts = {}

    def count(self, key):
        self.counts[key] = self.counts.get(key, 0) + 1

    def update(self, _):
        pass


def test_process_group_records_cut_and_found_ads(monkeypatch):
    found = export.media_export_info(5_000_000, 0.1)

    async def _check_in_bucket(ad, fs):
        return (False, found) if ad.id == "cached" else (True, None)

    async def _download(*args, **kwargs):
        return {}

    async def _export_ad(ad, *args, media_sizes=None):
        media_sizes["mp4"] = 42
        return None

    monkeypatch.setattr(export, "_check_in_bucket", _check_in_bucket)
    monkeypatch.setattr(export, "download_media_parts", _download)
    monkeypatch.setattr(export, "_export_ad", _export_ad)
    monkeypatch.setattr(export, "cleanup_day_media_parts", lambda _: None)

    def ad(ad_id):
        return (
            Ad(id=ad_id, duration_sec=5.0, fragment_type="AD"),
            Ad_Occurrence(id=f"{ad_id}-1", occurrence_date=T0, channel_name="tf1"),
        )

    exported, progress = {}, _Progress()
    asyncio.run(
        export._process_group(
            "tf1",
            date(2026, 9, 1),
            [ad("cached"), ad("cut")],
            None,
            asyncio.Semaphore(2),
            progress,
            [],
            [],
            [],
            None,
            exported,
        )
    )

    assert progress.counts == {"cached": 1, "uploaded": 1}
    assert exported["cached"] == found
    assert exported["cut"]["method"] == "mediatree_cut"
    assert exported["cut"]["mp4_bytes"] == 42


def test_margin_sec_at():
    assert export.margin_sec_at(datetime(2026, 1, 1)) == 1.0
    assert export.margin_sec_at(datetime(2026, 5, 1, tzinfo=timezone.utc)) == 0.1
    assert export.margin_sec_at(datetime(2024, 1, 1)) is None
    assert export.margin_sec_at(datetime(2026, 4, 27) + timedelta(hours=1)) == 0.1


def test_groups_are_taken_day_by_day(session):
    """Oldest days first, every channel of a day before the next day."""
    for ad_id, channel, day in [
        ("a1", "arte", 2),
        ("a2", "arte", 1),
        ("t1", "tf1", 1),
        ("b2", "bfmtv", 2),
        ("b1", "bfmtv", 1),
    ]:
        session.add(
            Ad(
                id=ad_id,
                first_detection_date=T0,
                duration_sec=10.0,
                chunks=[],
                fragment_type="AD",
            )
        )
        session.add(
            Ad_Occurrence(
                id=f"{ad_id}-1",
                occurrence_date=T0 + timedelta(days=day),
                channel_name=channel,
                ad_id=ad_id,
            )
        )
    session.commit()

    groups = [
        (channel, day.day, [ad.id for ad, _ in ads])
        for (channel, day), ads in export.iter_ads_by_channel_day(
            session, None, None, 100
        )
    ]
    assert groups == [
        ("arte", 2, ["a2"]),
        ("bfmtv", 2, ["b1"]),
        ("tf1", 2, ["t1"]),
        ("arte", 3, ["a1"]),
        ("bfmtv", 3, ["b2"]),
    ]


def test_process_group_marks_missing_parts_as_failed_for_good(monkeypatch):
    """A part not downloaded fails the export for good (media_export with status failed, the error of
    each missing part); any other error writes nothing, so that the next run tries again.
    """
    part = datetime(2026, 3, 25, 12, 52, tzinfo=timezone.utc)

    async def _check_in_bucket(ad, fs):
        return True, None

    async def _download(*args, failures=None, **kwargs):
        failures[part] = "The operation is not valid for the object's storage class"
        return {}

    async def _export_ad(ad, *args, media_sizes=None):
        if ad.id == "missing_part":
            raise export.MissingMediatreeParts(ad.id, "tf1", "mp3", [part])
        raise RuntimeError("ffmpeg failed")

    monkeypatch.setattr(export, "_check_in_bucket", _check_in_bucket)
    monkeypatch.setattr(export, "download_media_parts", _download)
    monkeypatch.setattr(export, "_export_ad", _export_ad)
    monkeypatch.setattr(export, "cleanup_day_media_parts", lambda _: None)

    def ad(ad_id):
        return (
            Ad(id=ad_id, duration_sec=5.0, fragment_type="no_data"),
            Ad_Occurrence(id=f"{ad_id}-1", occurrence_date=T0, channel_name="tf1"),
        )

    exported, missing, progress = {}, [], _Progress()
    asyncio.run(
        export._process_group(
            "tf1",
            date(2026, 3, 25),
            [ad("missing_part"), ad("ffmpeg_error")],
            None,
            asyncio.Semaphore(2),
            progress,
            missing,
            [],
            [],
            None,
            exported,
        )
    )

    assert progress.counts == {"failed": 1, "error": 1}
    assert sorted(missing) == ["ffmpeg_error", "missing_part"]
    assert set(exported) == {"missing_part"}
    failed = exported["missing_part"]
    assert failed["status"] == export.EXPORT_STATUS_FAILED
    assert failed["missing_parts"] == [
        {
            "start": part.isoformat(),
            "error": "The operation is not valid for the object's storage class",
        }
    ]
