"""Merge of mp3 parts that ffmpeg does not read as mp3: a sound mp3 can hold bytes that look like a
CAVS video, and ffmpeg, guessing the format, takes it for a video without audio. The parts are then
copied into Matroska before the concatenation (bucket_mediatree._merge_audio_parts)."""

import asyncio
import hashlib
import subprocess
from datetime import timedelta

import pytest

from quotaclimat.data_ingestion.advertising.tools.mediatree import bucket_mediatree


def _noise_mp3(path, seed, duration_sec=10):
    subprocess.run(
        [
            "ffmpeg", "-v", "error", "-y",
            "-f", "lavfi", "-i", f"anoisesrc=d={duration_sec}:c=pink:r=48000:seed={seed}",
            "-ac", "2", "-b:a", "128k", str(path),
        ],
        check=True,
    )  # fmt: skip
    return str(path)


def _pcm_md5(path):
    out = subprocess.run(
        ["ffmpeg", "-v", "error", "-i", path, "-ac", "1", "-f", "s16le", "-"],
        check=True, capture_output=True,
    )  # fmt: skip
    return hashlib.md5(out.stdout).hexdigest()


def _duration(path):
    out = subprocess.run(
        ["ffprobe", "-v", "error", "-show_entries", "format=duration", "-of", "csv=p=0", path],
        check=True, capture_output=True, text=True,
    )  # fmt: skip
    return float(out.stdout)


@pytest.fixture
def parts(tmp_path):
    return [_noise_mp3(tmp_path / "a.mp3", 1), _noise_mp3(tmp_path / "b.mp3", 2)]


def _merge(part_paths, output_path, start_sec, duration_sec):
    asyncio.run(
        bucket_mediatree._merge_audio_parts(
            part_paths,
            output_path,
            timedelta(seconds=start_sec),
            timedelta(seconds=duration_sec),
        )
    )


def test_sound_parts_are_merged_without_remux(parts, tmp_path, monkeypatch):
    assert asyncio.run(bucket_mediatree._probed_as_mp3(parts[0]))
    remuxed = []

    async def _remux(path, dest_dir, inpoint=None):
        remuxed.append(path)

    monkeypatch.setattr(bucket_mediatree, "_remux_mp3_to_mka", _remux)
    output = str(tmp_path / "out.mp3")
    _merge(parts, output, 8, 4)

    assert remuxed == []
    assert _duration(output) == pytest.approx(4, abs=0.1)


@pytest.mark.parametrize("nb_parts", [1, 2])
def test_parts_not_read_as_mp3_are_remuxed(parts, tmp_path, monkeypatch, nb_parts):
    """One part taken for another format: every part goes through Matroska, the merge works."""
    part_paths = parts[:nb_parts]
    misread = part_paths[-1]

    async def _probed_as_mp3(path):
        return path != misread

    remux = bucket_mediatree._remux_mp3_to_mka
    remuxed = []

    async def _remux(path, dest_dir, inpoint=None):
        remuxed.append(path)
        return await remux(path, dest_dir, inpoint)

    monkeypatch.setattr(bucket_mediatree, "_probed_as_mp3", _probed_as_mp3)
    monkeypatch.setattr(bucket_mediatree, "_remux_mp3_to_mka", _remux)
    output = str(tmp_path / "out.mp3")
    _merge(part_paths, output, 8 if nb_parts == 2 else 2, 4)

    assert sorted(remuxed) == sorted(part_paths)
    assert _duration(output) == pytest.approx(4, abs=0.1)
    # the same audio as the usual path (parts read as mp3)
    monkeypatch.undo()
    expected = str(tmp_path / "expected.mp3")
    _merge(part_paths, expected, 8 if nb_parts == 2 else 2, 4)
    assert _pcm_md5(output) == _pcm_md5(expected)
    # the Matroska copies are deleted
    assert not list(tmp_path.glob("remux_*"))


def test_a_file_that_is_not_mp3_is_not_read_as_mp3(tmp_path):
    video = tmp_path / "v.mp4"
    subprocess.run(
        ["ffmpeg", "-v", "error", "-y", "-f", "lavfi", "-i", "color=c=red:s=64x64:d=1", str(video)],
        check=True,
    )  # fmt: skip
    assert not asyncio.run(bucket_mediatree._probed_as_mp3(str(video)))
