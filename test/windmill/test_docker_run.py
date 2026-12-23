"""f/shared/docker_run (Windmill): result of the step printed by the container, without Docker."""

import importlib.util
import json
import sys
import types
from pathlib import Path

import pytest

SCRIPT = Path("infrastructure/windmill/f/shared/docker_run.py")


@pytest.fixture
def docker_run(monkeypatch):
    monkeypatch.setitem(sys.modules, "wmill", types.ModuleType("wmill"))
    spec = importlib.util.spec_from_file_location("docker_run", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def frames(*lines):
    """Docker's multiplexed logs: 8-byte header (stream, size) then the payload."""
    out = b""
    for kind, text in lines:
        payload = (text + "\n").encode()
        out += bytes([kind, 0, 0, 0]) + len(payload).to_bytes(4, "big") + payload
    return out


class FakeResponse:
    def __init__(self, data):
        self.data = data

    def read(self, size):
        chunk, self.data = self.data[:size], self.data[size:]
        return chunk

    def close(self):
        pass


def stream(docker_run, monkeypatch, data, stdout_logs=True):
    monkeypatch.setattr(docker_run, "_request", lambda *a, **k: FakeResponse(data))
    return docker_run._stream_logs("container", stdout_logs)


def test_result_printed_on_stdout(docker_run, monkeypatch):
    marker = docker_run.RESULT_MARKER
    tail, result = stream(
        docker_run,
        monkeypatch,
        frames(
            (1, "log line"),
            (1, marker + json.dumps({"markdown": "first"})),
            (2, marker + json.dumps({"markdown": "stderr is ignored"})),
            (1, marker + json.dumps({"markdown": "[Sheet](https://example.org)"})),
        ),
        stdout_logs=False,
    )
    assert result == {"markdown": "[Sheet](https://example.org)"}
    assert "log line" in tail


def test_no_result_or_invalid_result(docker_run, monkeypatch):
    assert stream(docker_run, monkeypatch, frames((1, "log line")))[1] is None
    invalid = frames((1, docker_run.RESULT_MARKER + "{not json"))
    assert stream(docker_run, monkeypatch, invalid)[1] is None


def test_legacy_result_marker_still_read(docker_run, monkeypatch):
    legacy = docker_run.LEGACY_RESULT_MARKER
    tail, result = stream(docker_run, monkeypatch, frames((1, legacy + json.dumps({"ok": 1}))))
    assert result == {"ok": 1}
