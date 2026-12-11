"""Each Alembic project must have one head: two migrations written on the same parent (two PRs merged one after the
other) make `alembic upgrade head` fail in every entrypoint ("Multiple head revisions")."""

from pathlib import Path

import pytest

from alembic.config import Config
from alembic.script import ScriptDirectory

ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.parametrize(
    "ini", ["alembic.ini", "alembic_factiva.ini", "rrs/alembic.ini"]
)
def test_one_alembic_head(ini, monkeypatch):
    monkeypatch.chdir(ROOT)  # script_location is relative to the repository root
    heads = ScriptDirectory.from_config(Config(str(ROOT / ini))).get_heads()
    assert (
        len(heads) == 1
    ), f"{ini}: several heads {heads}, chain the newest migration after the other one (down_revision)"
