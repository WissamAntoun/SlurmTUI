import datetime
import os
from pathlib import Path
import tempfile

import pytest


# utils writes settings on import, including during test collection.
_settings_dir = tempfile.TemporaryDirectory(prefix="slurmtui-tests-")
os.environ["SLURMTUI_SETTINGS"] = str(Path(_settings_dir.name) / "settings.json")


@pytest.fixture(autouse=True)
def isolated_app(monkeypatch):
    from slurmtui import main
    from slurmtui.utils import SETTINGS

    settings = SETTINGS(UPDATE_INTERVAL=3600, PEEK_LINES=2)
    monkeypatch.setattr(main, "settings", settings)
    monkeypatch.setattr(main, "get_last_update_check", datetime.date.today)
    # Any unexpected update check should fail instead of accessing PyPI/the user's home.
    monkeypatch.setattr(main.SlurmTUI, "_check_for_update", lambda self: pytest.fail("update check"))
    monkeypatch.setattr(main.SlurmTUI, "jobs_to_be_deleted", [])
    return settings


def pytest_collection_modifyitems(config, items):
    if os.environ.get("SLURMTUI_LIVE_SLURM") == "1":
        return
    for item in items:
        if "slurm" in item.keywords:
            item.add_marker(pytest.mark.skip(reason="run with tests/slurm/run.py inside Docker"))
