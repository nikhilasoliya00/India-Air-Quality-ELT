import json
import sys
from datetime import date
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
for folder in (ROOT / "src", ROOT):
    if str(folder) not in sys.path:
        sys.path.insert(0, str(folder))

from aq_pipeline.config import City  # noqa: E402

FIXTURES = Path(__file__).parent / "fixtures"


@pytest.fixture
def delhi() -> City:
    return City("Delhi", 28.6139, 77.2090)


@pytest.fixture
def day() -> date:
    return date(2026, 12, 1)


@pytest.fixture
def sample_payload() -> dict:
    return json.loads((FIXTURES / "open_meteo_delhi_sample.json").read_text())


@pytest.fixture(autouse=True)
def isolated_data_dir(tmp_path, monkeypatch):
    """Every test gets its own bronze/warehouse directory."""
    monkeypatch.setenv("AQ_DATA_DIR", str(tmp_path / "data"))
    return tmp_path / "data"


class FakeResponse:
    def __init__(self, status_code=200, payload=None, bad_json=False):
        self.status_code = status_code
        self._payload = payload
        self._bad_json = bad_json

    def json(self):
        if self._bad_json:
            raise ValueError("not json")
        return self._payload


class FakeSession:
    """Plays back a scripted list of responses (or exceptions) and records the calls."""

    def __init__(self, script):
        self._script = list(script)
        self.calls = []

    def get(self, url, params=None, timeout=None):
        self.calls.append((url, params))
        item = self._script.pop(0)
        if isinstance(item, Exception):
            raise item
        return item
