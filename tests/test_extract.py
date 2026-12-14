import json

import pytest
import requests

from aq_pipeline import extract
from tests.conftest import FakeResponse, FakeSession


def no_sleep(_):
    pass


def test_params_request_one_day_in_local_timezone(delhi, day):
    params = extract.build_params(delhi, day)
    assert params["start_date"] == params["end_date"] == "2026-12-01"
    assert params["timezone"] == "Asia/Kolkata"
    assert "pm2_5" in params["hourly"].split(",")


def test_fetch_returns_payload(delhi, day, sample_payload):
    session = FakeSession([FakeResponse(200, sample_payload)])
    assert extract.fetch_city_day(delhi, day, session=session, sleep=no_sleep) == sample_payload
    assert len(session.calls) == 1


def test_fetch_retries_transient_errors_then_succeeds(delhi, day, sample_payload):
    session = FakeSession([
        requests.ConnectionError("boom"),
        FakeResponse(503),
        FakeResponse(200, bad_json=True),
        FakeResponse(200, sample_payload),
    ])
    delays = []
    out = extract.fetch_city_day(delhi, day, session=session, sleep=delays.append, backoff_seconds=1)
    assert out == sample_payload
    assert len(session.calls) == 4
    assert delays == [1, 2, 4]  # exponential backoff


def test_fetch_gives_up_after_max_attempts(delhi, day):
    session = FakeSession([FakeResponse(500)] * 3)
    with pytest.raises(extract.ExtractError, match="giving up"):
        extract.fetch_city_day(delhi, day, session=session, max_attempts=3, sleep=no_sleep)
    assert len(session.calls) == 3


def test_fetch_does_not_retry_client_errors(delhi, day):
    session = FakeSession([FakeResponse(400)])
    with pytest.raises(extract.ExtractError, match="not retryable"):
        extract.fetch_city_day(delhi, day, session=session, sleep=no_sleep)
    assert len(session.calls) == 1


def test_fetch_rejects_response_without_hourly_block(delhi, day):
    session = FakeSession([FakeResponse(200, {"error": True})])
    with pytest.raises(extract.ExtractError, match="no 'hourly'"):
        extract.fetch_city_day(delhi, day, session=session, sleep=no_sleep)


def test_bronze_is_partitioned_and_rewrite_is_idempotent(delhi, day, sample_payload, tmp_path):
    path = extract.write_bronze(delhi, day, sample_payload, bronze_root=tmp_path)
    assert path == tmp_path / "date=2026-12-01" / "city=delhi.json"
    first = json.loads(path.read_text())
    assert first["_meta"]["city"] == "Delhi"
    assert first["payload"] == sample_payload

    again = extract.write_bronze(delhi, day, sample_payload, bronze_root=tmp_path)
    assert again == path
    assert [p.name for p in path.parent.iterdir()] == ["city=delhi.json"]  # no temp files left


def test_extract_city_day_uses_injected_fetch(delhi, day, sample_payload, tmp_path):
    path = extract.extract_city_day(delhi, day, fetch=lambda c, d: sample_payload, bronze_root=tmp_path)
    assert path.exists()
