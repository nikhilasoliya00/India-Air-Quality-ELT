import json

import pytest

from aq_pipeline import extract, transform


@pytest.fixture
def bronze_file(delhi, day, sample_payload, tmp_path):
    return extract.write_bronze(delhi, day, sample_payload, bronze_root=tmp_path)


def test_parse_returns_one_row_per_hour(bronze_file):
    rows = transform.parse_bronze(bronze_file)
    assert len(rows) == 24
    assert rows[0]["city"] == "Delhi"
    assert rows[0]["ts"] == "2026-12-01T00:00"
    assert rows[0]["source_date"] == "2026-12-01"


def test_api_names_are_mapped_to_short_columns(bronze_file, sample_payload):
    row = transform.parse_bronze(bronze_file)[10]
    hourly = sample_payload["hourly"]
    assert row["co"] == hourly["carbon_monoxide"][10]
    assert row["no2"] == hourly["nitrogen_dioxide"][10]
    assert row["o3"] == hourly["ozone"][10]


def test_missing_readings_stay_null_not_zero(bronze_file):
    rows = transform.parse_bronze(bronze_file)
    assert rows[3]["pm10"] is None
    assert rows[2]["pm10"] is not None


def test_aqi_is_integer_with_category(bronze_file):
    for row in transform.parse_bronze(bronze_file):
        assert isinstance(row["us_aqi"], int)
        assert row["aqi_category"] == transform.aqi_category(row["us_aqi"])


@pytest.mark.parametrize(
    "aqi,label",
    [(0, "Good"), (50, "Good"), (51, "Moderate"), (150, "Unhealthy for Sensitive Groups"),
     (151, "Unhealthy"), (250, "Very Unhealthy"), (301, "Hazardous"), (None, None)],
)
def test_aqi_category_boundaries(aqi, label):
    assert transform.aqi_category(aqi) == label


def test_ragged_arrays_are_rejected(bronze_file):
    envelope = json.loads(bronze_file.read_text())
    envelope["payload"]["hourly"]["pm2_5"].pop()
    bronze_file.write_text(json.dumps(envelope))
    with pytest.raises(transform.TransformError, match="pm2_5"):
        transform.parse_bronze(bronze_file)


def test_missing_variable_is_rejected(bronze_file):
    envelope = json.loads(bronze_file.read_text())
    del envelope["payload"]["hourly"]["ozone"]
    bronze_file.write_text(json.dumps(envelope))
    with pytest.raises(transform.TransformError, match="ozone"):
        transform.parse_bronze(bronze_file)
