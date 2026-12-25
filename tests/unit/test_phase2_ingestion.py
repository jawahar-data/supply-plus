"""Unit tests for SupplyPulse Phase 2 contracts, weather collector, and simulator."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from unittest.mock import MagicMock

import pytest
import requests
from jsonschema import Draft202012Validator, ValidationError

from ingestion.common import (
    SCHEMAS_DIR,
    TOPIC_SCHEMA_MAP,
    SchemaRegistry,
    load_hubs,
    load_json,
    load_master_seed,
    to_utc_iso,
)
from ingestion.event_simulator.simulator import (
    SCENARIOS,
    build_invalid_payloads,
    generate_simulated_batch,
)
from ingestion.weather_collector.collector import (
    fetch_open_meteo_batch,
    normalize_observations_and_alerts,
)


def test_required_india_apac_hubs_present() -> None:
    hubs = load_hubs()
    cities = {h["city"] for h in hubs}
    required = {
        "Chennai",
        "Bengaluru",
        "Mumbai",
        "Visakhapatnam",
        "Navi Mumbai",
        "Singapore",
        "Tokyo",
        "Osaka",
        "Colombo",
        "Port Klang",
    }
    assert required.issubset(cities)
    assert len(hubs) >= 10
    for hub in hubs:
        assert -90 <= hub["lat"] <= 90
        assert -180 <= hub["lon"] <= 180


def test_master_seed_automotive_electronics_categories() -> None:
    seed = load_master_seed()
    assert seed["data_origin"] == "simulated"
    categories = {p["category"] for p in seed["products"]}
    assert categories == {"semiconductor", "sensor", "ecu"}
    assert len(seed["suppliers"]) >= 4
    assert len(seed["warehouses"]) >= 3
    assert len(seed["routes"]) >= 6


def test_all_json_schemas_are_valid_draft_2020_12() -> None:
    for topic, filename in TOPIC_SCHEMA_MAP.items():
        schema = load_json(SCHEMAS_DIR / filename)
        Draft202012Validator.check_schema(schema)
        assert schema["additionalProperties"] is False, f"{topic} must disallow extra fields"


def test_to_utc_iso_normalizes_offsets_and_naive() -> None:
    assert to_utc_iso("2026-12-24T16:00:00+05:30") == "2026-12-24T10:30:00Z"
    assert to_utc_iso("2026-12-24T19:00:00+09:00") == "2026-12-24T10:00:00Z"
    assert to_utc_iso("2026-12-24T10:00") == "2026-12-24T10:00:00Z"
    assert to_utc_iso(datetime(2026, 12, 24, 10, 0, tzinfo=timezone.utc)) == "2026-12-24T10:00:00Z"


def test_weather_normalizer_separates_real_and_real_derived_and_triggers_alerts() -> None:
    registry = SchemaRegistry()
    hubs = load_hubs()[:2]
    mock_api = [
        {
            "current": {
                "time": "2026-12-24T10:00",
                "temperature_2m": 31.2,
                "relative_humidity_2m": 86,
                "precipitation": 34.5,
                "weather_code": 96,
                "pressure_msl": 994.0,
                "wind_speed_10m": 58.0,
                "wind_gusts_10m": 82.0,
            }
        },
        {
            "current": {
                "time": "2026-12-24T10:00",
                "temperature_2m": 24.0,
                "relative_humidity_2m": 65,
                "precipitation": 0.0,
                "weather_code": 1,
                "pressure_msl": 1013.0,
                "wind_speed_10m": 12.0,
                "wind_gusts_10m": 20.0,
            }
        },
    ]

    observations, alerts = normalize_observations_and_alerts(
        hubs,
        mock_api,
        ingested_at=datetime(2026, 12, 24, 10, 1, tzinfo=timezone.utc),
    )

    assert len(observations) == 2
    assert all(o["data_origin"] == "real" for o in observations)
    assert observations[0]["severity_hint"] == "severe"
    assert observations[1]["severity_hint"] == "none"

    alert_types = {a["event_type"] for a in alerts}
    assert {"high_wind", "heavy_rain", "thunderstorm", "low_pressure_cyclone_risk"} == alert_types
    assert all(a["data_origin"] == "real_derived" for a in alerts)

    for obs in observations:
        registry.validate("weather.observations", obs)
    for alert in alerts:
        registry.validate("weather.alerts", alert)

    tampered = dict(observations[0], data_origin="simulated")
    with pytest.raises(ValidationError):
        registry.validate("weather.observations", tampered)

    extra_field = dict(observations[0], unexpected="nope")
    with pytest.raises(ValidationError):
        registry.validate("weather.observations", extra_field)


def test_open_meteo_retries_on_transient_503(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("ingestion.weather_collector.collector.time.sleep", lambda _: None)
    hubs = load_hubs()[:1]

    resp_503 = MagicMock()
    resp_503.status_code = 503
    resp_200 = MagicMock()
    resp_200.status_code = 200
    resp_200.json.return_value = {"current": {"time": "2026-12-24T10:00", "temperature_2m": 29.0}}
    resp_200.raise_for_status.return_value = None

    session = MagicMock()
    session.get.side_effect = [resp_503, resp_200]

    result = fetch_open_meteo_batch(hubs, session=session, max_retries=3, base_backoff_s=0.01)
    assert len(result) == 1
    assert session.get.call_count == 2


def test_open_meteo_raises_after_timeout_retries(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("ingestion.weather_collector.collector.time.sleep", lambda _: None)
    hubs = load_hubs()[:1]
    session = MagicMock()
    session.get.side_effect = requests.Timeout("timed out")

    with pytest.raises(requests.Timeout):
        fetch_open_meteo_batch(hubs, session=session, max_retries=2, base_backoff_s=0.01)
    assert session.get.call_count == 2


def test_simulator_is_deterministic_and_schema_valid() -> None:
    registry = SchemaRegistry()
    fixed_ts = datetime(2026, 12, 24, 10, 0, tzinfo=timezone.utc)

    b1 = generate_simulated_batch(seed=7, scenario="port_storm", shipments_count=12, base_ts=fixed_ts)
    b2 = generate_simulated_batch(seed=7, scenario="port_storm", shipments_count=12, base_ts=fixed_ts)
    assert b1 == b2

    for scenario in SCENARIOS:
        batch = generate_simulated_batch(seed=42, scenario=scenario, shipments_count=12, base_ts=fixed_ts)
        for topic, records in batch.items():
            assert len(records) > 0
            for _, payload in records:
                assert payload["data_origin"] == "simulated"
                registry.validate(topic, payload)

    halt_batch = generate_simulated_batch(seed=42, scenario="supplier_halt", shipments_count=12, base_ts=fixed_ts)
    tyo_sup = [p for _, p in halt_batch["suppliers.events"] if p["supplier_id"] == "SUP-TYO-01"][0]
    assert tyo_sup["status"] == "halted"
    assert tyo_sup["capacity_pct"] <= 10.0

    wh_batch = generate_simulated_batch(
        seed=42, scenario="warehouse_congestion", shipments_count=12, base_ts=fixed_ts
    )
    blr_wh = [p for _, p in wh_batch["warehouse.events"] if p["warehouse_id"] == "WH-BLR-01"][0]
    assert blr_wh["status"] == "disrupted"
    assert blr_wh["throughput_pct"] <= 52.0


def test_invalid_payloads_fail_contract_validation() -> None:
    registry = SchemaRegistry()
    bad_payloads = build_invalid_payloads(3, seed=99)
    assert len(bad_payloads) == 3

    failures = 0
    for topic, _, raw in bad_payloads:
        try:
            data = json.loads(raw)
            registry.validate(topic, data)
        except (json.JSONDecodeError, ValidationError):
            failures += 1
    assert failures == 3
