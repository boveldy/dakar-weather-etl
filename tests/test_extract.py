"""Tests de src/extract.py : aucun appel réseau (transport HTTP simulé)."""

from __future__ import annotations

import json
from datetime import UTC, date, datetime

import httpx
import pytest
from tenacity import wait_none

from src import config, extract

DAY = date(2026, 12, 10)


@pytest.fixture(autouse=True)
def no_wait(monkeypatch):
    """Supprime l'attente entre les retries pour accélérer les tests."""
    monkeypatch.setattr(extract, "_WAIT", wait_none())


def make_payload(variables, points=24):
    hourly = {"time": [f"2026-12-10T{h % 24:02d}:00" for h in range(points)]}
    for name in variables:
        hourly[name] = [float(h) for h in range(points)]
    return {"hourly": hourly}


def make_client(handler):
    return httpx.Client(transport=httpx.MockTransport(handler))


def ok_handler(request):
    if request.url.host.startswith("air-quality"):
        return httpx.Response(200, json=make_payload(config.AIR_QUALITY_VARIABLES))
    return httpx.Response(200, json=make_payload(config.WEATHER_VARIABLES))


# --- fetch_city --------------------------------------------------------------
def test_fetch_city_returns_both_payloads_with_correct_params():
    seen = []

    def handler(request):
        seen.append(request)
        return ok_handler(request)

    with make_client(handler) as client:
        result = extract.fetch_city(client, "Dakar", DAY)

    assert result["city"] == "Dakar"
    assert result["date"] == "2026-12-10"
    assert len(result["weather"]["hourly"]["time"]) == 24
    assert len(result["air_quality"]["hourly"]["pm2_5"]) == 24
    assert len(seen) == 2

    params = seen[0].url.params
    assert params["start_date"] == params["end_date"] == "2026-12-10"
    assert params["timezone"] == "Africa/Dakar"
    assert float(params["latitude"]) == pytest.approx(14.6937)


def test_fetch_city_rejects_incomplete_payload():
    def handler(request):
        return httpx.Response(200, json=make_payload(config.WEATHER_VARIABLES, points=12))

    with make_client(handler) as client, pytest.raises(extract.ExtractError):
        extract.fetch_city(client, "Dakar", DAY)


# --- retries -----------------------------------------------------------------
def test_retries_on_server_error_then_succeeds():
    calls = {"n": 0}

    def handler(request):
        calls["n"] += 1
        if calls["n"] < 3:
            return httpx.Response(503)
        return ok_handler(request)

    with make_client(handler) as client:
        payload = extract._get_json(client, config.WEATHER_URL, {})

    assert calls["n"] == 3
    assert "hourly" in payload


def test_gives_up_after_max_attempts():
    calls = {"n": 0}

    def handler(request):
        calls["n"] += 1
        return httpx.Response(503)

    with make_client(handler) as client, pytest.raises(httpx.HTTPStatusError):
        extract._get_json(client, config.WEATHER_URL, {})

    assert calls["n"] == config.MAX_ATTEMPTS


def test_no_retry_on_client_error():
    calls = {"n": 0}

    def handler(request):
        calls["n"] += 1
        return httpx.Response(400, json={"error": True, "reason": "bad request"})

    with make_client(handler) as client, pytest.raises(httpx.HTTPStatusError):
        extract._get_json(client, config.WEATHER_URL, {})

    assert calls["n"] == 1


def test_retries_on_network_error():
    calls = {"n": 0}

    def handler(request):
        calls["n"] += 1
        if calls["n"] == 1:
            raise httpx.ConnectError("réseau coupé", request=request)
        return ok_handler(request)

    with make_client(handler) as client:
        extract._get_json(client, config.WEATHER_URL, {})

    assert calls["n"] == 2


# --- validate_payload --------------------------------------------------------
def test_validate_accepts_valid_payload():
    payload = make_payload(config.WEATHER_VARIABLES)
    extract.validate_payload(payload, config.WEATHER_VARIABLES, "test")


def test_validate_rejects_missing_hourly():
    with pytest.raises(extract.ExtractError, match="hourly"):
        extract.validate_payload({}, config.WEATHER_VARIABLES, "test")


def test_validate_rejects_missing_variable():
    payload = make_payload(config.WEATHER_VARIABLES[:-1])
    with pytest.raises(extract.ExtractError, match="absente"):
        extract.validate_payload(payload, config.WEATHER_VARIABLES, "test")


def test_validate_rejects_wrong_length():
    payload = make_payload(config.WEATHER_VARIABLES, points=23)
    with pytest.raises(extract.ExtractError, match="23"):
        extract.validate_payload(payload, config.WEATHER_VARIABLES, "test")


# --- extract_all -------------------------------------------------------------
def test_extract_all_returns_all_cities():
    with make_client(ok_handler) as client:
        results, errors = extract.extract_all(DAY, client=client)

    assert {r["city"] for r in results} == set(config.CITIES)
    assert errors == {}


def test_extract_all_continues_when_one_city_fails():
    thies_lat = config.CITIES["Thiès"]["latitude"]

    def handler(request):
        if float(request.url.params["latitude"]) == pytest.approx(thies_lat):
            return httpx.Response(500)
        return ok_handler(request)

    with make_client(handler) as client:
        results, errors = extract.extract_all(DAY, client=client)

    assert {r["city"] for r in results} == {"Dakar", "Saint-Louis"}
    assert list(errors) == ["Thiès"]


def test_extract_all_rejects_unknown_city():
    with pytest.raises(ValueError, match="inconnues"):
        extract.extract_all(DAY, cities=["Atlantis"])


# --- utilitaires -------------------------------------------------------------
def test_default_target_date_is_yesterday_utc():
    today = datetime.now(UTC).date()
    assert (today - extract.default_target_date()).days == 1


def test_save_raw_writes_one_file_per_city_and_is_rerunnable(tmp_path):
    results = [{"city": "Thiès", "date": "2026-12-10", "weather": {}, "air_quality": {}}]

    paths = extract.save_raw(results, DAY, raw_dir=tmp_path)
    paths_again = extract.save_raw(results, DAY, raw_dir=tmp_path)

    assert paths == paths_again
    assert paths[0].name == "thies.json"
    assert paths[0].parent.name == "date=2026-12-10"
    assert json.loads(paths[0].read_text(encoding="utf-8"))["city"] == "Thiès"
    assert len(list(paths[0].parent.iterdir())) == 1
