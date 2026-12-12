"""Test de bout en bout de src/main.py : API simulée, fichiers dans un dossier temporaire."""

from __future__ import annotations

from datetime import date

import duckdb
import httpx
import polars as pl
import pytest
from tenacity import wait_none

from src import config, extract, main

DAY = date(2026, 12, 10)


@pytest.fixture(autouse=True)
def no_wait(monkeypatch):
    monkeypatch.setattr(extract, "_WAIT", wait_none())


def payload(variables):
    """Payload valide : 24 heures, toutes les valeurs dans les bornes."""
    hourly = {"time": [f"2026-12-10T{h:02d}:00" for h in range(24)]}
    for name in variables:
        hourly[name] = [10.0] * 24
    return {"hourly": hourly}


def ok_handler(request):
    variables = (
        config.AIR_QUALITY_VARIABLES
        if request.url.host.startswith("air-quality")
        else config.WEATHER_VARIABLES
    )
    return httpx.Response(200, json=payload(variables))


def failing_for_thies(request):
    if float(request.url.params["latitude"]) == pytest.approx(config.CITIES["Thiès"]["latitude"]):
        return httpx.Response(500)
    return ok_handler(request)


def run(tmp_path, handler, **kwargs):
    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        return main.run(
            DAY,
            client=client,
            processed_dir=tmp_path / "processed",
            db_path=tmp_path / "w.duckdb",
            **kwargs,
        )


def table_count(tmp_path):
    with duckdb.connect(str(tmp_path / "w.duckdb"), read_only=True) as con:
        return con.execute("SELECT count(*) FROM daily_indicators").fetchone()[0]


def test_pipeline_end_to_end(tmp_path):
    assert run(tmp_path, ok_handler) == 0

    parquet = tmp_path / "processed" / "date=2026-12-10" / "part-0.parquet"
    assert pl.read_parquet(parquet).height == 3
    assert table_count(tmp_path) == 3


def test_pipeline_twice_creates_no_duplicates(tmp_path):
    assert run(tmp_path, ok_handler) == 0
    assert run(tmp_path, ok_handler) == 0

    parquet = tmp_path / "processed" / "date=2026-12-10" / "part-0.parquet"
    assert pl.read_parquet(parquet).height == 3
    assert table_count(tmp_path) == 3


def test_one_failing_city_still_loads_the_others_but_exits_1(tmp_path):
    assert run(tmp_path, failing_for_thies) == 1
    assert table_count(tmp_path) == 2


def test_all_cities_failing_exits_1_and_loads_nothing(tmp_path):
    assert run(tmp_path, lambda request: httpx.Response(500)) == 1
    assert not (tmp_path / "w.duckdb").exists()
