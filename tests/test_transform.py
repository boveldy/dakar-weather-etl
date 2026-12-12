"""Tests de src/transform.py : données synthétiques, aucun réseau."""

from __future__ import annotations

from datetime import UTC, date, datetime

import polars as pl
import pytest

from src import config, transform

STAMP = datetime(2026, 12, 11, 6, 0, tzinfo=UTC)


def make_result(city="Dakar", **overrides):
    """Résultat d'extraction synthétique : T 20→43 °C, HR 50 %, PM2.5=10, PM10=40."""
    times = [f"2026-12-10T{h:02d}:00" for h in range(24)]
    weather = {
        "time": times,
        "temperature_2m": [20.0 + h for h in range(24)],
        "relative_humidity_2m": [50.0] * 24,
        "apparent_temperature": [20.0 + h for h in range(24)],
        "precipitation": [0.0] * 24,
        "wind_speed_10m": [float(h) for h in range(24)],
    }
    air = {
        "time": times,
        "pm2_5": [10.0] * 24,
        "pm10": [40.0] * 24,
        "dust": [5.0] * 24,
        "european_aqi": [30.0] * 24,
    }
    for key, values in overrides.items():
        (weather if key in weather else air)[key] = values
    return {
        "city": city,
        "date": "2026-12-10",
        "weather": {"hourly": weather},
        "air_quality": {"hourly": air},
    }


def first_row(results):
    return transform.transform(results, ingested_at=STAMP).row(0, named=True)


# --- Indice de chaleur -------------------------------------------------------
def heat_index(temp, humidity, apparent=0.0):
    df = pl.DataFrame({"t": [temp], "rh": [humidity], "app": [apparent]})
    expr = transform.heat_index_expr(pl.col("t"), pl.col("rh"), pl.col("app"))
    return df.select(expr.alias("hi"))["hi"][0]


def test_heat_index_matches_noaa_reference():
    # 90 °F (32,22 °C) et 70 % d'humidité => ~105,9 °F => ~41,07 °C
    assert heat_index(32.2222, 70.0) == pytest.approx(41.07, abs=0.1)


def test_heat_index_uses_apparent_temperature_when_cool():
    assert heat_index(20.0, 60.0, apparent=19.0) == pytest.approx(19.0)


def test_heat_index_increases_with_humidity():
    assert heat_index(35.0, 80.0) > heat_index(35.0, 40.0)


# --- Niveaux d'alerte --------------------------------------------------------
def test_level_expr_boundaries():
    df = pl.DataFrame(
        {"v": [None, 10.0, 15.0, 15.1, 35.0, 55.0, 56.0]}, schema={"v": pl.Float64}
    )
    expr = transform.level_expr(pl.col("v"), config.PM25_THRESHOLDS, config.POLLUTION_LABELS)
    levels = df.select(expr.alias("lvl"))["lvl"].to_list()
    assert levels == [None, "NORMAL", "NORMAL", "ELEVE", "ELEVE", "TRES_ELEVE", "DANGEREUX"]


# --- Nettoyage ---------------------------------------------------------------
def test_to_hourly_frame_is_long_format():
    df = transform.to_hourly_frame([make_result("Dakar"), make_result("Thiès")])
    assert df.height == 48
    assert df["time"].dtype == pl.Datetime
    assert set(df["city"]) == {"Dakar", "Thiès"}


def test_to_hourly_frame_rejects_empty_results():
    with pytest.raises(ValueError):
        transform.to_hourly_frame([])


def test_clean_hourly_nulls_out_of_range_and_flags_suspect():
    temps = [20.0 + h for h in range(24)]
    temps[5] = 80.0  # impossible
    cleaned = transform.clean_hourly(transform.to_hourly_frame([make_result(temperature_2m=temps)]))
    assert cleaned["temperature_2m"][5] is None
    assert cleaned["suspect"][5] is True
    assert cleaned["suspect"].sum() == 1


def test_clean_hourly_removes_duplicates():
    df = transform.to_hourly_frame([make_result()])
    cleaned = transform.clean_hourly(pl.concat([df, df.head(3)]))
    assert cleaned.height == 24


# --- Pipeline complet --------------------------------------------------------
def test_transform_nominal_day():
    row = first_row([make_result()])
    assert row["city"] == "Dakar"
    assert row["date"] == date(2026, 12, 10)
    assert row["temp_mean_c"] == 31.5
    assert row["temp_max_c"] == 43.0
    assert row["temp_min_c"] == 20.0
    assert row["precip_total_mm"] == 0.0
    assert row["wind_max_kmh"] == 23.0
    assert row["pm25_mean"] == 10.0
    assert row["pm10_mean"] == 40.0
    assert row["pm25_alert"] == "NORMAL"
    assert row["pm10_alert"] == "NORMAL"
    assert row["heat_index_max_c"] > row["temp_max_c"]
    assert row["heat_alert"] == "EXTREME"
    assert row["complete_hours"] == 24
    assert row["quality_flag"] == "OK"
    assert row["ingested_at"].replace(tzinfo=None) == STAMP.replace(tzinfo=None)


def test_transform_output_schema_and_one_row_per_city():
    out = transform.transform([make_result("Thiès"), make_result("Dakar")], ingested_at=STAMP)
    assert out.columns == transform.OUTPUT_COLUMNS
    assert out["city"].to_list() == ["Dakar", "Thiès"]


def test_transform_pollution_alerts():
    row = first_row([make_result(pm2_5=[40.0] * 24, pm10=[200.0] * 24)])
    assert row["pm25_alert"] == "TRES_ELEVE"
    assert row["pm10_alert"] == "DANGEREUX"


def test_transform_partial_day_is_flagged():
    pm10 = [40.0] * 24
    for hour in (2, 3, 4):
        pm10[hour] = None
    row = first_row([make_result(pm10=pm10, precipitation=[None] * 24)])
    assert row["quality_flag"] == "PARTIAL"
    assert row["complete_hours"] == 21
    assert row["pm10_mean"] == 40.0
    assert row["precip_total_mm"] is None


def test_transform_suspect_value_is_flagged_and_excluded():
    temps = [20.0 + h for h in range(24)]
    temps[5] = 99.0
    row = first_row([make_result(temperature_2m=temps)])
    assert row["quality_flag"] == "SUSPECT"
    assert row["temp_max_c"] == 43.0


def test_validate_output_rejects_duplicates():
    row = {"city": "Dakar", "date": date(2026, 12, 10)}
    with pytest.raises(transform.TransformError):
        transform.validate_output(pl.DataFrame([row, row]))


def test_validate_output_rejects_empty():
    empty = pl.DataFrame({"city": [], "date": []})
    with pytest.raises(transform.TransformError):
        transform.validate_output(empty)
