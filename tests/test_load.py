"""Tests de src/load.py : Parquet partitionné, DuckDB, idempotence."""

from __future__ import annotations

from datetime import date, datetime

import duckdb
import polars as pl
import pytest

from src import load

D1 = date(2026, 12, 10)
D2 = date(2026, 12, 11)


def make_df(pairs, pm25=10.0, heat_alert="NORMAL"):
    """DataFrame de sortie synthétique : une ligne par (ville, date)."""
    n = len(pairs)
    return pl.DataFrame(
        {
            "city": [city for city, _ in pairs],
            "date": [day for _, day in pairs],
            "temp_mean_c": [25.0] * n,
            "temp_max_c": [30.0] * n,
            "temp_min_c": [20.0] * n,
            "humidity_mean_pct": [60.0] * n,
            "heat_index_max_c": [31.0] * n,
            "precip_total_mm": [0.0] * n,
            "wind_max_kmh": [15.0] * n,
            "pm25_mean": [pm25] * n,
            "pm25_max": [pm25] * n,
            "pm10_mean": [40.0] * n,
            "pm10_max": [50.0] * n,
            "pm25_alert": ["NORMAL"] * n,
            "pm10_alert": ["NORMAL"] * n,
            "heat_alert": [heat_alert] * n,
            "complete_hours": pl.Series([24] * n, dtype=pl.Int32),
            "quality_flag": ["OK"] * n,
            "ingested_at": [datetime(2026, 12, 11, 6, 0)] * n,
        }
    )


def query(db_path, sql):
    with duckdb.connect(str(db_path), read_only=True) as con:
        return con.execute(sql).fetchall()


# --- Parquet -----------------------------------------------------------------
def test_write_parquet_creates_date_partition(tmp_path):
    paths = load.write_parquet(make_df([("Dakar", D1), ("Thiès", D1)]), tmp_path)

    assert [p.parent.name for p in paths] == ["date=2026-12-10"]
    assert pl.read_parquet(paths[0]).height == 2


def test_write_parquet_one_partition_per_date(tmp_path):
    paths = load.write_parquet(make_df([("Dakar", D1), ("Dakar", D2)]), tmp_path)

    assert sorted(p.parent.name for p in paths) == ["date=2026-12-10", "date=2026-12-11"]


def test_write_parquet_is_idempotent(tmp_path):
    df = make_df([("Dakar", D1), ("Thiès", D1)])

    load.write_parquet(df, tmp_path)
    paths = load.write_parquet(df, tmp_path)

    assert pl.read_parquet(paths[0]).height == 2
    assert [f.name for f in paths[0].parent.iterdir()] == ["part-0.parquet"]


def test_write_parquet_rerun_replaces_city_and_keeps_others(tmp_path):
    load.write_parquet(make_df([("Dakar", D1), ("Thiès", D1)], pm25=10.0), tmp_path)

    paths = load.write_parquet(make_df([("Dakar", D1)], pm25=99.0), tmp_path)

    out = pl.read_parquet(paths[0]).sort("city")
    assert out["city"].to_list() == ["Dakar", "Thiès"]
    assert out["pm25_mean"].to_list() == [99.0, 10.0]


# --- DuckDB ------------------------------------------------------------------
def test_load_duckdb_inserts_rows(tmp_path):
    paths = load.write_parquet(make_df([("Dakar", D1), ("Thiès", D1)]), tmp_path / "p")
    db = tmp_path / "w.duckdb"

    total = load.load_duckdb(paths, db)

    assert total == 2
    assert query(db, "SELECT count(*) FROM daily_indicators") == [(2,)]


def test_load_duckdb_is_idempotent(tmp_path):
    paths = load.write_parquet(make_df([("Dakar", D1), ("Thiès", D1)]), tmp_path / "p")
    db = tmp_path / "w.duckdb"

    load.load_duckdb(paths, db)
    load.load_duckdb(paths, db)
    total = load.load_duckdb(paths, db)

    assert total == 2


def test_load_duckdb_upsert_updates_existing_row(tmp_path):
    db = tmp_path / "w.duckdb"
    first = load.write_parquet(make_df([("Dakar", D1)], pm25=10.0), tmp_path / "p")
    load.load_duckdb(first, db)

    second = load.write_parquet(make_df([("Dakar", D1)], pm25=77.0), tmp_path / "p")
    total = load.load_duckdb(second, db)

    assert total == 1
    assert query(db, "SELECT pm25_mean FROM daily_indicators") == [(77.0,)]


def test_primary_key_blocks_duplicates(tmp_path):
    paths = load.write_parquet(make_df([("Dakar", D1)]), tmp_path / "p")
    db = tmp_path / "w.duckdb"
    load.load_duckdb(paths, db)

    with (
        duckdb.connect(str(db)) as con,
        pytest.raises(duckdb.ConstraintException),
    ):
        con.execute("INSERT INTO daily_indicators (city, date) VALUES ('Dakar', '2026-12-10')")


def test_latest_alerts_view_lists_only_non_normal(tmp_path):
    db = tmp_path / "w.duckdb"
    normal = load.write_parquet(make_df([("Thiès", D1)]), tmp_path / "p")
    danger = load.write_parquet(make_df([("Dakar", D1)], heat_alert="DANGER"), tmp_path / "p")

    load.load_duckdb(normal, db)
    load.load_duckdb(danger, db)

    assert query(db, "SELECT city FROM v_latest_alerts") == [("Dakar",)]


# --- load() ------------------------------------------------------------------
def test_load_full_flow(tmp_path):
    result = load.load(
        make_df([("Dakar", D1)]), processed_dir=tmp_path / "p", db_path=tmp_path / "w.duckdb"
    )

    assert result.duckdb_rows == 1
    assert len(result.parquet_paths) == 1


def test_load_skip_duckdb_creates_no_database(tmp_path):
    db = tmp_path / "w.duckdb"

    result = load.load(
        make_df([("Dakar", D1)]), processed_dir=tmp_path / "p", db_path=db, skip_duckdb=True
    )

    assert result.duckdb_rows is None
    assert not db.exists()
