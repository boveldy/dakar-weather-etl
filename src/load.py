"""Chargement : Parquet partitionné par date + DuckDB, de façon idempotente.

Clé métier : (city, date). Relancer le pipeline pour la même date remplace les lignes
existantes de ces villes (jamais de doublon) et conserve celles des autres villes.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

import duckdb
import polars as pl

from src import config
from src.transform import OUTPUT_COLUMNS

PART_NAME = "part-0.parquet"

_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS daily_indicators (
    city VARCHAR NOT NULL,
    date DATE NOT NULL,
    temp_mean_c DOUBLE,
    temp_max_c DOUBLE,
    temp_min_c DOUBLE,
    humidity_mean_pct DOUBLE,
    heat_index_max_c DOUBLE,
    precip_total_mm DOUBLE,
    wind_max_kmh DOUBLE,
    pm25_mean DOUBLE,
    pm25_max DOUBLE,
    pm10_mean DOUBLE,
    pm10_max DOUBLE,
    pm25_alert VARCHAR,
    pm10_alert VARCHAR,
    heat_alert VARCHAR,
    complete_hours INTEGER,
    quality_flag VARCHAR,
    ingested_at TIMESTAMP,
    PRIMARY KEY (city, date)
)
"""

_VIEW_SQL = """
CREATE OR REPLACE VIEW v_latest_alerts AS
SELECT * FROM daily_indicators
WHERE date = (SELECT max(date) FROM daily_indicators)
  AND (pm25_alert <> 'NORMAL' OR pm10_alert <> 'NORMAL' OR heat_alert <> 'NORMAL')
"""


@dataclass
class LoadResult:
    parquet_paths: list[Path]
    duckdb_rows: int | None  # total de lignes dans la table (None si DuckDB ignoré)


# --- Parquet -----------------------------------------------------------------
def _merge_with_existing(new_rows: pl.DataFrame, target: Path) -> pl.DataFrame:
    """Remplace par (city, date) les lignes déjà présentes, garde les autres villes."""
    if not target.exists():
        return new_rows.sort("city")
    kept = pl.read_parquet(target).filter(~pl.col("city").is_in(new_rows["city"].to_list()))
    return pl.concat([kept, new_rows], how="vertical_relaxed").sort("city")


def write_parquet(df: pl.DataFrame, processed_dir: Path | None = None) -> list[Path]:
    """Écrit data/processed/date=YYYY-MM-DD/part-0.parquet (un fichier par date)."""
    base = processed_dir or config.PROCESSED_DIR
    paths: list[Path] = []
    for day in sorted(df["date"].unique().to_list()):
        target = base / f"date={day.isoformat()}" / PART_NAME
        target.parent.mkdir(parents=True, exist_ok=True)
        merged = _merge_with_existing(df.filter(pl.col("date") == day), target)
        tmp = target.with_suffix(".tmp")
        merged.write_parquet(tmp, compression="zstd")
        os.replace(tmp, target)  # remplacement atomique
        paths.append(target)
    return paths


# --- DuckDB ------------------------------------------------------------------
def load_duckdb(parquet_paths: list[Path], db_path: Path | None = None) -> int:
    """Upsert des partitions Parquet dans DuckDB. Retourne le total de lignes de la table."""
    path = db_path or config.WAREHOUSE_PATH
    path.parent.mkdir(parents=True, exist_ok=True)
    cols = ", ".join(OUTPUT_COLUMNS)
    con = duckdb.connect(str(path))
    try:
        con.execute(_TABLE_SQL)
        con.execute(_VIEW_SQL)
        con.execute("BEGIN")
        try:
            for parquet in parquet_paths:
                literal = parquet.as_posix().replace("'", "''")
                con.execute(
                    f"INSERT OR REPLACE INTO daily_indicators ({cols}) "
                    f"SELECT {cols} FROM read_parquet('{literal}')"
                )
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            raise
        return con.execute("SELECT count(*) FROM daily_indicators").fetchone()[0]
    finally:
        con.close()


def load(
    df: pl.DataFrame,
    processed_dir: Path | None = None,
    db_path: Path | None = None,
    skip_duckdb: bool = False,
) -> LoadResult:
    """Parquet d'abord (source de vérité), puis DuckDB à partir des partitions."""
    paths = write_parquet(df, processed_dir)
    rows = None if skip_duckdb else load_duckdb(paths, db_path)
    return LoadResult(parquet_paths=paths, duckdb_rows=rows)
