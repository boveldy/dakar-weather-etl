"""Orchestration du pipeline : extract -> transform -> load.

Usage :
    python -m src.main                      # J-1, 3 villes
    python -m src.main --date 2026-12-10    # rejeu / backfill
"""

from __future__ import annotations

import argparse
import logging
import sys
from datetime import date
from pathlib import Path

import httpx

from src import extract, load, transform

log = logging.getLogger(__name__)


def run(
    target_date: date,
    cities: list[str] | None = None,
    skip_duckdb: bool = False,
    save_raw: bool = False,
    client: httpx.Client | None = None,
    processed_dir: Path | None = None,
    db_path: Path | None = None,
) -> int:
    """Exécute le pipeline. Code de sortie : 0 si tout est OK, 1 sinon.

    Une ville en échec n'empêche pas le chargement des autres (mais le code sera 1).
    """
    results, errors = extract.extract_all(target_date, cities, client=client)
    if save_raw:
        extract.save_raw(results, target_date)

    if results:
        df = transform.transform(results)
        summary = load.load(df, processed_dir, db_path, skip_duckdb)
        flags = df["quality_flag"].value_counts().to_dicts()
        log.info("Transformation : %d ligne(s), qualité %s", df.height, flags)
        log.info(
            "Chargement : %d partition(s) Parquet, DuckDB = %s ligne(s) au total",
            len(summary.parquet_paths),
            summary.duckdb_rows if summary.duckdb_rows is not None else "ignoré",
        )
    else:
        log.error("Aucune donnée extraite : rien à charger")

    if errors:
        log.error("Villes en échec : %s", ", ".join(errors))
    return 1 if errors or not results else 0


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Pipeline ETL météo et air (Sénégal)")
    parser.add_argument(
        "--date", type=date.fromisoformat, default=None, help="YYYY-MM-DD (défaut : J-1)"
    )
    parser.add_argument("--cities", nargs="+", default=None, help="Sous-ensemble de villes")
    parser.add_argument("--skip-duckdb", action="store_true", help="Parquet uniquement")
    parser.add_argument("--save-raw", action="store_true", help="Conserve les JSON dans data/raw/")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s : %(message)s"
    )
    logging.getLogger("httpx").setLevel(logging.WARNING)  # coupe le bruit des requêtes
    target = args.date or extract.default_target_date()
    log.info("Démarrage du pipeline pour %s", target)
    return run(target, args.cities, args.skip_duckdb, args.save_raw)


if __name__ == "__main__":
    sys.exit(main())
