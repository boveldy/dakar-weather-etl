"""Extraction : récupère les données horaires brutes d'Open-Meteo pour une journée.

Usage autonome (test rapide) :
    python -m src.extract --date 2026-12-10 --save-raw
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import unicodedata
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
from tenacity import Retrying, retry_if_exception, stop_after_attempt, wait_exponential

from src import config

log = logging.getLogger(__name__)

Payload = dict[str, Any]

# Attente entre deux tentatives (remplaçable dans les tests).
_WAIT = wait_exponential(multiplier=1, min=1, max=8)


class ExtractError(Exception):
    """Réponse API invalide ou inexploitable."""


def default_target_date() -> date:
    """Journée J-1 (UTC = Africa/Dakar) : la dernière journée complète."""
    return datetime.now(UTC).date() - timedelta(days=1)


def _is_transient(exc: BaseException) -> bool:
    """Erreurs qui méritent une nouvelle tentative : réseau, 429, 5xx."""
    if isinstance(exc, httpx.TransportError):
        return True
    if isinstance(exc, httpx.HTTPStatusError):
        code = exc.response.status_code
        return code == 429 or code >= 500
    return False


def _get_json(client: httpx.Client, url: str, params: dict[str, Any]) -> Payload:
    """GET avec retries (backoff exponentiel) et retour JSON."""
    for attempt in Retrying(
        stop=stop_after_attempt(config.MAX_ATTEMPTS),
        wait=_WAIT,
        retry=retry_if_exception(_is_transient),
        reraise=True,
    ):
        with attempt:
            response = client.get(url, params=params)
            response.raise_for_status()
            return response.json()
    raise ExtractError("Retries épuisés")  # inatteignable, rassure les linters


def validate_payload(payload: Any, variables: tuple[str, ...], label: str) -> None:
    """Vérifie la structure `hourly` : variables présentes, 24 points chacune."""
    hourly = payload.get("hourly") if isinstance(payload, dict) else None
    if not isinstance(hourly, dict):
        raise ExtractError(f"{label} : bloc 'hourly' absent")
    for key in ("time", *variables):
        values = hourly.get(key)
        if not isinstance(values, list):
            raise ExtractError(f"{label} : variable '{key}' absente")
        if len(values) != config.HOURS_PER_DAY:
            raise ExtractError(
                f"{label} : '{key}' contient {len(values)} points "
                f"au lieu de {config.HOURS_PER_DAY}"
            )


def _params(city: str, variables: tuple[str, ...], target_date: date) -> dict[str, Any]:
    coords = config.CITIES[city]
    day = target_date.isoformat()
    return {
        "latitude": coords["latitude"],
        "longitude": coords["longitude"],
        "hourly": ",".join(variables),
        "start_date": day,
        "end_date": day,
        "timezone": config.TIMEZONE,
    }


def fetch_city(client: httpx.Client, city: str, target_date: date) -> Payload:
    """Récupère et valide météo + qualité de l'air d'une ville pour une date."""
    weather = _get_json(
        client, config.WEATHER_URL, _params(city, config.WEATHER_VARIABLES, target_date)
    )
    validate_payload(weather, config.WEATHER_VARIABLES, f"{city}/météo")

    air = _get_json(
        client, config.AIR_QUALITY_URL, _params(city, config.AIR_QUALITY_VARIABLES, target_date)
    )
    validate_payload(air, config.AIR_QUALITY_VARIABLES, f"{city}/air")

    return {
        "city": city,
        "date": target_date.isoformat(),
        "weather": weather,
        "air_quality": air,
    }


def extract_all(
    target_date: date,
    cities: list[str] | None = None,
    client: httpx.Client | None = None,
) -> tuple[list[Payload], dict[str, str]]:
    """Extrait toutes les villes. Une ville en échec n'arrête pas les autres.

    Retourne (résultats réussis, {ville: message d'erreur}).
    """
    names = list(cities) if cities else list(config.CITIES)
    unknown = [name for name in names if name not in config.CITIES]
    if unknown:
        raise ValueError(f"Villes inconnues : {unknown}")

    own_client = client is None
    if client is None:
        client = httpx.Client(timeout=config.HTTP_TIMEOUT_S)

    results: list[Payload] = []
    errors: dict[str, str] = {}
    try:
        for city in names:
            try:
                results.append(fetch_city(client, city, target_date))
                log.info("%s : extraction OK (%s)", city, target_date)
            except (httpx.HTTPError, ExtractError, ValueError) as exc:
                errors[city] = str(exc)
                log.error("%s : extraction en échec : %s", city, exc)
    finally:
        if own_client:
            client.close()
    return results, errors


def _slug(name: str) -> str:
    ascii_name = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode()
    return ascii_name.lower().replace(" ", "_").replace("-", "_")


def save_raw(
    results: list[Payload], target_date: date, raw_dir: Path | None = None
) -> list[Path]:
    """Sauvegarde les JSON bruts dans data/raw/date=YYYY-MM-DD/ (écrasés si rejeu)."""
    folder = (raw_dir or config.RAW_DIR) / f"date={target_date.isoformat()}"
    folder.mkdir(parents=True, exist_ok=True)
    paths: list[Path] = []
    for item in results:
        path = folder / f"{_slug(item['city'])}.json"
        path.write_text(json.dumps(item, ensure_ascii=False), encoding="utf-8")
        paths.append(path)
    return paths


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Extraction Open-Meteo (météo + air)")
    parser.add_argument(
        "--date", type=date.fromisoformat, default=None, help="YYYY-MM-DD (défaut : J-1)"
    )
    parser.add_argument("--cities", nargs="+", default=None, help="Sous-ensemble de villes")
    parser.add_argument("--save-raw", action="store_true", help="Écrit les JSON dans data/raw/")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s : %(message)s"
    )
    target = args.date or default_target_date()
    results, errors = extract_all(target, args.cities)
    if args.save_raw:
        save_raw(results, target)
    log.info("Extraction terminée : %d OK, %d échec(s)", len(results), len(errors))
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
