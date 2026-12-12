"""Configuration centrale : villes, API, seuils, chemins. Aucune logique ici."""

from __future__ import annotations

from pathlib import Path

# --- Chemins -----------------------------------------------------------------
ROOT_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT_DIR / "data"
RAW_DIR = DATA_DIR / "raw"
PROCESSED_DIR = DATA_DIR / "processed"
WAREHOUSE_PATH = DATA_DIR / "warehouse" / "weather.duckdb"

# --- Villes ciblées ----------------------------------------------------------
CITIES: dict[str, dict[str, float]] = {
    "Dakar": {"latitude": 14.6937, "longitude": -17.4441},
    "Thiès": {"latitude": 14.7910, "longitude": -16.9359},
    "Saint-Louis": {"latitude": 16.0179, "longitude": -16.4896},
}

# --- API Open-Meteo (gratuite, sans clé) ------------------------------------
TIMEZONE = "Africa/Dakar"
WEATHER_URL = "https://api.open-meteo.com/v1/forecast"
AIR_QUALITY_URL = "https://air-quality-api.open-meteo.com/v1/air-quality"

WEATHER_VARIABLES: tuple[str, ...] = (
    "temperature_2m",
    "relative_humidity_2m",
    "apparent_temperature",
    "precipitation",
    "wind_speed_10m",
)
AIR_QUALITY_VARIABLES: tuple[str, ...] = (
    "pm2_5",
    "pm10",
    "dust",
    "european_aqi",
)

HOURS_PER_DAY = 24

# --- Réseau ------------------------------------------------------------------
HTTP_TIMEOUT_S = 15.0
MAX_ATTEMPTS = 3

# --- Qualité des données -----------------------------------------------------
# Bornes de validité (min, max) : hors bornes => valeur mise à null + flag SUSPECT.
BOUNDS: dict[str, tuple[float, float]] = {
    "temperature_2m": (-10.0, 55.0),
    "relative_humidity_2m": (0.0, 100.0),
    "apparent_temperature": (-20.0, 70.0),
    "precipitation": (0.0, 500.0),
    "wind_speed_10m": (0.0, 250.0),
    "pm2_5": (0.0, 1000.0),
    "pm10": (0.0, 2000.0),
    "dust": (0.0, 2000.0),
    "european_aqi": (0.0, 500.0),
}
# Variables indispensables : une heure sans l'une d'elles est "incomplète".
KEY_VARIABLES: tuple[str, ...] = ("temperature_2m", "relative_humidity_2m", "pm2_5", "pm10")

# --- Seuils d'alerte (limite haute INCLUSE : valeur <= seuil => niveau correspondant)
POLLUTION_LABELS: tuple[str, ...] = ("NORMAL", "ELEVE", "TRES_ELEVE", "DANGEREUX")
PM25_THRESHOLDS: tuple[float, ...] = (15.0, 35.0, 55.0)  # µg/m³, moyenne 24 h
PM10_THRESHOLDS: tuple[float, ...] = (45.0, 100.0, 150.0)  # µg/m³, moyenne 24 h

HEAT_LABELS: tuple[str, ...] = ("NORMAL", "VIGILANCE", "DANGER", "EXTREME")
HEAT_THRESHOLDS: tuple[float, ...] = (32.0, 39.0, 45.0)  # °C, indice de chaleur max
HEAT_MIN_TEMP_C = 27.0  # en dessous, Rothfusz non applicable : on prend la T° ressentie
