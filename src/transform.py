"""Transformation : nettoyage Polars, indicateurs journaliers, alertes, qualité.

Fonctions pures : aucun accès réseau ni disque. Entrée = sortie de `extract_all`.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import polars as pl

from src import config

OUTPUT_COLUMNS = [
    "city",
    "date",
    "temp_mean_c",
    "temp_max_c",
    "temp_min_c",
    "humidity_mean_pct",
    "heat_index_max_c",
    "precip_total_mm",
    "wind_max_kmh",
    "pm25_mean",
    "pm25_max",
    "pm10_mean",
    "pm10_max",
    "pm25_alert",
    "pm10_alert",
    "heat_alert",
    "complete_hours",
    "quality_flag",
    "ingested_at",
]


class TransformError(Exception):
    """Données de sortie incohérentes."""


# --- 1. Payloads bruts -> DataFrame horaire ----------------------------------
def _hourly_frame(hourly: dict[str, list[Any]], variables: tuple[str, ...]) -> pl.DataFrame:
    columns = [pl.Series("time", hourly["time"], dtype=pl.String)]
    columns += [pl.Series(v, hourly[v], dtype=pl.Float64, strict=False) for v in variables]
    return pl.DataFrame(columns).with_columns(pl.col("time").str.to_datetime("%Y-%m-%dT%H:%M"))


def to_hourly_frame(results: list[dict[str, Any]]) -> pl.DataFrame:
    """Format long : une ligne par ville et par heure, météo + air jointes."""
    if not results:
        raise ValueError("Aucun résultat à transformer")
    frames = []
    for item in results:
        weather = _hourly_frame(item["weather"]["hourly"], config.WEATHER_VARIABLES)
        air = _hourly_frame(item["air_quality"]["hourly"], config.AIR_QUALITY_VARIABLES)
        frames.append(
            weather.join(air, on="time", how="left").with_columns(
                pl.lit(item["city"]).alias("city")
            )
        )
    return pl.concat(frames).select(
        "city", "time", *config.WEATHER_VARIABLES, *config.AIR_QUALITY_VARIABLES
    )


# --- 2. Nettoyage ------------------------------------------------------------
def clean_hourly(df: pl.DataFrame) -> pl.DataFrame:
    """Dédoublonne, annule les valeurs hors bornes (flag `suspect`), marque `complete`."""
    out_of_range = {
        name: (pl.col(name) < low) | (pl.col(name) > high)
        for name, (low, high) in config.BOUNDS.items()
    }
    return (
        df.unique(subset=["city", "time"], keep="first", maintain_order=True)
        .with_columns(
            pl.any_horizontal([cond.fill_null(False) for cond in out_of_range.values()]).alias(
                "suspect"
            )
        )
        .with_columns(
            [
                pl.when(cond).then(None).otherwise(pl.col(name)).alias(name)
                for name, cond in out_of_range.items()
            ]
        )
        .with_columns(
            pl.all_horizontal([pl.col(c).is_not_null() for c in config.KEY_VARIABLES]).alias(
                "complete"
            )
        )
    )


# --- 3. Indicateurs ----------------------------------------------------------
def heat_index_expr(temp_c: pl.Expr, humidity: pl.Expr, apparent_c: pl.Expr) -> pl.Expr:
    """Indice de chaleur en °C (régression de Rothfusz, NOAA).

    Appliqué si T >= HEAT_MIN_TEMP_C, sinon on retourne la température ressentie.
    """
    t = temp_c * 9 / 5 + 32  # °F
    rh = humidity
    base = (
        -42.379
        + 2.04901523 * t
        + 10.14333127 * rh
        - 0.22475541 * t * rh
        - 0.00683783 * t * t
        - 0.05481717 * rh * rh
        + 0.00122874 * t * t * rh
        + 0.00085282 * t * rh * rh
        - 0.00000199 * t * t * rh * rh
    )
    dry_adjust = (
        pl.when((rh < 13) & (t >= 80) & (t <= 112))
        .then(-((13 - rh) / 4) * ((17 - (t - 95).abs()) / 17).sqrt())
        .otherwise(0.0)
    )
    humid_adjust = (
        pl.when((rh > 85) & (t >= 80) & (t <= 87))
        .then(((rh - 85) / 10) * ((87 - t) / 5))
        .otherwise(0.0)
    )
    heat_c = (base + dry_adjust + humid_adjust - 32) * 5 / 9
    return pl.when(temp_c >= config.HEAT_MIN_TEMP_C).then(heat_c).otherwise(apparent_c)


def level_expr(value: pl.Expr, thresholds: tuple[float, ...], labels: tuple[str, ...]) -> pl.Expr:
    """Niveau d'alerte : premier seuil >= valeur, sinon dernier niveau. Null si valeur nulle."""
    expr = pl.when(value.is_null()).then(pl.lit(None, dtype=pl.String))
    for limit, label in zip(thresholds, labels, strict=False):
        expr = expr.when(value <= limit).then(pl.lit(label))
    return expr.otherwise(pl.lit(labels[-1]))


def _sum_or_null(name: str) -> pl.Expr:
    """Somme, mais null (et non 0) si toutes les valeurs sont absentes."""
    col = pl.col(name)
    return pl.when(col.count() > 0).then(col.sum()).otherwise(None)


def daily_indicators(df: pl.DataFrame) -> pl.DataFrame:
    """Agrégation journalière par ville (attend `heat_index_c`, `suspect`, `complete`)."""
    return df.group_by("city", pl.col("time").dt.date().alias("date"), maintain_order=True).agg(
        pl.col("temperature_2m").mean().round(2).alias("temp_mean_c"),
        pl.col("temperature_2m").max().round(2).alias("temp_max_c"),
        pl.col("temperature_2m").min().round(2).alias("temp_min_c"),
        pl.col("relative_humidity_2m").mean().round(2).alias("humidity_mean_pct"),
        pl.col("heat_index_c").max().round(2).alias("heat_index_max_c"),
        _sum_or_null("precipitation").round(2).alias("precip_total_mm"),
        pl.col("wind_speed_10m").max().round(2).alias("wind_max_kmh"),
        pl.col("pm2_5").mean().round(2).alias("pm25_mean"),
        pl.col("pm2_5").max().round(2).alias("pm25_max"),
        pl.col("pm10").mean().round(2).alias("pm10_mean"),
        pl.col("pm10").max().round(2).alias("pm10_max"),
        pl.col("complete").sum().cast(pl.Int32).alias("complete_hours"),
        pl.col("suspect").any().alias("has_suspect"),
    )


def add_alerts_and_quality(df: pl.DataFrame) -> pl.DataFrame:
    """Ajoute les niveaux d'alerte et `quality_flag` (SUSPECT > PARTIAL > OK)."""
    return df.with_columns(
        level_expr(pl.col("pm25_mean"), config.PM25_THRESHOLDS, config.POLLUTION_LABELS).alias(
            "pm25_alert"
        ),
        level_expr(pl.col("pm10_mean"), config.PM10_THRESHOLDS, config.POLLUTION_LABELS).alias(
            "pm10_alert"
        ),
        level_expr(pl.col("heat_index_max_c"), config.HEAT_THRESHOLDS, config.HEAT_LABELS).alias(
            "heat_alert"
        ),
        pl.when(pl.col("has_suspect"))
        .then(pl.lit("SUSPECT"))
        .when(pl.col("complete_hours") < config.HOURS_PER_DAY)
        .then(pl.lit("PARTIAL"))
        .otherwise(pl.lit("OK"))
        .alias("quality_flag"),
    )


# --- 4. Validation de sortie et point d'entrée -------------------------------
def validate_output(df: pl.DataFrame) -> None:
    """Contrôles finaux : non vide, une seule ligne par (ville, date)."""
    if df.is_empty():
        raise TransformError("Aucune ligne produite")
    if df.select("city", "date").is_duplicated().any():
        raise TransformError("Doublons (city, date) dans la sortie")


def _to_naive_utc(moment: datetime) -> datetime:
    """UTC sans fuseau : évite toute dépendance à la base de fuseaux (tzdata) sous Windows."""
    if moment.tzinfo is not None:
        moment = moment.astimezone(UTC)
    return moment.replace(tzinfo=None)


def transform(results: list[dict[str, Any]], ingested_at: datetime | None = None) -> pl.DataFrame:
    """Pipeline complet : payloads bruts -> 1 ligne par ville et par jour."""
    stamp = _to_naive_utc(ingested_at or datetime.now(UTC))
    hourly = clean_hourly(to_hourly_frame(results)).with_columns(
        heat_index_expr(
            pl.col("temperature_2m"),
            pl.col("relative_humidity_2m"),
            pl.col("apparent_temperature"),
        ).alias("heat_index_c")
    )
    daily = add_alerts_and_quality(daily_indicators(hourly))
    output = (
        daily.with_columns(pl.lit(stamp).alias("ingested_at"))
        .select(OUTPUT_COLUMNS)
        .sort("city", "date")
    )
    validate_output(output)
    return output
