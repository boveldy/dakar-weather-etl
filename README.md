# Dakar Weather ETL

Pipeline ETL Python **quotidien, idempotent et testé** qui collecte la météo et la qualité de l'air de **Dakar, Thiès et Saint-Louis**, calcule des indicateurs sanitaires (indice de chaleur, PM2.5, PM10) et historise le tout dans un entrepôt analytique léger interrogeable en SQL.

- Source : [Open-Meteo](https://open-meteo.com/) (gratuit, sans clé API)
- Transformation : [Polars](https://pola.rs/)
- Stockage : Parquet partitionné par date + [DuckDB](https://duckdb.org/)
- Automatisation : GitHub Actions (exécution chaque jour à 06:00 UTC)
- Conteneurisation : Docker

## Architecture

```mermaid
flowchart LR
    A[Open-Meteo<br/>Météo + Air] -->|extract.py<br/>httpx, retries, validation| B[JSON bruts<br/>optionnel]
    B -->|transform.py<br/>Polars| C[DataFrame<br/>1 ligne / ville / jour]
    C -->|load.py| D[(Parquet<br/>date=YYYY-MM-DD)]
    D -->|upsert idempotent| E[(DuckDB<br/>weather.duckdb)]
```

Chaque jour, le pipeline traite la **journée J-1 complète** (24 points horaires par ville), afin de ne manipuler que des journées terminées et stables : 6 appels API par exécution (une par ville et par API).

## Indicateurs calculés

Une ligne par couple `(city, date)` :

| Colonne | Description |
|---|---|
| `temp_mean_c`, `temp_max_c`, `temp_min_c` | Température moyenne, max, min |
| `humidity_mean_pct` | Humidité relative moyenne |
| `heat_index_max_c` | Indice de chaleur max (régression de Rothfusz, NOAA) |
| `precip_total_mm` | Cumul de précipitations |
| `wind_max_kmh` | Vent maximal |
| `pm25_mean`, `pm25_max`, `pm10_mean`, `pm10_max` | Statistiques de particules fines (µg/m³) |
| `pm25_alert`, `pm10_alert`, `heat_alert` | Niveaux d'alerte (voir ci-dessous) |
| `complete_hours` | Nombre d'heures complètes sur 24 |
| `quality_flag` | `OK`, `PARTIAL` (données manquantes) ou `SUSPECT` (valeurs hors bornes) |
| `ingested_at` | Horodatage UTC de l'ingestion |

### Niveaux d'alerte

Les seuils de pollution s'appuient sur les lignes directrices OMS 2021 (moyenne sur 24 h). La limite haute de chaque niveau est incluse. Tous les seuils sont modifiables dans `src/config.py`.

| Niveau | PM2.5 (µg/m³) | PM10 (µg/m³) |
|---|---|---|
| `NORMAL` | ≤ 15 | ≤ 45 |
| `ELEVE` | 15 – 35 | 45 – 100 |
| `TRES_ELEVE` | 35 – 55 | 100 – 150 |
| `DANGEREUX` | > 55 | > 150 |

Chaleur (indice de chaleur max) : `NORMAL` < 32 °C · `VIGILANCE` 32–39 °C · `DANGER` 39–45 °C · `EXTREME` > 45 °C.

## Installation

Prérequis : Python 3.12 ou plus.

```bash
git clone <url-du-depot>
cd dakar-weather-etl

python -m venv .venv
# Windows (PowerShell) : .\.venv\Scripts\Activate.ps1
# Linux / macOS        : source .venv/bin/activate

pip install -r requirements-dev.txt
```

## Utilisation

```bash
# Journée J-1, les 3 villes
python -m src.main

# Rejouer une date précise (backfill)
python -m src.main --date 2026-12-10

# Une seule ville, sans DuckDB, en conservant les JSON bruts
python -m src.main --cities Dakar --skip-duckdb --save-raw
```

| Option | Rôle |
|---|---|
| `--date YYYY-MM-DD` | Date à traiter (défaut : J-1) |
| `--cities` | Sous-ensemble de villes |
| `--skip-duckdb` | Écrit uniquement le Parquet |
| `--save-raw` | Conserve les réponses JSON dans `data/raw/` |

Code de sortie : `0` si tout est OK, `1` si au moins une ville a échoué (les villes réussies sont quand même chargées).

### Idempotence

La clé métier est `(city, date)`. Relancer le pipeline pour la même date **remplace** les lignes existantes de ces villes et conserve celles des autres : jamais de doublon. Les partitions Parquet sont la source de vérité, DuckDB est alimenté par un `INSERT OR REPLACE` dans une transaction unique.

### Avec Docker

```bash
docker build -t dakar-weather-etl .

# Linux / macOS
docker run --rm -v "$(pwd)/data:/app/data" dakar-weather-etl --date 2026-12-10

# Windows (PowerShell)
docker run --rm -v "${PWD}/data:/app/data" dakar-weather-etl --date 2026-12-10
```

Les données sont écrites dans le volume monté sur `/app/data`.

## Interroger les données

### En SQL avec DuckDB

```bash
duckdb data/warehouse/weather.duckdb
```

Ou depuis Python :

```python
import duckdb

con = duckdb.connect("data/warehouse/weather.duckdb", read_only=True)
print(con.sql("SELECT * FROM v_latest_alerts").pl())
```

Exemples de requêtes :

```sql
-- Alertes du dernier jour disponible (vue fournie)
SELECT city, date, heat_alert, pm25_alert, pm10_alert
FROM v_latest_alerts;

-- Les 7 derniers jours à Dakar
SELECT date, temp_max_c, heat_index_max_c, pm25_mean, pm10_mean
FROM daily_indicators
WHERE city = 'Dakar'
ORDER BY date DESC
LIMIT 7;

-- Nombre de jours de pollution aux PM10 supérieure à la normale, par ville
SELECT city, count(*) AS jours_pm10_eleves
FROM daily_indicators
WHERE pm10_alert <> 'NORMAL'
GROUP BY city
ORDER BY jours_pm10_eleves DESC;

-- Moyenne mensuelle des PM2.5 par ville
SELECT city, date_trunc('month', date) AS mois, round(avg(pm25_mean), 1) AS pm25_moyen
FROM daily_indicators
GROUP BY city, mois
ORDER BY mois, city;

-- Jours de chaleur dangereuse (indice de chaleur >= 39 °C)
SELECT city, date, heat_index_max_c, heat_alert
FROM daily_indicators
WHERE heat_alert IN ('DANGER', 'EXTREME')
ORDER BY heat_index_max_c DESC;

-- Fiabilité des données
SELECT quality_flag, count(*) AS nb_lignes
FROM daily_indicators
GROUP BY quality_flag;
```

### Directement sur les fichiers Parquet

```sql
SELECT city, date, pm25_mean
FROM read_parquet('data/processed/*/part-0.parquet', hive_partitioning = true)
WHERE city = 'Saint-Louis'
ORDER BY date;
```

## Automatisation (GitHub Actions)

Le workflow `.github/workflows/daily_etl.yml` :

- **À chaque push sur `main` et chaque pull request** : lint (`ruff`) et tests (`pytest`, couverture ≥ 80 %).
- **Chaque jour à 06:00 UTC** : exécution de l'ETL sur la journée J-1, une fois les tests passés.
- **Manuellement** (`workflow_dispatch`) : rejeu d'une date précise via le paramètre `date`.

Les données ne sont **pas** versionnées sur `main` : elles sont commitées par le bot GitHub Actions sur la branche dédiée **`data`** (dossiers `processed/` et `warehouse/`), pour ne pas polluer l'historique du code. Pour les récupérer :

```bash
git clone --branch data --single-branch <url-du-depot> dakar-weather-data
duckdb dakar-weather-data/warehouse/weather.duckdb
```

Un groupe de concurrence empêche deux exécutions simultanées. Si une ville échoue, les autres sont quand même enregistrées et le job est marqué en échec pour être visible.

## Tests et qualité

```bash
ruff check .
pytest --cov=src --cov-report=term-missing
```

- Aucun appel réseau dans les tests : le transport HTTP est simulé.
- DuckDB et Parquet sont testés dans des dossiers temporaires.
- Cas couverts : indice de chaleur sur valeurs de référence, seuils d'alerte aux limites, données manquantes ou hors bornes, journée incomplète, idempotence du chargement.

## Structure du projet

```
dakar-weather-etl/
├── .github/workflows/daily_etl.yml   # CI + exécution quotidienne
├── src/
│   ├── config.py      # villes, URLs, seuils, bornes, chemins
│   ├── extract.py     # appels API, retries, validation
│   ├── transform.py   # nettoyage, indicateurs, alertes (fonctions pures)
│   ├── load.py        # Parquet + DuckDB, upsert idempotent
│   └── main.py        # orchestration et CLI
├── tests/
├── data/              # raw/ · processed/ · warehouse/ (non versionné)
├── Dockerfile
├── requirements.txt · requirements-dev.txt
└── pytest.ini · ruff.toml
```

## Ajouter une ville

Ajouter une entrée (nom, latitude, longitude) dans `src/config.py` : aucune autre modification n'est nécessaire.

## Pistes d'évolution

Backfill historique via l'API archive d'Open-Meteo, tableau de bord (Streamlit ou Evidence), contrôles de qualité avancés (Great Expectations ou Pandera), notifications d'alerte (Telegram ou e-mail), modèle simple de prévision des pics de PM10.

## Licence et source des données

Données météorologiques et de qualité de l'air fournies par [Open-Meteo](https://open-meteo.com/) (licence CC BY 4.0) : attribution requise en cas de réutilisation.
