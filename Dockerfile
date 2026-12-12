# Image légère pour exécuter le pipeline ETL.
# Build :  docker build -t dakar-weather-etl .
# Run   :  docker run --rm -v "${PWD}/data:/app/data" dakar-weather-etl --date 2026-12-10
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONUTF8=1

WORKDIR /app

# Dépendances d'exécution uniquement (pas pytest ni ruff).
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY src ./src

# Utilisateur non-root ; les données vivent dans un volume monté sur /app/data.
RUN useradd --create-home --uid 1000 etl \
    && mkdir -p /app/data \
    && chown -R etl:etl /app
USER etl
VOLUME ["/app/data"]

ENTRYPOINT ["python", "-m", "src.main"]
