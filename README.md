# Meteorological Data Warehouse

[![CI/CD](https://github.com/Ritesh7766/open-meteo-etl-pipeline/actions/workflows/ci-cd.yml/badge.svg)](https://github.com/Ritesh7766/open-meteo-etl-pipeline/actions/workflows/ci-cd.yml)
![Python](https://img.shields.io/badge/python-3.12-blue?logo=python&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-Lakehouse-FF3621?logo=databricks&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-ETL-blue)
![mypy](https://img.shields.io/badge/mypy-strict-blue)
[![Live Dashboard](https://img.shields.io/badge/Live_Dashboard-Explore-6366F1?logo=plotly&logoColor=white)](https://ritesh7766.github.io/open-meteo-dashboard/)

An event-driven meteorological data warehouse built on Databricks using the Open-Meteo API. Collects 7-day hourly forecasts, preserves historical forecast revisions, maps cities to weather model grids, and delivers daily and weekly weather analytics, city rankings, and forecast error analysis.

**Stack:** Python · PySpark · SQL · Delta Lake · Unity Catalog · Databricks Asset Bundles · H3

## Pipeline

![Animated pipeline architecture](docs/pipeline.svg)

The main ETL runs daily at midnight UTC and whenever the city dimension changes. Forecast error processing runs independently whenever validated hourly forecasts are updated.

## Tables and Load Strategies

| Table | Load strategy | Purpose |
|---|---|---|
| **Reference** | | |
| `dim_city` | Incremental MERGE (Auto Loader) | Geocodes cities from incoming Parquet files. |
| `dim_weather_code` | Static MERGE | Maps WMO weather codes to descriptions and severity. |
| `etl_watermarks` | Initialize + UPDATE | Tracks forecast error processing progress. |
| **Bronze** | | |
| `bronze_hourly_forecast` | Full fetch + append | Stores every 7-day hourly forecast snapshot. |
| **Silver** | | |
| `silver_hourly_forecast` | Incremental append | Validates forecasts and preserves revision history. |
| `silver_hourly_forecast_rejects` | Incremental append | Quarantines invalid forecast records. |
| `silver_city_grid_map` | Incremental MERGE (CDF) | Maps cities to nearest forecast grid points using H3. |
| `silver_city_forecast_enriched` | Incremental append (watermark) | Adds city details, local time, hazards and rolling weather metrics. |
| `silver_city_forecast_latest` | View | Exposes the latest forecast snapshot per city. |
| `silver_forecast_errors` | Incremental MERGE (watermark) | Compares earlier forecasts with the first available post-target forecast. |
| **Gold** | | |
| `gold_city_daily` | Full refresh | Daily city weather, comfort and hazard metrics. |
| `gold_city_weekly` | Full refresh | Weekly summaries and temperature trends. |
| `gold_city_daily_ranking` | Full refresh | Ranks cities by daily weather and travel comfort. |
| `gold_city_weekly_ranking` | Full refresh | Ranks cities across the forecast week. |

Gold tables use atomic `CREATE OR REPLACE TABLE` rather than separate truncate and insert operations.

Forecast errors use a later forecast as a reference, not measured weather observations.

## Engineering Highlights

- Concurrent API ingestion with batching, retries and Pydantic response validation.
- Checkpointed streaming, Change Data Feed (CDF), and watermark-based incremental processing.
- H3 spatial indexing for city-to-grid matching.
- Incremental temporal self-joins for forecast error analysis.
- Event-driven orchestration with isolated development and production catalogs.

## Testing & CI/CD

- Pytest unit tests for the Open-Meteo API client using mocked HTTP responses.
- Pre-commit checks for formatting, linting, type checking and SQL validation.
- Runtime data validation and quarantine of invalid forecast records.
- Automated Databricks deployments through GitHub Actions.

| GitHub event | Checks | Deployment |
|---|---|---|
| Pull request to `main` | Lint + unit tests | Development |
| Push or merge to `main` | Lint + unit tests | Production |

Run unit tests locally:

```bash
python -m pytest tests/ -v
```

## Deploy

```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run -t dev open_meteo_dim_weather_code
databricks bundle run -t dev open_meteo_etl_watermarks
```

Upload a Parquet file with `name` and `country_code` columns to the configured city landing volume to trigger ingestion.

For a manual forecast refresh:

```bash
databricks bundle run -t dev meteo_weather_forecast_etl
```

Use `-t prod` for production. Initialize reference tables before enabling dependent triggers.
