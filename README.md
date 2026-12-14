# Meteorological Data Warehouse

[![CI/CD](https://github.com/Ritesh7766/open-meteo-etl-pipeline/actions/workflows/ci-cd.yml/badge.svg)](https://github.com/Ritesh7766/open-meteo-etl-pipeline/actions/workflows/ci-cd.yml)
![Python](https://img.shields.io/badge/python-3.12-blue?logo=python&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-Lakehouse-FF3621?logo=databricks&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-ETL-blue)
![mypy](https://img.shields.io/badge/mypy-strict-blue)
[![Live Dashboard](https://img.shields.io/badge/Live_Dashboard-Explore-6366F1?logo=plotly&logoColor=white)](https://ritesh7766.github.io/open-meteo-dashboard/)

An automated data warehouse that transforms raw weather forecasts into city-level weather analytics using Databricks and the Open-Meteo API.

The pipeline collects 7-day hourly forecasts, tracks how predictions change over time, and produces daily and weekly weather summaries, travel comfort rankings, and weather hazard metrics.

**[Explore the Live Dashboard](https://ritesh7766.github.io/open-meteo-dashboard/)**

## How It Works

![High-level weather pipeline architecture](docs/architecture.svg)

| Layer | Responsibility |
|---|---|
| Bronze | Collect and preserve raw forecast snapshots. |
| Silver | Validate data, map forecasts to cities, and enrich weather records. |
| Gold | Produce daily and weekly weather metrics and city rankings. |

The pipeline runs daily at midnight UTC and automatically refreshes when the city dimension changes.

## Tech Stack

![Python](https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![SQL](https://img.shields.io/badge/SQL-4479A1?style=for-the-badge)
![Databricks](https://img.shields.io/badge/Databricks-FF3621?style=for-the-badge&logo=databricks&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-003366?style=for-the-badge)
![Unity Catalog](https://img.shields.io/badge/Unity%20Catalog-FF3621?style=for-the-badge&logo=databricks&logoColor=white)
![H3](https://img.shields.io/badge/H3-333333?style=for-the-badge)
![Databricks Asset Bundles](https://img.shields.io/badge/Databricks%20Asset%20Bundles-FF3621?style=for-the-badge&logo=databricks&logoColor=white)
![GitHub Actions](https://img.shields.io/badge/GitHub%20Actions-2088FF?style=for-the-badge&logo=githubactions&logoColor=white)

## Engineering Highlights

- **Resilient ingestion:** Concurrent API requests with batching, retries and Pydantic validation.
- **Incremental processing:** Checkpointed streaming, Change Data Feed (CDF), and watermarks.
- **Data quality:** Invalid records are quarantined.
- **Geospatial enrichment:** H3 spatial indexing maps cities to nearby weather model grid points.
- **Forecast versioning:** Historical snapshots enable temporal comparisons between forecast revisions.
- **Event-driven orchestration:** City dimension changes trigger forecast processing.
- **Atomic refreshes:** Gold tables use atomic `CREATE OR REPLACE TABLE` operations.

## Testing & CI/CD

- Pytest unit tests with mocked HTTP responses.
- Pre-commit formatting, linting, strict type checking and SQL validation.
- Runtime data validation and invalid-record quarantine.
- Automated deployments with isolated development and production catalogs.

| GitHub event | Checks | Deployment |
|---|---|---|
| Pull request to `main` | Lint + unit tests | Development |
| Push or merge to `main` | Lint + unit tests | Production |

```bash
python -m pytest tests/ -v
```

## Getting Started

```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run -t dev open_meteo_dim_weather_code
databricks bundle run -t dev open_meteo_etl_watermarks
```

Upload a Parquet file containing `name` and `country_code` columns to the configured city landing volume to trigger ingestion.

For a manual forecast refresh:

```bash
databricks bundle run -t dev meteo_weather_forecast_etl
```

Use `-t prod` for production. Initialize reference tables before enabling dependent triggers.

## Technical Details

<details>
<summary>Data models and load strategies</summary>

| Table | Load strategy | Purpose |
|---|---|---|
| **Reference** | | |
| `dim_city` | Incremental MERGE (Auto Loader) | Geocodes cities from incoming Parquet files. |
| `dim_weather_code` | Static MERGE | WMO weather code descriptions and severity. |
| `etl_watermarks` | Initialize + UPDATE | Forecast error processing progress. |
| **Bronze** | | |
| `bronze_hourly_forecast` | Full fetch + append | Historical 7-day hourly forecast snapshots. |
| **Silver** | | |
| `silver_hourly_forecast` | Incremental append | Validated forecast history. |
| `silver_hourly_forecast_rejects` | Incremental append | Invalid forecast records. |
| `silver_city_grid_map` | Incremental MERGE (CDF) | City-to-grid mapping using H3. |
| `silver_city_forecast_enriched` | Incremental append (watermark) | City details, local time, hazards and rolling metrics. |
| `silver_city_forecast_latest` | View | Latest forecast snapshot per city. |
| `silver_forecast_errors` | Incremental MERGE (watermark) | Forecast revision analysis. |
| **Gold** | | |
| `gold_city_daily` | Full refresh | Daily weather, comfort and hazard metrics. |
| `gold_city_weekly` | Full refresh | Weekly summaries and temperature trends. |
| `gold_city_daily_ranking` | Full refresh | Daily city rankings. |
| `gold_city_weekly_ranking` | Full refresh | Weekly city rankings. |

</details>

<details>
<summary>Orchestration and forecast error analysis</summary>

The main ETL runs daily at midnight UTC and whenever the city dimension changes. Forecast error processing runs independently whenever validated hourly forecasts are updated.

Forecast errors compare earlier forecasts with the first available post-target forecast using incremental temporal self-joins. The reference is a later forecast, not measured weather observations.

</details>

## Detailed Pipeline Architecture

Complete implementation showing table dependencies, event triggers, load strategies and independent processing jobs.

![Detailed animated pipeline architecture](docs/pipeline.svg)

