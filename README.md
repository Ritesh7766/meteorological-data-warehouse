# Open-Meteo Weather ETL

An event-driven weather data pipeline on Databricks. Collects 7-day hourly forecasts, preserves forecast revisions, maps cities to weather model grids, and produces daily and weekly weather analytics and rankings.

**Stack:** Python · PySpark · SQL · Delta Lake · Unity Catalog · Databricks Asset Bundles · H3

## Pipeline

![Animated pipeline architecture](docs/pipeline.svg)

The main ETL runs daily at midnight UTC and whenever the city dimension changes. Forecast error processing runs independently whenever validated hourly forecasts are updated.

## Tables and load strategies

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

Gold tables use atomic `CREATE OR REPLACE TABLE` rather than separate truncate and insert operations. Forecast errors use a later forecast as a reference, not measured weather observations.

## Engineering highlights

- Concurrent API ingestion with batching, retries and response validation.
- Checkpointed streaming, Change Data Feed (CDF), and watermark-based incremental processing.
- H3 spatial indexing for city-to-grid matching.
- Event-driven orchestration and separate development/production catalogs.

## Deploy

```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run -t dev open_meteo_dim_weather_code
databricks bundle run -t dev open_meteo_etl_watermarks
```

Upload a Parquet file with `name` and `country_code` columns to the configured city landing volume to trigger ingestion. For a manual forecast refresh:

```bash
databricks bundle run -t dev meteo_weather_forecast_etl
```

Use `-t prod` for production. Initialize reference tables before enabling dependent triggers.
