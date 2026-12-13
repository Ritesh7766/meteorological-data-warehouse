-- =============================================================================
-- silver_forecast_errors
-- =============================================================================
--
-- Purpose:
--   Evaluate historical weather forecasts against the earliest available
--   forecast snapshot fetched at or after the target forecast timestamp.
--
-- Grain:
--   One row per forecast grid location, forecast timestamp and historical
--   forecast snapshot.
--
-- Logical key:
--   (latitude, longitude, forecast_time, fetched_at)
--
-- Parameters:
--   source_table    : Silver hourly forecast table.
--   target_table    : Silver forecast errors destination table.
--   watermark_table : ETL watermark control table.
--
-- Incremental strategy:
--   1. Capture lower and upper processing watermarks.
--   2. Identify forecast targets affected by newly ingested records.
--   3. Resolve the earliest qualifying reference for each affected target.
--   4. Compare historical forecasts against their resolved references.
--   5. Insert new error records or update existing records when an earlier
--      reference becomes available.
--   6. Advance the watermark after successful persistence.
--
-- Error metrics:
--   Signed, absolute and squared errors for temperature, apparent
--   temperature, precipitation and wind speed, along with weather
--   classification agreement.
--
-- Idempotency:
--   Existing records are updated only when an earlier reference is found.
--   Reprocessing the same batch does not introduce duplicate records,
--   provided the source logical key is unique.
--
-- Assumptions and limitations:
--   - Source forecast snapshots are immutable.
--   - Source records are unique at the defined logical grain.
--   - Newly ingested records have fetched_at values greater than the
--     previously committed watermark.
--   - Concurrent executions of this pipeline are prevented.
--   - Reference forecasts are proxies for observed weather conditions,
--     not actual meteorological observations.
--   - Forecast targets without qualifying references are excluded.
--
-- =============================================================================


-- =============================================================================
-- 1. Capture incremental processing boundaries
-- =============================================================================
-- lower_bound represents the last successfully processed source timestamp.
-- upper_bound represents the latest source timestamp at the start of this run.
--
-- Capturing a fixed upper bound prevents the watermark from advancing beyond
-- the records considered during the current execution.
--
-- The watermark row must already exist in the watermark control table.
-- =============================================================================

DECLARE OR REPLACE VARIABLE lower_bound TIMESTAMP;
DECLARE OR REPLACE VARIABLE upper_bound TIMESTAMP;

SET VARIABLE lower_bound = (
    SELECT last_processed_at
    FROM IDENTIFIER(:watermark_table)
    WHERE pipeline_name = 'silver_forecast_errors'
);

SET VARIABLE upper_bound = (
    SELECT COALESCE(MAX(fetched_at), session.lower_bound)  -- noqa: RF01
    FROM IDENTIFIER(:source_table)
);


-- =============================================================================
-- 2. Identify affected forecast targets
-- =============================================================================
-- Identify distinct grid locations and forecast timestamps associated with
-- records ingested within the current watermark interval.
--
-- Grain:
--   One row per (latitude, longitude, forecast_time).
--
-- fetched_at is deliberately excluded from the output because a forecast
-- target may have multiple historical forecast revisions.
--
-- Watermark interval:
--   (lower_bound, upper_bound]
-- =============================================================================

CREATE OR REPLACE TEMP VIEW affected_targets AS
SELECT DISTINCT
    latitude,
    longitude,
    forecast_time
FROM IDENTIFIER(:source_table)
WHERE
    fetched_at > session.lower_bound  -- noqa: RF01
    AND fetched_at <= session.upper_bound;  -- noqa: RF01


-- =============================================================================
-- 3. Resolve reference forecasts
-- =============================================================================
-- For each affected forecast target, identify the earliest forecast snapshot
-- fetched at or after its target timestamp.
--
-- Reference eligibility:
--   - Fetched at or after forecast_time.
--   - Fetched no more than seven days after forecast_time.
--   - Fetched within the captured upper processing boundary.
--
-- ROW_NUMBER ensures that only the earliest qualifying reference is retained
-- for each grid location and forecast timestamp.
--
-- Grain:
--   At most one row per (latitude, longitude, forecast_time).
--
-- Historical source records are intentionally included so that reference
-- selection considers all eligible snapshots, not just the current batch.
-- =============================================================================

CREATE OR REPLACE TEMP VIEW forecast_references AS
SELECT
    s.latitude,
    s.longitude,
    s.forecast_time,
    s.fetched_at,
    s.temperature_2m,
    s.apparent_temperature,
    s.precipitation,
    s.wind_speed_10m,
    s.weather_code

FROM IDENTIFIER(:source_table) AS s

INNER JOIN affected_targets AS t
    ON
        s.latitude = t.latitude
        AND s.longitude = t.longitude
        AND s.forecast_time = t.forecast_time

WHERE
    s.fetched_at >= s.forecast_time
    AND s.fetched_at <= s.forecast_time + INTERVAL 7 DAYS
    AND s.fetched_at <= session.upper_bound  -- noqa: RF01

QUALIFY ROW_NUMBER() OVER (
    PARTITION BY
        s.latitude,
        s.longitude,
        s.forecast_time
    ORDER BY s.fetched_at
) = 1;


-- =============================================================================
-- 4. Compute historical forecast errors
-- =============================================================================
-- Join each resolved reference against all historical predictions for the
-- same grid location and forecast timestamp.
--
-- Only predictions fetched strictly before forecast_time are evaluated.
--
-- Error conventions:
--   Signed error   = forecast - reference
--   Absolute error = ABS(forecast - reference)
--   Squared error  = POWER(forecast - reference, 2)
--
-- Positive signed errors indicate overprediction.
-- Negative signed errors indicate underprediction.
--
-- Lead hours represent the number of complete hours between the historical
-- forecast retrieval timestamp and its target timestamp.
--
-- Squared errors are retained to support downstream MSE and RMSE aggregation.
--
-- Grain:
--   One row per (latitude, longitude, forecast_time, fetched_at),
--   assuming source uniqueness.
-- =============================================================================

CREATE OR REPLACE TEMP VIEW computed_errors AS
SELECT  -- noqa: ST06
    f.latitude,
    f.longitude,
    f.forecast_time,
    f.fetched_at,

    a.fetched_at AS reference_fetched_at,

    TIMESTAMPDIFF(
        HOUR, f.fetched_at, f.forecast_time
    ) AS lead_hours,

    -- Temperature
    f.temperature_2m AS forecast_temp,
    a.temperature_2m AS reference_temp,

    f.temperature_2m - a.temperature_2m
        AS temp_error,

    ABS(f.temperature_2m - a.temperature_2m)
        AS temp_abs_error,

    POWER(f.temperature_2m - a.temperature_2m, 2)
        AS temp_sq_error,

    -- Apparent temperature
    f.apparent_temperature AS forecast_apparent_temp,
    a.apparent_temperature AS reference_apparent_temp,

    f.apparent_temperature - a.apparent_temperature
        AS apparent_temp_error,

    ABS(f.apparent_temperature - a.apparent_temperature)
        AS apparent_temp_abs_error,

    POWER(f.apparent_temperature - a.apparent_temperature, 2)
        AS apparent_temp_sq_error,

    -- Precipitation
    f.precipitation AS forecast_precip,
    a.precipitation AS reference_precip,

    f.precipitation - a.precipitation
        AS precip_error,

    ABS(f.precipitation - a.precipitation)
        AS precip_abs_error,

    POWER(f.precipitation - a.precipitation, 2)
        AS precip_sq_error,

    -- Wind speed
    f.wind_speed_10m AS forecast_wind,
    a.wind_speed_10m AS reference_wind,

    f.wind_speed_10m - a.wind_speed_10m
        AS wind_error,

    ABS(f.wind_speed_10m - a.wind_speed_10m)
        AS wind_abs_error,

    POWER(f.wind_speed_10m - a.wind_speed_10m, 2)
        AS wind_sq_error,

    -- Weather classification agreement
    f.weather_code AS forecast_weather_code,
    a.weather_code AS reference_weather_code,

    f.weather_code = a.weather_code
        AS weather_code_match,

    -- ETL processing metadata
    CURRENT_TIMESTAMP() AS processed_at

FROM IDENTIFIER(:source_table) AS f

INNER JOIN forecast_references AS a
    ON
        f.latitude = a.latitude
        AND f.longitude = a.longitude
        AND f.forecast_time = a.forecast_time

WHERE
    f.fetched_at < f.forecast_time
    AND f.fetched_at <= session.upper_bound; -- noqa: RF01


-- =============================================================================
-- 5. Initialize destination table
-- =============================================================================
-- Create the destination Delta table if it does not already exist.
--
-- Infer column names and data types directly from computed_errors.
-- WHERE FALSE prevents the initial CREATE TABLE statement from inserting
-- records, leaving data persistence entirely to the subsequent MERGE.
--
-- Liquid clustering:
--   Organize records by forecast_time, latitude and longitude to improve
--   physical data locality and file-level data skipping for temporal and
--   geographical access patterns.
-- =============================================================================

CREATE TABLE IF NOT EXISTS IDENTIFIER(:target_table)
USING DELTA

CLUSTER BY (forecast_time, latitude, longitude)

AS

SELECT *  -- noqa: AM04
FROM computed_errors

WHERE FALSE;


-- =============================================================================
-- 6. Persist forecast errors
-- =============================================================================
-- Perform an incremental, idempotent upsert using the composite logical key.
--
-- Merge behavior:
--   MATCHED + earlier reference:
--       Replace the existing error record with the newly computed record.
--
--   MATCHED + identical or later reference:
--       Preserve the existing record.
--
--   NOT MATCHED:
--       Insert a new forecast error record.
--
-- This allows affected historical forecasts to be reconsidered without
-- rebuilding the entire destination table.
--
-- Safe reprocessing requires unique source and destination logical keys.
-- =============================================================================

MERGE INTO IDENTIFIER(:target_table) AS t
USING computed_errors AS s

    ON
        t.latitude = s.latitude
        AND t.longitude = s.longitude
        AND t.forecast_time = s.forecast_time
        AND t.fetched_at = s.fetched_at

WHEN MATCHED
AND s.reference_fetched_at < t.reference_fetched_at
THEN UPDATE SET *

WHEN NOT MATCHED
THEN INSERT *;


-- =============================================================================
-- 7. Commit processing watermark
-- =============================================================================
-- Advance the pipeline watermark only after the destination MERGE succeeds.
--
-- Use the captured upper_bound rather than CURRENT_TIMESTAMP() to avoid
-- marking records outside the current processing boundary as processed.
--
-- Failure recovery:
--   If the MERGE fails, the watermark remains unchanged.
--   If the MERGE succeeds but the watermark update fails, the next run
--   reprocesses the same interval using the idempotent MERGE.
--
-- The MERGE and watermark UPDATE are separate transactions. Recovery relies
-- on idempotent processing rather than cross-table transactional atomicity.
-- =============================================================================

UPDATE IDENTIFIER(:watermark_table)
SET last_processed_at = session.upper_bound  -- noqa: RF01
WHERE pipeline_name = 'silver_forecast_errors';
