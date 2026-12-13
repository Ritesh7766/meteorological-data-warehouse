CREATE TABLE IF NOT EXISTS IDENTIFIER(:target_table) (
    pipeline_name STRING NOT NULL,
    last_processed_at TIMESTAMP NOT NULL
)
USING DELTA;

MERGE INTO IDENTIFIER(:target_table) AS t
USING (
    SELECT
        'silver_forecast_errors' AS pipeline_name,
        TIMESTAMP '1970-01-01 00:00:00' AS last_processed_at
) AS s
    ON t.pipeline_name = s.pipeline_name

WHEN NOT MATCHED THEN INSERT (
    pipeline_name,
    last_processed_at
)
VALUES (
    s.pipeline_name,
    s.last_processed_at
);
