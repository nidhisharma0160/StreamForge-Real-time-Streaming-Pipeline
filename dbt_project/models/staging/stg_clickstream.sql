{{ config(materialized='view') }}

WITH raw_clickstream AS (
    SELECT *
    FROM iceberg_scan('s3://warehouse/bronze.db/clickstream', allow_moved_paths=true)
)

SELECT
    user_id,
    CAST(event_time AS TIMESTAMP) AS event_time,
    event_type,
    url,
    ip_address,
    user_agent,
    CAST(event_time AS DATE) AS event_date
FROM raw_clickstream
WHERE user_id IS NOT NULL
