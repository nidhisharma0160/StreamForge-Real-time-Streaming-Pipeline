{{ config(materialized='table') }}

SELECT
    event_date,
    COUNT(DISTINCT user_id) AS dau,
    COUNT(*) AS total_events
FROM {{ ref('stg_clickstream') }}
GROUP BY event_date
ORDER BY event_date
