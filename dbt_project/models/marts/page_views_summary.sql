{{ config(materialized='table') }}

SELECT
    event_date,
    url,
    COUNT(*) AS views,
    COUNT(DISTINCT user_id) AS unique_visitors
FROM {{ ref('stg_clickstream') }}
WHERE event_type = 'page_view'
GROUP BY event_date, url
ORDER BY event_date DESC, views DESC
