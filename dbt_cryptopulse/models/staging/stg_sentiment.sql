-- stg_sentiment.sql
-- Staging model for sentiment data.
-- Validates score ranges and filters invalid records.

{{ config(materialized='view') }}

SELECT
    coin_id,
    window_start,
    avg_sentiment,
    article_count,
    google_news_count,
    dominant_source,
    (article_count + google_news_count) AS total_source_count
FROM {{ source('warehouse', 'fact_sentiment') }}
WHERE
    avg_sentiment BETWEEN -1 AND 1
    AND coin_id IS NOT NULL
