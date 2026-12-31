-- int_sentiment_agg.sql
-- Intermediate model: Aggregate sentiment scores with source weighting.
-- Groups sentiment by coin and 6-hour window.

{{ config(
    materialized='incremental',
    unique_key="coin_id || '-' || window_6h",
    on_schema_change='sync_all_columns'
) }}

SELECT
    coin_id,
    date_trunc('hour', window_start) -
        (EXTRACT(HOUR FROM window_start)::int % 6) * INTERVAL '1 hour' AS window_6h,
    AVG(avg_sentiment) AS avg_sentiment_6h,
    SUM(article_count) AS total_articles,
    SUM(google_news_count) AS total_google_news,
    SUM(article_count + google_news_count) AS total_sources,
    -- Weighted sentiment: NewsAPI articles count 2x, Google News 1.5x
    CASE
        WHEN SUM(article_count * 2 + google_news_count * 1.5) > 0
        THEN SUM(avg_sentiment * (article_count * 2 + google_news_count * 1.5))
             / SUM(article_count * 2 + google_news_count * 1.5)
        ELSE 0
    END AS weighted_sentiment,
    MODE() WITHIN GROUP (ORDER BY dominant_source) AS dominant_source
FROM {{ ref('stg_sentiment') }}
{% if is_incremental() %}
WHERE window_start > (SELECT COALESCE(MAX(window_6h), '1970-01-01'::timestamp) FROM {{ this }})
{% endif %}
GROUP BY coin_id, window_6h
