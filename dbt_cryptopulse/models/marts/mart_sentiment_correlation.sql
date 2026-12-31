-- mart_sentiment_correlation.sql
-- Mart model: Compute rolling 7-day Pearson correlation between
-- sentiment score and price change per coin.
--
-- Flags coins where |correlation| > 0.6 as "sentiment-driven".
-- Also computes sentiment lead/lag at 6h, 12h, and 24h offsets.

{{ config(
    materialized='table',
    description='7-day sentiment-price correlation per coin'
) }}

WITH price_changes AS (
    SELECT
        coin_id,
        snapshot_ts AS timestamp,
        price_usd,
        -- 6-hour price change percentage
        (price_usd - LAG(price_usd, 6) OVER w)
            / NULLIF(LAG(price_usd, 6) OVER w, 0) * 100.0 AS price_change_6h
    FROM {{ ref('stg_market_data') }}
    WINDOW w AS (PARTITION BY coin_id ORDER BY snapshot_ts)
),

sentiment_aligned AS (
    -- Join sentiment to the nearest hourly price data point
    SELECT
        p.coin_id,
        p.timestamp,
        p.price_change_6h,
        s.weighted_sentiment AS sentiment_score,
        -- Lagged sentiment: sentiment from 6h, 12h, 24h ago
        LAG(s.weighted_sentiment, 1) OVER ws AS sentiment_lag_6h,
        LAG(s.weighted_sentiment, 2) OVER ws AS sentiment_lag_12h,
        LAG(s.weighted_sentiment, 4) OVER ws AS sentiment_lag_24h
    FROM price_changes p
    LEFT JOIN {{ ref('int_sentiment_agg') }} s
        ON p.coin_id = s.coin_id
        AND s.window_6h = date_trunc('hour', p.timestamp) -
            (EXTRACT(HOUR FROM p.timestamp)::int % 6) * INTERVAL '1 hour'
    WINDOW ws AS (PARTITION BY s.coin_id ORDER BY s.window_6h)
),

correlations AS (
    SELECT
        coin_id,
        MAX(timestamp) AS computed_at,
        -- 7-day rolling correlation: sentiment vs concurrent price change
        CORR(sentiment_score, price_change_6h) AS correlation_7d,
        -- Lead/lag correlations: does past sentiment predict future price?
        CORR(sentiment_lag_6h, price_change_6h) AS sentiment_lead_6h,
        CORR(sentiment_lag_12h, price_change_6h) AS sentiment_lead_12h,
        CORR(sentiment_lag_24h, price_change_6h) AS sentiment_lead_24h,
        COUNT(*) AS data_points
    FROM sentiment_aligned
    WHERE
        timestamp >= NOW() - INTERVAL '7 days'
        AND sentiment_score IS NOT NULL
        AND price_change_6h IS NOT NULL
    GROUP BY coin_id
    HAVING COUNT(*) >= 5  -- Minimum data points for meaningful correlation
)

SELECT
    coin_id,
    computed_at,
    ROUND(correlation_7d::numeric, 6) AS correlation_7d,
    ABS(COALESCE(correlation_7d, 0)) > 0.6 AS is_sentiment_driven,
    ROUND(sentiment_lead_6h::numeric, 6) AS sentiment_lead_6h,
    ROUND(sentiment_lead_12h::numeric, 6) AS sentiment_lead_12h,
    ROUND(sentiment_lead_24h::numeric, 6) AS sentiment_lead_24h
FROM correlations
