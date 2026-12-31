-- mart_dashboard.sql
-- Mart model: Pre-computed dashboard view combining latest prices,
-- sentiment, regime, and anomaly counts per coin.
--
-- This is the primary data source for the Streamlit dashboard.

{{ config(
    materialized='table',
    description='Pre-computed dashboard snapshot combining price, sentiment, regime, and anomalies'
) }}

WITH latest_prices AS (
    SELECT DISTINCT ON (coin_id)
        coin_id,
        snapshot_ts,
        price_usd AS current_price,
        price_change_24h_pct AS price_change_24h,
        volume_24h,
        market_cap
    FROM {{ ref('stg_market_data') }}
    ORDER BY coin_id, snapshot_ts DESC
),

price_1h_ago AS (
    SELECT DISTINCT ON (coin_id)
        coin_id,
        price_usd AS price_1h
    FROM {{ ref('stg_market_data') }}
    WHERE snapshot_ts <= NOW() - INTERVAL '55 minutes'
    ORDER BY coin_id, snapshot_ts DESC
),

latest_sentiment AS (
    SELECT DISTINCT ON (coin_id)
        coin_id,
        weighted_sentiment AS sentiment_score
    FROM {{ ref('int_sentiment_agg') }}
    ORDER BY coin_id, window_6h DESC
),

latest_regime AS (
    SELECT DISTINCT ON (coin_id)
        coin_id,
        regime
    FROM {{ ref('mart_market_regime') }}
    ORDER BY coin_id, timestamp DESC
),

anomaly_counts AS (
    SELECT
        -- Map pair back to coin_id (e.g., BTCUSDT -> bitcoin)
        CASE
            WHEN pair LIKE 'BTC%' THEN 'bitcoin'
            WHEN pair LIKE 'ETH%' THEN 'ethereum'
            WHEN pair LIKE 'SOL%' THEN 'solana'
            WHEN pair LIKE 'BNB%' THEN 'binancecoin'
            WHEN pair LIKE 'XRP%' THEN 'ripple'
            WHEN pair LIKE 'ADA%' THEN 'cardano'
            WHEN pair LIKE 'DOGE%' THEN 'dogecoin'
            WHEN pair LIKE 'AVAX%' THEN 'avalanche-2'
            WHEN pair LIKE 'DOT%' THEN 'polkadot'
            WHEN pair LIKE 'LINK%' THEN 'chainlink'
            ELSE LOWER(REPLACE(pair, 'USDT', ''))
        END AS coin_id,
        COUNT(*) AS anomaly_count_1h
    FROM {{ source('warehouse', 'fact_volume_anomalies') }}
    WHERE detected_at >= NOW() - INTERVAL '1 hour'
    GROUP BY 1
)

SELECT
    lp.coin_id,
    NOW() AS snapshot_time,
    lp.current_price,
    CASE
        WHEN p1.price_1h IS NOT NULL AND p1.price_1h > 0
        THEN ROUND(((lp.current_price - p1.price_1h) / p1.price_1h * 100)::numeric, 4)
        ELSE NULL
    END AS price_change_1h,
    lp.price_change_24h,
    lp.volume_24h,
    lp.market_cap,
    ls.sentiment_score,
    lr.regime,
    COALESCE(ac.anomaly_count_1h, 0) AS anomaly_count_1h
FROM latest_prices lp
LEFT JOIN price_1h_ago p1 ON lp.coin_id = p1.coin_id
LEFT JOIN latest_sentiment ls ON lp.coin_id = ls.coin_id
LEFT JOIN latest_regime lr ON lp.coin_id = lr.coin_id
LEFT JOIN anomaly_counts ac ON lp.coin_id = ac.coin_id
