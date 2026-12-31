-- mart_market_regime.sql
-- Mart model: Classify market regimes based on rolling 24h return and volatility.
--
-- Regime classifications:
--   Bull:          return > 2%  AND volatility < 5%
--   Bear:          return < -2% AND volatility < 5%
--   Volatile Bull: return > 0%  AND volatility >= 5%
--   Volatile Bear: return <= 0% AND volatility >= 5%
--   Sideways:      |return| <= 2% AND volatility < 3%

{{ config(
    materialized='table',
    description='Market regime classification per coin per hour'
) }}

WITH hourly_prices AS (
    SELECT
        coin_id,
        snapshot_ts AS timestamp,
        price_usd,
        -- Hourly return: price change from 1 hour ago
        (price_usd - LAG(price_usd, 1) OVER w)
            / NULLIF(LAG(price_usd, 1) OVER w, 0) * 100.0 AS return_1h_pct
    FROM {{ ref('stg_market_data') }}
    WINDOW w AS (PARTITION BY coin_id ORDER BY snapshot_ts)
),

rolling_metrics AS (
    SELECT
        coin_id,
        timestamp,
        price_usd,
        return_1h_pct,
        -- 24h rolling return: price change over last 24 data points
        (price_usd - LAG(price_usd, 24) OVER w)
            / NULLIF(LAG(price_usd, 24) OVER w, 0) * 100.0 AS return_24h,
        -- 24h rolling volatility: stddev of hourly returns over last 24 hours
        STDDEV(return_1h_pct) OVER (
            PARTITION BY coin_id
            ORDER BY timestamp
            ROWS BETWEEN 23 PRECEDING AND CURRENT ROW
        ) AS volatility_24h
    FROM hourly_prices
    WINDOW w AS (PARTITION BY coin_id ORDER BY timestamp)
)

SELECT
    coin_id,
    timestamp,
    price_usd,
    ROUND(return_24h::numeric, 4) AS return_24h,
    ROUND(volatility_24h::numeric, 4) AS volatility_24h,
    CASE
        WHEN return_24h > 2 AND COALESCE(volatility_24h, 0) < 5
            THEN 'Bull'
        WHEN return_24h < -2 AND COALESCE(volatility_24h, 0) < 5
            THEN 'Bear'
        WHEN return_24h > 0 AND COALESCE(volatility_24h, 0) >= 5
            THEN 'Volatile Bull'
        WHEN return_24h <= 0 AND COALESCE(volatility_24h, 0) >= 5
            THEN 'Volatile Bear'
        WHEN ABS(COALESCE(return_24h, 0)) <= 2 AND COALESCE(volatility_24h, 0) < 3
            THEN 'Sideways'
        ELSE 'Sideways'
    END AS regime
FROM rolling_metrics
WHERE
    return_24h IS NOT NULL
    AND volatility_24h IS NOT NULL
