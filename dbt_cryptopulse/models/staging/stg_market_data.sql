-- stg_market_data.sql
-- Staging model: type casting, renaming, and filtering for market data.
-- Materialized as a view (lightweight, always fresh).

{{ config(materialized='view') }}

SELECT
    coin_id,
    timestamp AS snapshot_ts,
    price_usd,
    market_cap,
    total_volume AS volume_24h,
    price_change_24h_pct,
    ath_usd,
    circulating_supply,
    high_24h,
    low_24h,
    -- Compute hourly price change (requires LAG, handled in intermediate)
    price_usd AS price_current
FROM {{ source('warehouse', 'fact_market_hourly') }}
WHERE
    price_usd IS NOT NULL
    AND price_usd > 0
    AND coin_id IS NOT NULL
