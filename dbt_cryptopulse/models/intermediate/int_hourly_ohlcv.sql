-- int_hourly_ohlcv.sql
-- Intermediate model: Aggregate 1-minute trades into hourly OHLCV candles.
-- Used by mart models for regime classification.

{{ config(
    materialized='incremental',
    unique_key="pair || '-' || hour_start",
    on_schema_change='sync_all_columns'
) }}

WITH minute_candles AS (
    SELECT
        pair,
        date_trunc('hour', window_start) AS hour_start,
        window_start,
        open_price,
        high_price,
        low_price,
        close_price,
        volume,
        vwap,
        trade_count,
        ROW_NUMBER() OVER (
            PARTITION BY pair, date_trunc('hour', window_start)
            ORDER BY window_start ASC
        ) AS rn_asc,
        ROW_NUMBER() OVER (
            PARTITION BY pair, date_trunc('hour', window_start)
            ORDER BY window_start DESC
        ) AS rn_desc
    FROM {{ ref('stg_trades') }}
    WHERE NOT is_partial
    {% if is_incremental() %}
        AND window_start > (SELECT COALESCE(MAX(hour_start), '1970-01-01'::timestamp) FROM {{ this }})
    {% endif %}
)

SELECT
    pair,
    hour_start,
    -- Open = first minute's open
    MAX(CASE WHEN rn_asc = 1 THEN open_price END) AS open_price,
    -- High = max of all minutes
    MAX(high_price) AS high_price,
    -- Low = min of all minutes
    MIN(low_price) AS low_price,
    -- Close = last minute's close
    MAX(CASE WHEN rn_desc = 1 THEN close_price END) AS close_price,
    -- Volume = sum of all minutes
    SUM(volume) AS total_volume,
    -- VWAP = volume-weighted average
    CASE
        WHEN SUM(volume) > 0
        THEN SUM(vwap * volume) / SUM(volume)
        ELSE NULL
    END AS vwap,
    -- Trade count = sum
    SUM(trade_count) AS total_trades,
    -- Candle count for data quality monitoring
    COUNT(*) AS minute_candles_count
FROM minute_candles
GROUP BY pair, hour_start
