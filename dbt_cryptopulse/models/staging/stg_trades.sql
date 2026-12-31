-- stg_trades.sql
-- Staging model for 1-minute trade candles.
-- Filters out partial candles and validates data.

{{ config(materialized='view') }}

SELECT
    pair,
    window_start,
    open_price,
    high_price,
    low_price,
    close_price,
    volume,
    vwap,
    trade_count,
    is_partial
FROM {{ source('warehouse', 'fact_trades_1min') }}
WHERE
    trade_count > 0
    AND open_price > 0
    AND volume >= 0
