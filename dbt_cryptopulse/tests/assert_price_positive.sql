-- assert_price_positive.sql
-- Custom dbt test: All prices in fact_market_hourly must be > 0.
-- Returns rows that FAIL the test (price <= 0).

SELECT
    coin_id,
    timestamp,
    price_usd
FROM {{ source('warehouse', 'fact_market_hourly') }}
WHERE price_usd <= 0
   OR price_usd IS NULL
