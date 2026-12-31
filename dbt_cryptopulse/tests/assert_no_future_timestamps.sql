-- assert_no_future_timestamps.sql
-- Custom dbt test: No record should have a timestamp in the future.
-- Allows 5-minute tolerance for clock skew.
-- Returns rows that FAIL the test.

SELECT
    'fact_market_hourly' AS source_table,
    coin_id AS entity_id,
    timestamp AS ts
FROM {{ source('warehouse', 'fact_market_hourly') }}
WHERE timestamp > NOW() + INTERVAL '5 minutes'

UNION ALL

SELECT
    'fact_trades_1min' AS source_table,
    pair AS entity_id,
    window_start AS ts
FROM {{ source('warehouse', 'fact_trades_1min') }}
WHERE window_start > NOW() + INTERVAL '5 minutes'

UNION ALL

SELECT
    'fact_sentiment' AS source_table,
    coin_id AS entity_id,
    window_start AS ts
FROM {{ source('warehouse', 'fact_sentiment') }}
WHERE window_start > NOW() + INTERVAL '5 minutes'
