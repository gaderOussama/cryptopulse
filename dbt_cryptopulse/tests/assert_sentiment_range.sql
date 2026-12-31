-- assert_sentiment_range.sql
-- Custom dbt test: All sentiment scores must be between -1 and 1.
-- Returns rows that FAIL the test.

SELECT
    coin_id,
    window_start,
    avg_sentiment
FROM {{ source('warehouse', 'fact_sentiment') }}
WHERE avg_sentiment < -1
   OR avg_sentiment > 1
   OR avg_sentiment IS NULL
