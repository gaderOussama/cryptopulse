"""
PostgreSQL schema initialization script.

Creates the 'airflow' and 'warehouse' schemas, all analytical tables,
and necessary indexes. Idempotent — safe to run multiple times.
"""

from __future__ import annotations

import os
import sys

import psycopg2
from psycopg2.extensions import ISOLATION_LEVEL_AUTOCOMMIT


def get_connection_params() -> dict[str, str]:
    return {
        "host": os.environ.get("POSTGRES_HOST", "localhost"),
        "port": os.environ.get("POSTGRES_PORT", "5432"),
        "dbname": os.environ.get("POSTGRES_DB", "cryptopulse"),
        "user": os.environ.get("POSTGRES_USER", "cryptopulse"),
        "password": os.environ.get("POSTGRES_PASSWORD", "changeme_postgres_password"),
    }


SCHEMA_SQL = """
-- =============================================================================
-- Schema separation: Airflow metadata vs. analytical warehouse
-- =============================================================================
CREATE SCHEMA IF NOT EXISTS airflow;
CREATE SCHEMA IF NOT EXISTS warehouse;

-- Grant usage
GRANT ALL ON SCHEMA airflow TO CURRENT_USER;
GRANT ALL ON SCHEMA warehouse TO CURRENT_USER;

-- Set search path for this session
SET search_path TO warehouse, public;

-- =============================================================================
-- Dimension Tables
-- =============================================================================

CREATE TABLE IF NOT EXISTS warehouse.dim_coins (
    coin_id         VARCHAR(50)     PRIMARY KEY,
    symbol          VARCHAR(10)     NOT NULL,
    name            VARCHAR(100)    NOT NULL,
    category        VARCHAR(50),
    market_cap_rank INTEGER,
    updated_at      TIMESTAMPTZ     NOT NULL DEFAULT NOW()
);

-- =============================================================================
-- Fact Tables
-- =============================================================================

CREATE TABLE IF NOT EXISTS warehouse.fact_market_hourly (
    coin_id                 VARCHAR(50)     NOT NULL,
    timestamp               TIMESTAMPTZ     NOT NULL,
    price_usd               NUMERIC(20,8)   NOT NULL,
    market_cap              NUMERIC(24,2),
    total_volume            NUMERIC(24,2),
    price_change_24h_pct    NUMERIC(10,4),
    ath_usd                 NUMERIC(20,8),
    circulating_supply      NUMERIC(24,2),
    high_24h                NUMERIC(20,8),
    low_24h                 NUMERIC(20,8),
    PRIMARY KEY (coin_id, timestamp)
);

CREATE TABLE IF NOT EXISTS warehouse.fact_trades_1min (
    pair            VARCHAR(20)     NOT NULL,
    window_start    TIMESTAMPTZ     NOT NULL,
    open_price      NUMERIC(20,8)   NOT NULL,
    high_price      NUMERIC(20,8)   NOT NULL,
    low_price       NUMERIC(20,8)   NOT NULL,
    close_price     NUMERIC(20,8)   NOT NULL,
    volume          NUMERIC(24,8)   NOT NULL,
    vwap            NUMERIC(20,8),
    trade_count     INTEGER         NOT NULL,
    is_partial      BOOLEAN         NOT NULL DEFAULT FALSE,
    PRIMARY KEY (pair, window_start)
);

CREATE TABLE IF NOT EXISTS warehouse.fact_sentiment (
    coin_id         VARCHAR(50)     NOT NULL,
    window_start    TIMESTAMPTZ     NOT NULL,
    avg_sentiment   NUMERIC(6,4)    NOT NULL,
    article_count   INTEGER         NOT NULL,
    google_news_count INTEGER       NOT NULL DEFAULT 0,
    dominant_source VARCHAR(100),
    PRIMARY KEY (coin_id, window_start)
);

CREATE TABLE IF NOT EXISTS warehouse.fact_volume_anomalies (
    id                  SERIAL          PRIMARY KEY,
    pair                VARCHAR(20)     NOT NULL,
    detected_at         TIMESTAMPTZ     NOT NULL,
    window_start        TIMESTAMPTZ     NOT NULL,
    volume              NUMERIC(24,8)   NOT NULL,
    mean_volume         NUMERIC(24,8)   NOT NULL,
    stddev_volume       NUMERIC(24,8)   NOT NULL,
    deviation_pct       NUMERIC(10,2)   NOT NULL,
    nearest_news_event  TEXT
);

-- =============================================================================
-- Mart Tables (populated by dbt, created here for schema ownership)
-- =============================================================================

CREATE TABLE IF NOT EXISTS warehouse.mart_market_regime (
    coin_id         VARCHAR(50)     NOT NULL,
    timestamp       TIMESTAMPTZ     NOT NULL,
    price_usd       NUMERIC(20,8)   NOT NULL,
    return_24h      NUMERIC(10,4),
    volatility_24h  NUMERIC(10,4),
    regime          VARCHAR(20)     NOT NULL,
    PRIMARY KEY (coin_id, timestamp)
);

CREATE TABLE IF NOT EXISTS warehouse.mart_sentiment_correlation (
    coin_id                 VARCHAR(50)     NOT NULL,
    computed_at             TIMESTAMPTZ     NOT NULL,
    correlation_7d          NUMERIC(8,6),
    is_sentiment_driven     BOOLEAN         NOT NULL DEFAULT FALSE,
    sentiment_lead_6h       NUMERIC(8,6),
    sentiment_lead_12h      NUMERIC(8,6),
    sentiment_lead_24h      NUMERIC(8,6),
    PRIMARY KEY (coin_id, computed_at)
);

CREATE TABLE IF NOT EXISTS warehouse.mart_dashboard (
    coin_id             VARCHAR(50)     NOT NULL,
    snapshot_time       TIMESTAMPTZ     NOT NULL,
    current_price       NUMERIC(20,8),
    price_change_1h     NUMERIC(10,4),
    price_change_24h    NUMERIC(10,4),
    volume_24h          NUMERIC(24,2),
    market_cap          NUMERIC(24,2),
    sentiment_score     NUMERIC(6,4),
    regime              VARCHAR(20),
    anomaly_count_1h    INTEGER         DEFAULT 0,
    PRIMARY KEY (coin_id, snapshot_time)
);

-- =============================================================================
-- Indexes for query performance
-- =============================================================================

-- Trades: fast lookup by pair + time descending (dashboard candlestick queries)
CREATE INDEX IF NOT EXISTS idx_trades_1min_pair_window_desc
    ON warehouse.fact_trades_1min (pair, window_start DESC);

-- Market data: fast lookup for dbt window functions
CREATE INDEX IF NOT EXISTS idx_market_hourly_ts
    ON warehouse.fact_market_hourly (timestamp DESC);

-- Sentiment: fast lookup by coin and time
CREATE INDEX IF NOT EXISTS idx_sentiment_window
    ON warehouse.fact_sentiment (window_start DESC);

-- Anomalies: fast lookup by pair and time
CREATE INDEX IF NOT EXISTS idx_anomaly_pair_ts
    ON warehouse.fact_volume_anomalies (pair, detected_at DESC);

-- Market regime: fast lookup for dashboard
CREATE INDEX IF NOT EXISTS idx_regime_coin_ts
    ON warehouse.mart_market_regime (coin_id, timestamp DESC);

-- Dashboard mart: fast lookup
CREATE INDEX IF NOT EXISTS idx_dashboard_snapshot
    ON warehouse.mart_dashboard (snapshot_time DESC);

-- =============================================================================
-- PostgreSQL configuration for analytical workload
-- =============================================================================
-- These are session-level settings; production would set them in postgresql.conf
-- ALTER DATABASE cryptopulse SET statement_timeout = '300s';
-- ALTER DATABASE cryptopulse SET work_mem = '64MB';
"""


def init_schema() -> None:
    """Initialize the PostgreSQL schema. Idempotent."""
    params = get_connection_params()
    print(f"Connecting to PostgreSQL at {params['host']}:{params['port']}/{params['dbname']}...")

    conn = psycopg2.connect(**params)
    conn.set_isolation_level(ISOLATION_LEVEL_AUTOCOMMIT)

    try:
        with conn.cursor() as cur:
            cur.execute(SCHEMA_SQL)
        print("Schema initialization complete.")
        print("  - Created schema: airflow")
        print("  - Created schema: warehouse")
        print("  - Created tables: dim_coins, fact_market_hourly, fact_trades_1min,")
        print("    fact_sentiment, fact_volume_anomalies, mart_market_regime,")
        print("    mart_sentiment_correlation, mart_dashboard")
        print("  - Created indexes for query performance")
    except Exception as e:
        print(f"Schema initialization failed: {e}", file=sys.stderr)
        raise
    finally:
        conn.close()


if __name__ == "__main__":
    init_schema()
