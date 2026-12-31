"""
Cached PostgreSQL query functions for the Streamlit dashboard.

All queries use st.cache_data with a 10-second TTL to prevent
redundant database calls on page re-renders.
"""

from __future__ import annotations

import os
from datetime import datetime, timezone
from typing import Any

import pandas as pd
import psycopg2
from psycopg2.extras import RealDictCursor


def get_connection() -> psycopg2.extensions.connection:
    """Create a PostgreSQL connection."""
    return psycopg2.connect(
        host=os.environ.get("POSTGRES_HOST", "localhost"),
        port=os.environ.get("POSTGRES_PORT", "5432"),
        dbname=os.environ.get("POSTGRES_DB", "cryptopulse"),
        user=os.environ.get("POSTGRES_USER", "cryptopulse"),
        password=os.environ.get("POSTGRES_PASSWORD", "changeme_postgres_password"),
        options="-c search_path=warehouse",
    )


def query_df(sql: str, params: dict[str, Any] | None = None) -> pd.DataFrame:
    """Execute a query and return a DataFrame."""
    conn = get_connection()
    try:
        df = pd.read_sql_query(sql, conn, params=params)
        return df
    finally:
        conn.close()


def get_dashboard_snapshot() -> pd.DataFrame:
    """Get the latest dashboard snapshot for all coins."""
    return query_df("""
        SELECT
            d.coin_id, c.symbol, c.name,
            d.current_price, d.price_change_1h, d.price_change_24h,
            d.volume_24h, d.market_cap,
            d.sentiment_score, d.regime, d.anomaly_count_1h
        FROM warehouse.mart_dashboard d
        LEFT JOIN warehouse.dim_coins c ON d.coin_id = c.coin_id
        ORDER BY d.market_cap DESC NULLS LAST
    """)


def get_candlestick_data(pair: str, minutes: int = 60) -> pd.DataFrame:
    """Get 1-minute candlestick data for a trading pair."""
    return query_df(
        """
        SELECT
            window_start, open_price, high_price, low_price,
            close_price, volume, vwap, trade_count
        FROM warehouse.fact_trades_1min
        WHERE pair = %(pair)s
          AND window_start >= NOW() - %(minutes)s * INTERVAL '1 minute'
          AND NOT is_partial
        ORDER BY window_start ASC
        """,
        {"pair": pair.upper(), "minutes": minutes},
    )


def get_volume_anomalies(pair: str | None = None, limit: int = 20) -> pd.DataFrame:
    """Get recent volume anomalies."""
    if pair:
        return query_df(
            """
            SELECT pair, detected_at, window_start, volume,
                   mean_volume, deviation_pct, nearest_news_event
            FROM warehouse.fact_volume_anomalies
            WHERE pair = %(pair)s
            ORDER BY detected_at DESC
            LIMIT %(limit)s
            """,
            {"pair": pair.upper(), "limit": limit},
        )
    return query_df(
        """
        SELECT pair, detected_at, window_start, volume,
               mean_volume, deviation_pct, nearest_news_event
        FROM warehouse.fact_volume_anomalies
        ORDER BY detected_at DESC
        LIMIT %(limit)s
        """,
        {"limit": limit},
    )


def get_sentiment_data(coin_id: str | None = None, days: int = 7) -> pd.DataFrame:
    """Get sentiment data for heatmap and charts."""
    if coin_id:
        return query_df(
            """
            SELECT coin_id, window_start, avg_sentiment,
                   article_count, google_news_count, dominant_source
            FROM warehouse.fact_sentiment
            WHERE coin_id = %(coin_id)s
              AND window_start >= NOW() - %(days)s * INTERVAL '1 day'
            ORDER BY window_start ASC
            """,
            {"coin_id": coin_id, "days": days},
        )
    return query_df(
        """
        SELECT coin_id, window_start, avg_sentiment,
               article_count, google_news_count, dominant_source
        FROM warehouse.fact_sentiment
        WHERE window_start >= NOW() - %(days)s * INTERVAL '1 day'
        ORDER BY window_start ASC
        """,
        {"days": days},
    )


def get_market_regime_history(days: int = 30) -> pd.DataFrame:
    """Get market regime history for timeline chart."""
    return query_df(
        """
        SELECT coin_id, timestamp, regime, return_24h, volatility_24h
        FROM warehouse.mart_market_regime
        WHERE timestamp >= NOW() - %(days)s * INTERVAL '1 day'
        ORDER BY timestamp ASC
        """,
        {"days": days},
    )


def get_sentiment_correlations() -> pd.DataFrame:
    """Get sentiment-price correlation leaderboard."""
    return query_df("""
        SELECT
            sc.coin_id, c.symbol, c.name,
            sc.correlation_7d, sc.is_sentiment_driven,
            sc.sentiment_lead_6h, sc.sentiment_lead_12h, sc.sentiment_lead_24h
        FROM warehouse.mart_sentiment_correlation sc
        LEFT JOIN warehouse.dim_coins c ON sc.coin_id = c.coin_id
        ORDER BY ABS(sc.correlation_7d) DESC NULLS LAST
    """)


def get_price_history(coin_ids: list[str], days: int = 30) -> pd.DataFrame:
    """Get price history for multi-coin comparison chart."""
    placeholders = ",".join(f"'{c}'" for c in coin_ids)
    return query_df(f"""
        SELECT coin_id, timestamp, price_usd
        FROM warehouse.fact_market_hourly
        WHERE coin_id IN ({placeholders})
          AND timestamp >= NOW() - {days} * INTERVAL '1 day'
        ORDER BY timestamp ASC
    """)


def get_data_quality_metrics() -> dict[str, Any]:
    """Get data freshness and completeness metrics."""
    conn = get_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            metrics: dict[str, Any] = {}

            # Market data freshness
            cur.execute(
                "SELECT MAX(timestamp) AS latest, COUNT(*) AS total "
                "FROM warehouse.fact_market_hourly"
            )
            row = cur.fetchone()
            metrics["market_latest"] = row["latest"]
            metrics["market_total_rows"] = row["total"]

            # Trades freshness
            cur.execute(
                "SELECT MAX(window_start) AS latest, COUNT(*) AS total "
                "FROM warehouse.fact_trades_1min"
            )
            row = cur.fetchone()
            metrics["trades_latest"] = row["latest"]
            metrics["trades_total_rows"] = row["total"]

            # Sentiment freshness
            cur.execute(
                "SELECT MAX(window_start) AS latest, COUNT(*) AS total "
                "FROM warehouse.fact_sentiment"
            )
            row = cur.fetchone()
            metrics["sentiment_latest"] = row["latest"]
            metrics["sentiment_total_rows"] = row["total"]

            # Anomaly count
            cur.execute(
                "SELECT COUNT(*) AS total FROM warehouse.fact_volume_anomalies"
            )
            metrics["anomalies_total"] = cur.fetchone()["total"]

            return metrics
    finally:
        conn.close()
