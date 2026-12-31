"""
SQLAlchemy models and connection pool management for PostgreSQL.

Uses declarative mapping with the 'warehouse' schema for analytical tables.
Provides a connection pool factory with configurable pool size.
Compatible with SQLAlchemy 1.4+ and 2.x.
"""

from __future__ import annotations

import os
from datetime import datetime, timezone

from sqlalchemy import (
    Boolean,
    Column,
    DateTime,
    Index,
    Integer,
    Numeric,
    String,
    Text,
    create_engine,
    func,
)
from sqlalchemy.orm import declarative_base, sessionmaker
from sqlalchemy.pool import QueuePool


# =============================================================================
# Base class
# =============================================================================

Base = declarative_base()


# =============================================================================
# Dimension Tables
# =============================================================================

class DimCoin(Base):
    __tablename__ = "dim_coins"
    __table_args__ = {"schema": "warehouse"}

    coin_id = Column(String(50), primary_key=True)
    symbol = Column(String(10), nullable=False)
    name = Column(String(100), nullable=False)
    category = Column(String(50), nullable=True)
    market_cap_rank = Column(Integer, nullable=True)
    updated_at = Column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
        onupdate=lambda: datetime.now(timezone.utc),
    )


# =============================================================================
# Fact Tables
# =============================================================================

class FactMarketHourly(Base):
    __tablename__ = "fact_market_hourly"
    __table_args__ = (
        Index("idx_market_hourly_coin_ts", "coin_id", "timestamp", unique=True),
        {"schema": "warehouse"},
    )

    coin_id = Column(String(50), primary_key=True)
    timestamp = Column(DateTime(timezone=True), primary_key=True)
    price_usd = Column(Numeric(20, 8), nullable=False)
    market_cap = Column(Numeric(24, 2), nullable=True)
    total_volume = Column(Numeric(24, 2), nullable=True)
    price_change_24h_pct = Column(Numeric(10, 4), nullable=True)
    ath_usd = Column(Numeric(20, 8), nullable=True)
    circulating_supply = Column(Numeric(24, 2), nullable=True)
    high_24h = Column(Numeric(20, 8), nullable=True)
    low_24h = Column(Numeric(20, 8), nullable=True)


class FactTrades1Min(Base):
    __tablename__ = "fact_trades_1min"
    __table_args__ = (
        Index(
            "idx_trades_1min_pair_window",
            "pair",
            "window_start",
            unique=True,
        ),
        Index(
            "idx_trades_1min_window_desc",
            "pair",
            "window_start",
        ),
        {"schema": "warehouse"},
    )

    pair = Column(String(20), primary_key=True)
    window_start = Column(DateTime(timezone=True), primary_key=True)
    open_price = Column(Numeric(20, 8), nullable=False)
    high_price = Column(Numeric(20, 8), nullable=False)
    low_price = Column(Numeric(20, 8), nullable=False)
    close_price = Column(Numeric(20, 8), nullable=False)
    volume = Column(Numeric(24, 8), nullable=False)
    vwap = Column(Numeric(20, 8), nullable=True)
    trade_count = Column(Integer, nullable=False)
    is_partial = Column(Boolean, nullable=False, default=False)


class FactSentiment(Base):
    __tablename__ = "fact_sentiment"
    __table_args__ = (
        Index("idx_sentiment_coin_window", "coin_id", "window_start", unique=True),
        {"schema": "warehouse"},
    )

    coin_id = Column(String(50), primary_key=True)
    window_start = Column(DateTime(timezone=True), primary_key=True)
    avg_sentiment = Column(Numeric(6, 4), nullable=False)
    article_count = Column(Integer, nullable=False)
    google_news_count = Column(Integer, nullable=False, default=0)
    dominant_source = Column(String(100), nullable=True)


class FactVolumeAnomaly(Base):
    __tablename__ = "fact_volume_anomalies"
    __table_args__ = (
        Index("idx_anomaly_pair_detected", "pair", "detected_at"),
        {"schema": "warehouse"},
    )

    id = Column(Integer, primary_key=True, autoincrement=True)
    pair = Column(String(20), nullable=False)
    detected_at = Column(DateTime(timezone=True), nullable=False)
    window_start = Column(DateTime(timezone=True), nullable=False)
    volume = Column(Numeric(24, 8), nullable=False)
    mean_volume = Column(Numeric(24, 8), nullable=False)
    stddev_volume = Column(Numeric(24, 8), nullable=False)
    deviation_pct = Column(Numeric(10, 2), nullable=False)
    nearest_news_event = Column(Text, nullable=True)


# =============================================================================
# Connection Factory
# =============================================================================

def build_connection_string() -> str:
    """Build PostgreSQL connection string from environment variables."""
    user = os.environ.get("POSTGRES_USER", "cryptopulse")
    password = os.environ.get("POSTGRES_PASSWORD", "changeme_postgres_password")
    host = os.environ.get("POSTGRES_HOST", "localhost")
    port = os.environ.get("POSTGRES_PORT", "5432")
    db = os.environ.get("POSTGRES_DB", "cryptopulse")
    return f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{db}"


def build_async_connection_string() -> str:
    """Build async PostgreSQL connection string for asyncpg."""
    user = os.environ.get("POSTGRES_USER", "cryptopulse")
    password = os.environ.get("POSTGRES_PASSWORD", "changeme_postgres_password")
    host = os.environ.get("POSTGRES_HOST", "localhost")
    port = os.environ.get("POSTGRES_PORT", "5432")
    db = os.environ.get("POSTGRES_DB", "cryptopulse")
    return f"postgresql+asyncpg://{user}:{password}@{host}:{port}/{db}"


def create_engine_with_pool(
    pool_size: int = 5,
    max_overflow: int = 2,
    pool_timeout: int = 30,
    pool_recycle: int = 1800,
) -> "sqlalchemy.engine.Engine":
    """
    Create a SQLAlchemy engine with QueuePool connection pooling.

    Args:
        pool_size: Number of persistent connections in the pool.
        max_overflow: Max temporary connections above pool_size.
        pool_timeout: Seconds to wait for a connection from the pool.
        pool_recycle: Seconds after which a connection is recycled.
    """
    conn_string = build_connection_string()
    engine = create_engine(
        conn_string,
        poolclass=QueuePool,
        pool_size=pool_size,
        max_overflow=max_overflow,
        pool_timeout=pool_timeout,
        pool_recycle=pool_recycle,
        pool_pre_ping=True,  # Test connections before use
        echo=False,
    )
    return engine


def create_session_factory(engine=None) -> sessionmaker:
    """Create a sessionmaker bound to the given engine."""
    if engine is None:
        engine = create_engine_with_pool()
    return sessionmaker(bind=engine, expire_on_commit=False)
