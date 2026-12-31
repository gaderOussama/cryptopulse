"""
SQLAlchemy 2.0 models and connection pool management for PostgreSQL.

Uses declarative mapping with the 'warehouse' schema for analytical tables.
Provides a connection pool factory with configurable pool size.
"""

from __future__ import annotations

import os
from datetime import datetime

from sqlalchemy import (
    Boolean,
    DateTime,
    Index,
    Integer,
    Numeric,
    String,
    Text,
    create_engine,
)
from sqlalchemy.orm import (
    DeclarativeBase,
    Mapped,
    mapped_column,
    sessionmaker,
)
from sqlalchemy.pool import QueuePool


# =============================================================================
# Base class
# =============================================================================

class Base(DeclarativeBase):
    pass


# =============================================================================
# Dimension Tables
# =============================================================================

class DimCoin(Base):
    __tablename__ = "dim_coins"
    __table_args__ = {"schema": "warehouse"}

    coin_id: Mapped[str] = mapped_column(String(50), primary_key=True)
    symbol: Mapped[str] = mapped_column(String(10), nullable=False)
    name: Mapped[str] = mapped_column(String(100), nullable=False)
    category: Mapped[str | None] = mapped_column(String(50), nullable=True)
    market_cap_rank: Mapped[int | None] = mapped_column(Integer, nullable=True)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=datetime.utcnow,
        onupdate=datetime.utcnow,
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

    coin_id: Mapped[str] = mapped_column(String(50), primary_key=True)
    timestamp: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), primary_key=True
    )
    price_usd: Mapped[float] = mapped_column(Numeric(20, 8), nullable=False)
    market_cap: Mapped[float | None] = mapped_column(Numeric(24, 2), nullable=True)
    total_volume: Mapped[float | None] = mapped_column(Numeric(24, 2), nullable=True)
    price_change_24h_pct: Mapped[float | None] = mapped_column(
        Numeric(10, 4), nullable=True
    )
    ath_usd: Mapped[float | None] = mapped_column(Numeric(20, 8), nullable=True)
    circulating_supply: Mapped[float | None] = mapped_column(
        Numeric(24, 2), nullable=True
    )
    high_24h: Mapped[float | None] = mapped_column(Numeric(20, 8), nullable=True)
    low_24h: Mapped[float | None] = mapped_column(Numeric(20, 8), nullable=True)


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
            "window_start".replace("window_start", "window_start"),
        ),
        {"schema": "warehouse"},
    )

    pair: Mapped[str] = mapped_column(String(20), primary_key=True)
    window_start: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), primary_key=True
    )
    open_price: Mapped[float] = mapped_column(Numeric(20, 8), nullable=False)
    high_price: Mapped[float] = mapped_column(Numeric(20, 8), nullable=False)
    low_price: Mapped[float] = mapped_column(Numeric(20, 8), nullable=False)
    close_price: Mapped[float] = mapped_column(Numeric(20, 8), nullable=False)
    volume: Mapped[float] = mapped_column(Numeric(24, 8), nullable=False)
    vwap: Mapped[float | None] = mapped_column(Numeric(20, 8), nullable=True)
    trade_count: Mapped[int] = mapped_column(Integer, nullable=False)
    is_partial: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)


class FactSentiment(Base):
    __tablename__ = "fact_sentiment"
    __table_args__ = (
        Index("idx_sentiment_coin_window", "coin_id", "window_start", unique=True),
        {"schema": "warehouse"},
    )

    coin_id: Mapped[str] = mapped_column(String(50), primary_key=True)
    window_start: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), primary_key=True
    )
    avg_sentiment: Mapped[float] = mapped_column(Numeric(6, 4), nullable=False)
    article_count: Mapped[int] = mapped_column(Integer, nullable=False)
    reddit_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    dominant_source: Mapped[str | None] = mapped_column(String(100), nullable=True)


class FactVolumeAnomaly(Base):
    __tablename__ = "fact_volume_anomalies"
    __table_args__ = (
        Index("idx_anomaly_pair_detected", "pair", "detected_at"),
        {"schema": "warehouse"},
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    pair: Mapped[str] = mapped_column(String(20), nullable=False)
    detected_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    window_start: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    volume: Mapped[float] = mapped_column(Numeric(24, 8), nullable=False)
    mean_volume: Mapped[float] = mapped_column(Numeric(24, 8), nullable=False)
    stddev_volume: Mapped[float] = mapped_column(Numeric(24, 8), nullable=False)
    deviation_pct: Mapped[float] = mapped_column(Numeric(10, 2), nullable=False)
    nearest_news_event: Mapped[str | None] = mapped_column(Text, nullable=True)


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
