"""
FastAPI router: /api/v1/prices

Provides price data from fact_market_hourly and fact_trades_1min.
"""

from __future__ import annotations

import os
from datetime import datetime

from fastapi import APIRouter, Query
import asyncpg

from api.schemas import PriceRecord, TradeCandle

router = APIRouter()


async def get_pool() -> asyncpg.Pool:
    """Create or get a connection pool."""
    host = os.environ.get("POSTGRES_HOST", "localhost")
    port = os.environ.get("POSTGRES_PORT", "5432")
    db = os.environ.get("POSTGRES_DB", "cryptopulse")
    user = os.environ.get("POSTGRES_USER", "cryptopulse")
    password = os.environ.get("POSTGRES_PASSWORD", "changeme_postgres_password")

    return await asyncpg.create_pool(
        host=host, port=int(port), database=db,
        user=user, password=password,
        min_size=2, max_size=5,
        server_settings={"search_path": "warehouse"},
    )


_pool: asyncpg.Pool | None = None


async def pool() -> asyncpg.Pool:
    global _pool
    if _pool is None:
        _pool = await get_pool()
    return _pool


@router.get("/prices", response_model=list[PriceRecord])
async def get_prices(
    coin_id: str = Query(..., description="CoinGecko coin ID (e.g., bitcoin)"),
    limit: int = Query(24, ge=1, le=720, description="Number of records"),
) -> list[PriceRecord]:
    """Get hourly price data for a coin."""
    p = await pool()
    rows = await p.fetch(
        """
        SELECT coin_id, timestamp, price_usd, market_cap,
               total_volume, price_change_24h_pct
        FROM warehouse.fact_market_hourly
        WHERE coin_id = $1
        ORDER BY timestamp DESC
        LIMIT $2
        """,
        coin_id, limit,
    )
    return [PriceRecord(**dict(r)) for r in rows]


@router.get("/prices/live", response_model=list[TradeCandle])
async def get_live_prices(
    pair: str = Query("BTCUSDT", description="Trading pair (e.g., BTCUSDT)"),
    minutes: int = Query(60, ge=1, le=1440, description="Minutes of history"),
) -> list[TradeCandle]:
    """Get 1-minute trade candles for a pair."""
    p = await pool()
    rows = await p.fetch(
        """
        SELECT pair, window_start, open_price, high_price, low_price,
               close_price, volume, vwap, trade_count
        FROM warehouse.fact_trades_1min
        WHERE pair = $1
          AND window_start >= NOW() - ($2 || ' minutes')::interval
          AND NOT is_partial
        ORDER BY window_start ASC
        """,
        pair.upper(), str(minutes),
    )
    return [TradeCandle(**dict(r)) for r in rows]
