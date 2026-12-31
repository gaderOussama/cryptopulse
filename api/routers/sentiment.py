"""
FastAPI router: /api/v1/sentiment

Provides sentiment data from fact_sentiment and mart_sentiment_correlation.
"""

from __future__ import annotations

import os

from fastapi import APIRouter, Query
import asyncpg

from api.schemas import SentimentRecord

router = APIRouter()


async def get_pool() -> asyncpg.Pool:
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


@router.get("/sentiment", response_model=list[SentimentRecord])
async def get_sentiment(
    coin_id: str = Query(..., description="CoinGecko coin ID"),
    days: int = Query(7, ge=1, le=30, description="Days of history"),
) -> list[SentimentRecord]:
    """Get sentiment data for a coin over a time range."""
    p = await pool()
    rows = await p.fetch(
        """
        SELECT coin_id, window_start, avg_sentiment,
               article_count, google_news_count, dominant_source
        FROM warehouse.fact_sentiment
        WHERE coin_id = $1
          AND window_start >= NOW() - ($2 || ' days')::interval
        ORDER BY window_start ASC
        """,
        coin_id, str(days),
    )
    return [SentimentRecord(**dict(r)) for r in rows]


@router.get("/sentiment/correlations")
async def get_correlations() -> list[dict]:
    """Get sentiment-price correlation leaderboard."""
    p = await pool()
    rows = await p.fetch(
        """
        SELECT sc.coin_id, c.symbol, c.name,
               sc.correlation_7d, sc.is_sentiment_driven,
               sc.sentiment_lead_6h, sc.sentiment_lead_12h, sc.sentiment_lead_24h
        FROM warehouse.mart_sentiment_correlation sc
        LEFT JOIN warehouse.dim_coins c ON sc.coin_id = c.coin_id
        ORDER BY ABS(sc.correlation_7d) DESC NULLS LAST
        """
    )
    return [dict(r) for r in rows]
