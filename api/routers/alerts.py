"""
FastAPI router: /api/v1/alerts

Provides volume anomaly alerts from fact_volume_anomalies.
"""

from __future__ import annotations

import os

from fastapi import APIRouter, Query
import asyncpg

from api.schemas import AlertRecord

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


@router.get("/alerts", response_model=list[AlertRecord])
async def get_alerts(
    pair: str | None = Query(None, description="Filter by trading pair"),
    limit: int = Query(20, ge=1, le=100, description="Number of alerts"),
) -> list[AlertRecord]:
    """Get recent volume anomaly alerts."""
    p = await pool()

    if pair:
        rows = await p.fetch(
            """
            SELECT id, pair, detected_at, window_start, volume,
                   mean_volume, stddev_volume as stddev_volume,
                   deviation_pct, nearest_news_event
            FROM warehouse.fact_volume_anomalies
            WHERE pair = $1
            ORDER BY detected_at DESC
            LIMIT $2
            """,
            pair.upper(), limit,
        )
    else:
        rows = await p.fetch(
            """
            SELECT id, pair, detected_at, window_start, volume,
                   mean_volume, stddev_volume,
                   deviation_pct, nearest_news_event
            FROM warehouse.fact_volume_anomalies
            ORDER BY detected_at DESC
            LIMIT $1
            """,
            limit,
        )

    return [AlertRecord(**dict(r)) for r in rows]
