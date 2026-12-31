"""
Historical data backfill script.

Fetches 7 days of historical market data from CoinGecko's
/coins/{id}/market_chart endpoint and loads it into PostgreSQL
and MinIO.

Rate-limited to 25 calls/min to stay within CoinGecko's free tier.
Idempotent — safe to run multiple times (uses ON CONFLICT).
"""

from __future__ import annotations

import asyncio
import os
import sys
from datetime import datetime, timedelta, timezone
from typing import Any

import structlog

from ingestion.coingecko import CoinGeckoClient, extract_dim_coins, parse_market_data
from ingestion.utils import configure_logging, get_tracked_coins
from storage.minio_client import create_minio_client, upload_bronze_json
from storage.postgres_client import create_engine_with_pool
from sqlalchemy import text

logger = structlog.get_logger(component="backfill")


def parse_chart_data(
    coin_id: str, chart_data: dict[str, Any]
) -> list[dict[str, Any]]:
    """
    Parse CoinGecko market_chart response into hourly records.

    The API returns timestamps at ~hourly intervals for 7-day range.
    Each data point has [timestamp_ms, value] format.
    """
    prices = chart_data.get("prices", [])
    market_caps = chart_data.get("market_caps", [])
    volumes = chart_data.get("total_volumes", [])

    # Build lookup maps for market_cap and volume by timestamp
    cap_map = {int(ts): val for ts, val in market_caps}
    vol_map = {int(ts): val for ts, val in volumes}

    records: list[dict[str, Any]] = []
    for ts_ms, price in prices:
        ts_ms = int(ts_ms)
        dt = datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc)

        records.append({
            "coin_id": coin_id,
            "timestamp": dt,
            "price_usd": price,
            "market_cap": cap_map.get(ts_ms),
            "total_volume": vol_map.get(ts_ms),
            "price_change_24h_pct": None,
            "ath_usd": None,
            "circulating_supply": None,
            "high_24h": None,
            "low_24h": None,
        })

    return records


async def backfill(days: int = 7) -> None:
    """Fetch and load historical data for all tracked coins."""
    configure_logging("backfill")
    coins = get_tracked_coins()

    logger.info("backfill_starting", coins=len(coins), days=days)

    minio_client = create_minio_client()
    engine = create_engine_with_pool(pool_size=3, max_overflow=1)
    total_records = 0

    async with CoinGeckoClient() as client:
        # Populate dim_coins from current market data (one API call)
        try:
            market_data = await client.fetch_markets(coins)
            records_for_dim = parse_market_data(market_data)
            dim_records = extract_dim_coins(records_for_dim)

            with engine.begin() as conn:
                for dim in dim_records:
                    conn.execute(
                        text("""
                            INSERT INTO warehouse.dim_coins
                                (coin_id, symbol, name, market_cap_rank, updated_at)
                            VALUES
                                (:coin_id, :symbol, :name, :market_cap_rank, NOW())
                            ON CONFLICT (coin_id) DO UPDATE SET
                                symbol = EXCLUDED.symbol,
                                name = EXCLUDED.name,
                                market_cap_rank = EXCLUDED.market_cap_rank,
                                updated_at = NOW()
                        """),
                        dim,
                    )

            logger.info("dim_coins_populated", count=len(dim_records))
        except Exception as e:
            logger.error("dim_coins_population_failed", error=str(e))

        for i, coin_id in enumerate(coins):
            logger.info(
                "backfill_coin",
                coin_id=coin_id,
                progress=f"{i + 1}/{len(coins)}",
            )

            try:
                chart_data = await client.fetch_market_chart(
                    coin_id=coin_id,
                    days=days,
                )

                # Upload raw data to bronze
                upload_bronze_json(
                    client=minio_client,
                    source=f"backfill_{coin_id}",
                    data=chart_data,
                )

                # Parse and load into PostgreSQL
                records = parse_chart_data(coin_id, chart_data)

                with engine.begin() as conn:
                    for r in records:
                        conn.execute(
                            text("""
                                INSERT INTO warehouse.fact_market_hourly
                                    (coin_id, timestamp, price_usd, market_cap,
                                     total_volume, price_change_24h_pct, ath_usd,
                                     circulating_supply, high_24h, low_24h)
                                VALUES
                                    (:coin_id, :timestamp, :price_usd, :market_cap,
                                     :total_volume, :price_change_24h_pct, :ath_usd,
                                     :circulating_supply, :high_24h, :low_24h)
                                ON CONFLICT (coin_id, timestamp) DO NOTHING
                            """),
                            r,
                        )

                total_records += len(records)
                logger.info(
                    "backfill_coin_complete",
                    coin_id=coin_id,
                    records=len(records),
                )

            except Exception as e:
                logger.error(
                    "backfill_coin_failed",
                    coin_id=coin_id,
                    error=str(e),
                )
                continue

    engine.dispose()

    logger.info(
        "backfill_complete",
        total_records=total_records,
        coins_processed=len(coins),
    )


if __name__ == "__main__":
    days = int(sys.argv[1]) if len(sys.argv) > 1 else 7
    asyncio.run(backfill(days))
