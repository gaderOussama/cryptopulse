"""
CoinGecko API client for batch market data ingestion.

Fetches top N cryptocurrency market data using the /coins/markets endpoint.
Implements rate limiting (25 calls/min to stay within 30/min free tier)
and exponential backoff retry on transient failures.
"""

from __future__ import annotations

import os
from datetime import datetime, timezone
from typing import Any

import httpx
import structlog

from ingestion.utils import RateLimiter, retry_async

# CoinGecko API base URL (free tier, no auth required)
COINGECKO_BASE_URL = "https://api.coingecko.com/api/v3"

# Rate limiter: 25 calls/min (leaving 5/min headroom from 30/min limit)
_rate_limiter = RateLimiter(max_calls=25, period=60.0)

logger = structlog.get_logger(component="coingecko")


class CoinGeckoError(Exception):
    """Raised when the CoinGecko API returns an error."""

    def __init__(self, status_code: int, message: str) -> None:
        self.status_code = status_code
        self.message = message
        super().__init__(f"CoinGecko API error {status_code}: {message}")


class CoinGeckoClient:
    """
    Async CoinGecko API client.

    Usage:
        async with CoinGeckoClient() as client:
            data = await client.fetch_markets(coin_ids=["bitcoin", "ethereum"])
    """

    def __init__(self, api_key: str | None = None) -> None:
        self._api_key = api_key or os.environ.get("COINGECKO_API_KEY", "")
        self._client: httpx.AsyncClient | None = None

    async def __aenter__(self) -> "CoinGeckoClient":
        headers: dict[str, str] = {}
        if self._api_key:
            headers["x-cg-demo-api-key"] = self._api_key

        self._client = httpx.AsyncClient(
            base_url=COINGECKO_BASE_URL,
            headers=headers,
            timeout=httpx.Timeout(30.0, connect=10.0),
            follow_redirects=True,
        )
        return self

    async def __aexit__(self, *args: Any) -> None:
        if self._client:
            await self._client.aclose()

    @retry_async(
        max_retries=3,
        base_delay=30.0,
        max_delay=120.0,
        retry_on=(httpx.HTTPError, CoinGeckoError),
    )
    async def fetch_markets(
        self,
        coin_ids: list[str],
        vs_currency: str = "usd",
        per_page: int = 250,
    ) -> list[dict[str, Any]]:
        """
        Fetch market data for specified coins.

        Uses the /coins/markets endpoint which returns all requested coins
        in a single call (up to 250 per page). This is the most efficient
        endpoint for hourly snapshots.

        Args:
            coin_ids: List of CoinGecko coin IDs (e.g., ["bitcoin", "ethereum"]).
            vs_currency: Target currency for prices ("usd").
            per_page: Results per page (max 250).

        Returns:
            List of market data dicts, one per coin.
        """
        assert self._client is not None, "Client not initialized. Use 'async with'."

        async with _rate_limiter:
            params = {
                "vs_currency": vs_currency,
                "ids": ",".join(coin_ids),
                "order": "market_cap_desc",
                "per_page": per_page,
                "page": 1,
                "sparkline": "false",
                "price_change_percentage": "1h,24h,7d",
            }

            response = await self._client.get("/coins/markets", params=params)

            if response.status_code == 429:
                raise CoinGeckoError(429, "Rate limit exceeded")
            if response.status_code != 200:
                raise CoinGeckoError(
                    response.status_code,
                    response.text[:200],
                )

            data = response.json()

            logger.info(
                "coingecko_fetch_complete",
                endpoint="coins/markets",
                coins_requested=len(coin_ids),
                coins_returned=len(data),
            )

            return data

    @retry_async(
        max_retries=3,
        base_delay=30.0,
        max_delay=120.0,
        retry_on=(httpx.HTTPError, CoinGeckoError),
    )
    async def fetch_market_chart(
        self,
        coin_id: str,
        vs_currency: str = "usd",
        days: int = 7,
    ) -> dict[str, Any]:
        """
        Fetch historical market chart data for a single coin.

        Used for backfill (Phase 7), NOT for hourly ingestion.

        Args:
            coin_id: CoinGecko coin ID.
            vs_currency: Target currency.
            days: Number of days of history.

        Returns:
            Dict with 'prices', 'market_caps', 'total_volumes' arrays.
        """
        assert self._client is not None, "Client not initialized. Use 'async with'."

        async with _rate_limiter:
            params = {
                "vs_currency": vs_currency,
                "days": days,
            }

            response = await self._client.get(
                f"/coins/{coin_id}/market_chart", params=params
            )

            if response.status_code == 429:
                raise CoinGeckoError(429, "Rate limit exceeded")
            if response.status_code != 200:
                raise CoinGeckoError(
                    response.status_code,
                    response.text[:200],
                )

            data = response.json()

            logger.info(
                "coingecko_chart_fetch_complete",
                coin_id=coin_id,
                days=days,
                price_points=len(data.get("prices", [])),
            )

            return data


def parse_market_data(raw: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """
    Parse raw CoinGecko /coins/markets response into structured records.

    Handles missing fields gracefully by defaulting to None.
    Converts timestamp to UTC datetime.

    Args:
        raw: Raw API response (list of coin dicts).

    Returns:
        List of cleaned dicts ready for schema validation.
    """
    now = datetime.now(timezone.utc)
    records: list[dict[str, Any]] = []

    for coin in raw:
        record = {
            "coin_id": coin.get("id", ""),
            "symbol": (coin.get("symbol") or "").upper(),
            "name": coin.get("name", ""),
            "timestamp": now,
            "price_usd": _safe_float(coin.get("current_price")),
            "market_cap": _safe_float(coin.get("market_cap")),
            "total_volume": _safe_float(coin.get("total_volume")),
            "price_change_24h_pct": _safe_float(
                coin.get("price_change_percentage_24h")
            ),
            "ath_usd": _safe_float(coin.get("ath")),
            "ath_change_pct": _safe_float(coin.get("ath_change_percentage")),
            "circulating_supply": _safe_float(coin.get("circulating_supply")),
            "total_supply": _safe_float(coin.get("total_supply")),
            "max_supply": _safe_float(coin.get("max_supply")),
            "market_cap_rank": coin.get("market_cap_rank"),
            "high_24h": _safe_float(coin.get("high_24h")),
            "low_24h": _safe_float(coin.get("low_24h")),
        }

        # Skip records with missing critical fields
        if not record["coin_id"] or record["price_usd"] is None:
            logger.warning(
                "skipping_invalid_coin",
                coin_id=record["coin_id"],
                reason="missing coin_id or price",
            )
            continue

        records.append(record)

    logger.info(
        "market_data_parsed",
        input_count=len(raw),
        output_count=len(records),
        skipped=len(raw) - len(records),
    )

    return records


def extract_dim_coins(records: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Extract dimension coin data from market records for dim_coins upsert."""
    return [
        {
            "coin_id": r["coin_id"],
            "symbol": r["symbol"],
            "name": r["name"],
            "market_cap_rank": r.get("market_cap_rank"),
        }
        for r in records
    ]


def _safe_float(value: Any) -> float | None:
    """Safely convert a value to float, returning None on failure."""
    if value is None:
        return None
    try:
        return float(value)
    except (ValueError, TypeError):
        return None
