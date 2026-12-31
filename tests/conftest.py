"""
Pytest fixtures and shared test configuration.

Provides mock API responses, test database connection, and reusable fixtures
for all test modules.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

import pyarrow as pa
import pytest


# =============================================================================
# CoinGecko mock responses
# =============================================================================

@pytest.fixture
def coingecko_markets_response() -> list[dict[str, Any]]:
    """Mock CoinGecko /coins/markets response for 3 coins."""
    return [
        {
            "id": "bitcoin",
            "symbol": "btc",
            "name": "Bitcoin",
            "image": "https://example.com/btc.png",
            "current_price": 45123.50,
            "market_cap": 883000000000,
            "market_cap_rank": 1,
            "fully_diluted_valuation": 947000000000,
            "total_volume": 28500000000,
            "high_24h": 45800.00,
            "low_24h": 44200.00,
            "price_change_24h": 523.45,
            "price_change_percentage_24h": 1.17,
            "market_cap_change_24h": 10200000000,
            "market_cap_change_percentage_24h": 1.17,
            "circulating_supply": 19600000,
            "total_supply": 21000000,
            "max_supply": 21000000,
            "ath": 69045.00,
            "ath_change_percentage": -34.65,
            "ath_date": "2021-11-10T14:24:11.849Z",
            "atl": 67.81,
            "atl_change_percentage": 66456.78,
            "atl_date": "2013-07-06T00:00:00.000Z",
            "last_updated": "2026-02-09T14:00:00.000Z",
        },
        {
            "id": "ethereum",
            "symbol": "eth",
            "name": "Ethereum",
            "image": "https://example.com/eth.png",
            "current_price": 2456.78,
            "market_cap": 295000000000,
            "market_cap_rank": 2,
            "total_volume": 15200000000,
            "high_24h": 2500.00,
            "low_24h": 2400.00,
            "price_change_24h": -12.34,
            "price_change_percentage_24h": -0.50,
            "circulating_supply": 120000000,
            "total_supply": None,
            "max_supply": None,
            "ath": 4878.26,
            "ath_change_percentage": -49.64,
            "last_updated": "2026-02-09T14:00:00.000Z",
        },
        {
            "id": "solana",
            "symbol": "sol",
            "name": "Solana",
            "image": "https://example.com/sol.png",
            "current_price": 98.45,
            "market_cap": 43000000000,
            "market_cap_rank": 5,
            "total_volume": 2100000000,
            "high_24h": 101.20,
            "low_24h": 96.80,
            "price_change_24h": 3.21,
            "price_change_percentage_24h": 3.37,
            "circulating_supply": 437000000,
            "total_supply": 572000000,
            "max_supply": None,
            "ath": 260.06,
            "ath_change_percentage": -62.14,
            "last_updated": "2026-02-09T14:00:00.000Z",
        },
    ]


@pytest.fixture
def coingecko_missing_fields_response() -> list[dict[str, Any]]:
    """CoinGecko response with missing/null critical fields."""
    return [
        {
            "id": "",  # Missing coin_id
            "symbol": "xxx",
            "name": "Unknown",
            "current_price": 1.0,
        },
        {
            "id": "validcoin",
            "symbol": "vc",
            "name": "ValidCoin",
            "current_price": None,  # Missing price
        },
        {
            "id": "goodcoin",
            "symbol": "gc",
            "name": "GoodCoin",
            "current_price": 50.0,
            # All other fields missing — should still parse
        },
    ]


# =============================================================================
# NewsAPI mock responses
# =============================================================================

@pytest.fixture
def newsapi_response() -> dict[str, Any]:
    """Mock NewsAPI /v2/everything response."""
    return {
        "status": "ok",
        "totalResults": 3,
        "articles": [
            {
                "source": {"id": "reuters", "name": "Reuters"},
                "author": "John Doe",
                "title": "Bitcoin surges past $45,000 on institutional buying",
                "description": "Bitcoin price rallied as major institutions increased their crypto holdings.",
                "url": "https://reuters.com/article/btc-surge",
                "urlToImage": "https://example.com/image.jpg",
                "publishedAt": "2026-02-09T12:00:00Z",
                "content": "Bitcoin continued its upward momentum...",
            },
            {
                "source": {"id": None, "name": "CryptoNews"},
                "author": "Jane Doe",
                "title": "Ethereum crashes 20% amid market panic",
                "description": "ETH price plunged as selling pressure mounted across the crypto market.",
                "url": "https://cryptonews.com/eth-crash",
                "publishedAt": "2026-02-09T10:00:00Z",
                "content": "Ethereum experienced a sharp decline...",
            },
            {
                "source": {"id": None, "name": "Removed"},
                "title": "[Removed]",
                "description": None,
                "url": None,
                "publishedAt": "2026-02-09T08:00:00Z",
            },
        ],
    }


# =============================================================================
# Trade data fixtures
# =============================================================================

@pytest.fixture
def sample_trades() -> list[dict[str, Any]]:
    """Sample Binance trade messages for OHLCV aggregation testing."""
    base_time = 1707500000000  # Base epoch ms
    return [
        {"s": "BTCUSDT", "p": "45000.00", "q": "0.100", "T": base_time, "m": False},
        {"s": "BTCUSDT", "p": "45050.00", "q": "0.200", "T": base_time + 5000, "m": True},
        {"s": "BTCUSDT", "p": "45200.00", "q": "0.050", "T": base_time + 10000, "m": False},
        {"s": "BTCUSDT", "p": "44900.00", "q": "0.300", "T": base_time + 15000, "m": True},
        {"s": "BTCUSDT", "p": "44800.00", "q": "0.150", "T": base_time + 20000, "m": False},
        {"s": "BTCUSDT", "p": "45100.00", "q": "0.080", "T": base_time + 25000, "m": True},
        {"s": "BTCUSDT", "p": "45300.00", "q": "0.400", "T": base_time + 30000, "m": False},
        {"s": "BTCUSDT", "p": "45150.00", "q": "0.120", "T": base_time + 35000, "m": True},
        {"s": "BTCUSDT", "p": "44950.00", "q": "0.060", "T": base_time + 40000, "m": False},
        {"s": "BTCUSDT", "p": "45080.00", "q": "0.250", "T": base_time + 45000, "m": True},
    ]


# =============================================================================
# PyArrow schema fixtures
# =============================================================================

@pytest.fixture
def valid_market_data_table() -> pa.Table:
    """A valid PyArrow table conforming to MARKET_DATA_SCHEMA."""
    from storage.schemas import MARKET_DATA_SCHEMA

    data = {
        "coin_id": ["bitcoin", "ethereum"],
        "symbol": ["BTC", "ETH"],
        "name": ["Bitcoin", "Ethereum"],
        "timestamp": [
            datetime(2026, 2, 9, 14, 0, 0, tzinfo=timezone.utc),
            datetime(2026, 2, 9, 14, 0, 0, tzinfo=timezone.utc),
        ],
        "price_usd": [45123.50, 2456.78],
        "market_cap": [883000000000.0, 295000000000.0],
        "total_volume": [28500000000.0, 15200000000.0],
        "price_change_24h_pct": [1.17, -0.50],
        "ath_usd": [69045.0, 4878.26],
        "ath_change_pct": [-34.65, -49.64],
        "circulating_supply": [19600000.0, 120000000.0],
        "total_supply": [21000000.0, None],
        "max_supply": [21000000.0, None],
        "market_cap_rank": [1, 2],
        "high_24h": [45800.0, 2500.0],
        "low_24h": [44200.0, 2400.0],
    }

    arrays = [pa.array(data[f.name], type=f.type) for f in MARKET_DATA_SCHEMA]
    return pa.table(dict(zip(MARKET_DATA_SCHEMA.names, arrays)), schema=MARKET_DATA_SCHEMA)
