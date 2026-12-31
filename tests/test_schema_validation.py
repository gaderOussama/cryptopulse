"""
Tests for PyArrow schema validation.

Tests cover:
- Valid data passes validation
- Wrong column types are rejected
- Missing required columns are detected
- Null values in non-nullable columns are handled
"""

from __future__ import annotations

from datetime import datetime, timezone

import pyarrow as pa
import pytest

from storage.schemas import (
    MARKET_DATA_SCHEMA,
    TRADES_1MIN_SCHEMA,
    SENTIMENT_SCHEMA,
    validate_table,
)


class TestMarketDataSchema:
    """Tests for MARKET_DATA_SCHEMA validation."""

    def test_valid_table_passes(self, valid_market_data_table: pa.Table) -> None:
        """A correctly typed table should pass validation."""
        result = validate_table(valid_market_data_table, MARKET_DATA_SCHEMA)
        assert result.num_rows == 2
        assert result.schema == MARKET_DATA_SCHEMA

    def test_wrong_price_type_rejected(self) -> None:
        """String prices instead of float64 should be rejected."""
        data = {
            "coin_id": ["bitcoin"],
            "symbol": ["BTC"],
            "name": ["Bitcoin"],
            "timestamp": [datetime(2026, 2, 9, 14, 0, 0, tzinfo=timezone.utc)],
            "price_usd": ["not_a_number"],  # Wrong type
            "market_cap": [883000000000.0],
            "total_volume": [28500000000.0],
            "price_change_24h_pct": [1.17],
            "ath_usd": [69045.0],
            "ath_change_pct": [-34.65],
            "circulating_supply": [19600000.0],
            "total_supply": [21000000.0],
            "max_supply": [21000000.0],
            "market_cap_rank": [1],
            "high_24h": [45800.0],
            "low_24h": [44200.0],
        }

        table = pa.table(data)

        with pytest.raises(pa.ArrowInvalid):
            validate_table(table, MARKET_DATA_SCHEMA)

    def test_missing_column_rejected(self) -> None:
        """Table missing a required column should be rejected."""
        data = {
            "coin_id": ["bitcoin"],
            "symbol": ["BTC"],
            # Missing "name" and many other fields
        }
        table = pa.table(data)

        with pytest.raises((pa.ArrowInvalid, KeyError, ValueError)):
            validate_table(table, MARKET_DATA_SCHEMA)


class TestTrades1MinSchema:
    """Tests for TRADES_1MIN_SCHEMA validation."""

    def test_valid_trades_table(self) -> None:
        """Correctly structured trades table should pass."""
        data = {
            "pair": ["BTCUSDT"],
            "window_start": [datetime(2026, 2, 9, 14, 0, 0, tzinfo=timezone.utc)],
            "open_price": [45000.0],
            "high_price": [45300.0],
            "low_price": [44800.0],
            "close_price": [45100.0],
            "volume": [1.5],
            "vwap": [45050.0],
            "trade_count": [10],
            "is_partial": [False],
        }

        arrays = [pa.array(data[f.name], type=f.type) for f in TRADES_1MIN_SCHEMA]
        table = pa.table(
            dict(zip(TRADES_1MIN_SCHEMA.names, arrays)),
            schema=TRADES_1MIN_SCHEMA,
        )

        result = validate_table(table, TRADES_1MIN_SCHEMA)
        assert result.num_rows == 1

    def test_negative_trade_count_stored(self) -> None:
        """Negative trade count is a data quality issue, not a schema issue.
        Schema validation only checks types, not value ranges.
        """
        data = {
            "pair": ["BTCUSDT"],
            "window_start": [datetime(2026, 2, 9, 14, 0, 0, tzinfo=timezone.utc)],
            "open_price": [45000.0],
            "high_price": [45300.0],
            "low_price": [44800.0],
            "close_price": [45100.0],
            "volume": [1.5],
            "vwap": [45050.0],
            "trade_count": [-1],  # Invalid value but valid type
            "is_partial": [False],
        }

        arrays = [pa.array(data[f.name], type=f.type) for f in TRADES_1MIN_SCHEMA]
        table = pa.table(
            dict(zip(TRADES_1MIN_SCHEMA.names, arrays)),
            schema=TRADES_1MIN_SCHEMA,
        )

        # Schema validation passes; value validation is a separate concern (dbt tests)
        result = validate_table(table, TRADES_1MIN_SCHEMA)
        assert result.num_rows == 1


class TestSentimentSchema:
    """Tests for SENTIMENT_SCHEMA validation."""

    def test_valid_sentiment_table(self) -> None:
        """Correctly structured sentiment table should pass."""
        now = datetime.now(timezone.utc)
        data = {
            "source_type": ["newsapi"],
            "source_name": ["Reuters"],
            "title": ["Bitcoin surges"],
            "content": ["Bitcoin price went up."],
            "url": ["https://reuters.com/article"],
            "published_at": [now],
            "fetched_at": [now],
            "sentiment_compound": [0.85],
            "sentiment_positive": [0.7],
            "sentiment_negative": [0.05],
            "sentiment_neutral": [0.25],
            "upvotes": [None],
            "comment_count": [None],
            "coin_mentions": [["bitcoin"]],
        }

        arrays = [pa.array(data[f.name], type=f.type) for f in SENTIMENT_SCHEMA]
        table = pa.table(
            dict(zip(SENTIMENT_SCHEMA.names, arrays)),
            schema=SENTIMENT_SCHEMA,
        )

        result = validate_table(table, SENTIMENT_SCHEMA)
        assert result.num_rows == 1
