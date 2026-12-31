"""
Tests for CoinGecko API client and data parsing.

Tests cover:
- Successful API response parsing
- Missing/null field handling
- Record skipping for invalid data
- Dimension coin extraction
"""

from __future__ import annotations

from typing import Any

import pytest

from ingestion.coingecko import (
    _safe_float,
    extract_dim_coins,
    parse_market_data,
)


class TestParseMarketData:
    """Tests for parse_market_data function."""

    def test_parses_valid_response(
        self, coingecko_markets_response: list[dict[str, Any]]
    ) -> None:
        """Valid CoinGecko response should produce correct structured records."""
        records = parse_market_data(coingecko_markets_response)

        assert len(records) == 3

        btc = records[0]
        assert btc["coin_id"] == "bitcoin"
        assert btc["symbol"] == "BTC"
        assert btc["name"] == "Bitcoin"
        assert btc["price_usd"] == 45123.50
        assert btc["market_cap"] == 883000000000
        assert btc["market_cap_rank"] == 1
        assert btc["high_24h"] == 45800.00
        assert btc["low_24h"] == 44200.00
        assert btc["ath_usd"] == 69045.00

        eth = records[1]
        assert eth["coin_id"] == "ethereum"
        assert eth["price_usd"] == 2456.78
        assert eth["total_supply"] is None  # None should pass through
        assert eth["max_supply"] is None

    def test_skips_missing_coin_id(
        self, coingecko_missing_fields_response: list[dict[str, Any]]
    ) -> None:
        """Records with empty coin_id should be skipped."""
        records = parse_market_data(coingecko_missing_fields_response)

        coin_ids = [r["coin_id"] for r in records]
        assert "" not in coin_ids

    def test_skips_missing_price(
        self, coingecko_missing_fields_response: list[dict[str, Any]]
    ) -> None:
        """Records with None price should be skipped."""
        records = parse_market_data(coingecko_missing_fields_response)

        # validcoin has price=None, should be skipped
        coin_ids = [r["coin_id"] for r in records]
        assert "validcoin" not in coin_ids

    def test_handles_missing_optional_fields(
        self, coingecko_missing_fields_response: list[dict[str, Any]]
    ) -> None:
        """Records with missing optional fields should still parse."""
        records = parse_market_data(coingecko_missing_fields_response)

        # goodcoin has price but missing everything else
        good = [r for r in records if r["coin_id"] == "goodcoin"]
        assert len(good) == 1
        assert good[0]["price_usd"] == 50.0
        assert good[0]["market_cap"] is None
        assert good[0]["total_volume"] is None

    def test_empty_response(self) -> None:
        """Empty API response should produce empty records list."""
        records = parse_market_data([])
        assert records == []

    def test_timestamp_is_set(
        self, coingecko_markets_response: list[dict[str, Any]]
    ) -> None:
        """Each record should have a UTC timestamp."""
        records = parse_market_data(coingecko_markets_response)
        for r in records:
            assert r["timestamp"] is not None
            assert r["timestamp"].tzinfo is not None


class TestExtractDimCoins:
    """Tests for extract_dim_coins function."""

    def test_extracts_dimension_data(
        self, coingecko_markets_response: list[dict[str, Any]]
    ) -> None:
        records = parse_market_data(coingecko_markets_response)
        dims = extract_dim_coins(records)

        assert len(dims) == 3
        assert dims[0]["coin_id"] == "bitcoin"
        assert dims[0]["symbol"] == "BTC"
        assert dims[0]["name"] == "Bitcoin"
        assert dims[0]["market_cap_rank"] == 1


class TestSafeFloat:
    """Tests for the _safe_float helper."""

    def test_valid_float(self) -> None:
        assert _safe_float(42.5) == 42.5

    def test_valid_int(self) -> None:
        assert _safe_float(42) == 42.0

    def test_valid_string(self) -> None:
        assert _safe_float("42.5") == 42.5

    def test_none(self) -> None:
        assert _safe_float(None) is None

    def test_invalid_string(self) -> None:
        assert _safe_float("not_a_number") is None

    def test_empty_string(self) -> None:
        assert _safe_float("") is None
