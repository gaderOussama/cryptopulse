"""
Data quality validation tests.

Tests for freshness checks, null/constraint validation,
and deduplication logic used across the pipeline.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

import pytest

from ingestion.coingecko import parse_market_data


# =============================================================================
# Freshness / staleness detection
# =============================================================================

class TestDataFreshness:
    """Tests for detecting stale or outdated data."""

    def test_records_have_recent_timestamps(
        self, coingecko_markets_response: list[dict[str, Any]]
    ) -> None:
        """Parsed records should carry a UTC timestamp close to now."""
        records = parse_market_data(coingecko_markets_response)
        now = datetime.now(timezone.utc)

        for r in records:
            diff = abs((now - r["timestamp"]).total_seconds())
            # Timestamp should be within 60 seconds of parse time
            assert diff < 60, f"Timestamp too far from now: {r['timestamp']}"

    def test_records_timezone_aware(
        self, coingecko_markets_response: list[dict[str, Any]]
    ) -> None:
        """All timestamps must be timezone-aware (UTC)."""
        records = parse_market_data(coingecko_markets_response)

        for r in records:
            assert r["timestamp"].tzinfo is not None, "Timestamp is naive (no tzinfo)"
            assert r["timestamp"].tzinfo == timezone.utc

    def test_no_future_timestamps(
        self, coingecko_markets_response: list[dict[str, Any]]
    ) -> None:
        """Timestamps should not be in the future (with 5 min tolerance)."""
        records = parse_market_data(coingecko_markets_response)
        max_allowed = datetime.now(timezone.utc) + timedelta(minutes=5)

        for r in records:
            assert r["timestamp"] <= max_allowed, (
                f"Future timestamp: {r['timestamp']} > {max_allowed}"
            )


# =============================================================================
# Null / constraint validation
# =============================================================================

class TestConstraintValidation:
    """Tests for data integrity constraints."""

    def test_price_always_positive(
        self, coingecko_markets_response: list[dict[str, Any]]
    ) -> None:
        """price_usd must be > 0 for all valid records."""
        records = parse_market_data(coingecko_markets_response)
        for r in records:
            assert r["price_usd"] is not None
            assert r["price_usd"] > 0, f"Non-positive price: {r['price_usd']}"

    def test_coin_id_never_empty(
        self, coingecko_markets_response: list[dict[str, Any]]
    ) -> None:
        """coin_id must be non-empty for all valid records."""
        records = parse_market_data(coingecko_markets_response)
        for r in records:
            assert r["coin_id"], "Empty coin_id in parsed record"

    def test_missing_price_skipped(
        self, coingecko_missing_fields_response: list[dict[str, Any]]
    ) -> None:
        """Records with None price should be excluded."""
        records = parse_market_data(coingecko_missing_fields_response)
        for r in records:
            assert r["price_usd"] is not None

    def test_missing_coin_id_skipped(
        self, coingecko_missing_fields_response: list[dict[str, Any]]
    ) -> None:
        """Records with empty coin_id should be excluded."""
        records = parse_market_data(coingecko_missing_fields_response)
        for r in records:
            assert r["coin_id"] != ""

    def test_optional_fields_can_be_none(
        self, coingecko_markets_response: list[dict[str, Any]]
    ) -> None:
        """Optional fields (total_supply, max_supply) may be None without error."""
        records = parse_market_data(coingecko_markets_response)
        # Ethereum has total_supply=None in fixture
        eth = [r for r in records if r["coin_id"] == "ethereum"][0]
        assert eth["total_supply"] is None
        assert eth["max_supply"] is None

    def test_market_cap_non_negative(
        self, coingecko_markets_response: list[dict[str, Any]]
    ) -> None:
        """When present, market_cap should be >= 0."""
        records = parse_market_data(coingecko_markets_response)
        for r in records:
            if r["market_cap"] is not None:
                assert r["market_cap"] >= 0


# =============================================================================
# Deduplication
# =============================================================================

class TestDeduplication:
    """Tests for deduplication logic in data parsing."""

    def test_duplicate_input_produces_all_records(
        self, coingecko_markets_response: list[dict[str, Any]]
    ) -> None:
        """
        parse_market_data does NOT deduplicate — it returns all valid records.
        Deduplication is handled by PostgreSQL ON CONFLICT.
        """
        # Feed the same data twice
        doubled = coingecko_markets_response + coingecko_markets_response
        records = parse_market_data(doubled)
        assert len(records) == 6  # 3 coins x 2

    def test_records_have_consistent_keys(
        self, coingecko_markets_response: list[dict[str, Any]]
    ) -> None:
        """All records must have the same set of keys (schema consistency)."""
        records = parse_market_data(coingecko_markets_response)
        if not records:
            pytest.skip("No records parsed")

        expected_keys = set(records[0].keys())
        for r in records:
            assert set(r.keys()) == expected_keys, (
                f"Key mismatch: {set(r.keys()) - expected_keys}"
            )
