"""
Tests for 1-minute OHLCV aggregation logic.

Tests cover:
- Correct OHLCV computation from raw trades
- VWAP calculation
- Trade count
- Window boundary detection
- Partial window handling
- Edge cases (single trade, zero volume)
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

import pytest

from streaming.stream_processor import WindowBuffer


class TestWindowBuffer:
    """Tests for the WindowBuffer data structure."""

    def test_single_trade(self) -> None:
        """A single trade should set open=high=low=close."""
        buf = WindowBuffer(pair="BTCUSDT", window_start_ms=1707500000000)
        buf.update(price=45000.0, quantity=0.1)

        assert buf.open_price == 45000.0
        assert buf.high_price == 45000.0
        assert buf.low_price == 45000.0
        assert buf.close_price == 45000.0
        assert buf.volume_sum == 0.1
        assert buf.trade_count == 1

    def test_ohlcv_from_multiple_trades(self, sample_trades: list[dict[str, Any]]) -> None:
        """10 trades should produce correct OHLCV values."""
        buf = WindowBuffer(pair="BTCUSDT", window_start_ms=1707500000000)

        for trade in sample_trades:
            buf.update(price=float(trade["p"]), quantity=float(trade["q"]))

        # Open = first trade price
        assert buf.open_price == 45000.00

        # Close = last trade price
        assert buf.close_price == 45080.00

        # High = max price
        assert buf.high_price == 45300.00

        # Low = min price
        assert buf.low_price == 44800.00

        # Trade count = 10
        assert buf.trade_count == 10

        # Volume = sum of all quantities
        expected_volume = 0.100 + 0.200 + 0.050 + 0.300 + 0.150 + 0.080 + 0.400 + 0.120 + 0.060 + 0.250
        assert abs(buf.volume_sum - expected_volume) < 1e-10

    def test_vwap_calculation(self) -> None:
        """VWAP should be sum(price*qty) / sum(qty)."""
        buf = WindowBuffer(pair="BTCUSDT", window_start_ms=1707500000000)

        # Two trades: 100@10, 200@20 -> VWAP = (100*10 + 200*20) / (10+20) = 5000/30 = 166.67
        buf.update(price=100.0, quantity=10.0)
        buf.update(price=200.0, quantity=20.0)

        expected_vwap = (100.0 * 10.0 + 200.0 * 20.0) / (10.0 + 20.0)
        assert abs(buf.vwap - expected_vwap) < 1e-10

    def test_vwap_zero_volume(self) -> None:
        """VWAP should be None when volume is zero."""
        buf = WindowBuffer(pair="BTCUSDT", window_start_ms=1707500000000)
        assert buf.vwap is None

    def test_to_dict(self) -> None:
        """to_dict should produce a complete record dict."""
        buf = WindowBuffer(pair="BTCUSDT", window_start_ms=1707500000000)
        buf.update(price=45000.0, quantity=0.5)
        buf.update(price=46000.0, quantity=0.3)

        record = buf.to_dict(is_partial=False)

        assert record["pair"] == "BTCUSDT"
        assert record["open_price"] == 45000.0
        assert record["close_price"] == 46000.0
        assert record["high_price"] == 46000.0
        assert record["low_price"] == 45000.0
        assert record["volume"] == 0.8
        assert record["trade_count"] == 2
        assert record["is_partial"] is False
        assert isinstance(record["window_start"], datetime)
        assert record["window_start"].tzinfo is not None

    def test_partial_flag(self) -> None:
        """Partial windows should be flagged correctly."""
        buf = WindowBuffer(pair="BTCUSDT", window_start_ms=1707500000000)
        buf.update(price=45000.0, quantity=0.1)

        partial = buf.to_dict(is_partial=True)
        assert partial["is_partial"] is True

        complete = buf.to_dict(is_partial=False)
        assert complete["is_partial"] is False

    def test_window_start_datetime(self) -> None:
        """window_start_dt should return correct UTC datetime."""
        # 1707500000000 ms = 2024-02-09 18:13:20 UTC
        buf = WindowBuffer(pair="BTCUSDT", window_start_ms=1707500000000)
        dt = buf.window_start_dt

        assert dt.tzinfo == timezone.utc
        assert dt.year == 2024
        assert dt.month == 2
        assert dt.day == 9


class TestStreamProcessorWindowLogic:
    """Tests for window boundary detection logic."""

    def test_floor_to_minute(self) -> None:
        """Timestamps should be floored to the nearest 60-second boundary."""
        from streaming.stream_processor import StreamProcessor

        processor = StreamProcessor.__new__(StreamProcessor)
        processor._window_ms = 60000  # 60 seconds

        # Use a timestamp that is a known minute boundary
        # 1707480000000 = 2024-02-09T16:00:00Z (exact minute)
        assert processor._floor_to_window(1707480025000) == 1707480000000

        # 1707480059999 ms -> should still floor to 1707480000000
        assert processor._floor_to_window(1707480059999) == 1707480000000

        # 1707480060000 ms -> should floor to 1707480060000 (next minute)
        assert processor._floor_to_window(1707480060000) == 1707480060000

    def test_floor_exact_boundary(self) -> None:
        """Timestamps exactly on a boundary should stay."""
        from streaming.stream_processor import StreamProcessor

        processor = StreamProcessor.__new__(StreamProcessor)
        processor._window_ms = 60000

        assert processor._floor_to_window(1707480000000) == 1707480000000
