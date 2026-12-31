"""
Transformation logic tests.

Tests the pure-Python transformation functions that mirror
the dbt mart logic: market regime classification, sentiment
correlation helpers, and OHLCV aggregation.
"""

from __future__ import annotations

from datetime import datetime, timezone

import pytest

from streaming.stream_processor import WindowBuffer
from streaming.anomaly_detector import RollingStats


# =============================================================================
# Market Regime Classification (mirrors mart_market_regime.sql)
# =============================================================================

def classify_regime(return_24h: float, volatility_24h: float) -> str:
    """
    Pure-Python replica of the CASE logic in mart_market_regime.sql.

    Used to validate the SQL classification independently.
    """
    if return_24h > 2 and volatility_24h < 5:
        return "Bull"
    elif return_24h < -2 and volatility_24h < 5:
        return "Bear"
    elif return_24h > 0 and volatility_24h >= 5:
        return "Volatile Bull"
    elif return_24h <= 0 and volatility_24h >= 5:
        return "Volatile Bear"
    elif abs(return_24h) <= 2 and volatility_24h < 3:
        return "Sideways"
    else:
        return "Sideways"


class TestMarketRegimeClassification:
    """Tests for the market regime classification logic."""

    def test_bull_regime(self) -> None:
        assert classify_regime(return_24h=5.0, volatility_24h=2.0) == "Bull"

    def test_bear_regime(self) -> None:
        assert classify_regime(return_24h=-5.0, volatility_24h=2.0) == "Bear"

    def test_volatile_bull(self) -> None:
        assert classify_regime(return_24h=3.0, volatility_24h=7.0) == "Volatile Bull"

    def test_volatile_bear(self) -> None:
        assert classify_regime(return_24h=-1.0, volatility_24h=8.0) == "Volatile Bear"

    def test_volatile_bear_zero_return(self) -> None:
        """Zero return with high volatility should be Volatile Bear."""
        assert classify_regime(return_24h=0.0, volatility_24h=6.0) == "Volatile Bear"

    def test_sideways_low_return_low_vol(self) -> None:
        assert classify_regime(return_24h=0.5, volatility_24h=1.5) == "Sideways"

    def test_sideways_negative_small_return(self) -> None:
        assert classify_regime(return_24h=-1.0, volatility_24h=2.0) == "Sideways"

    def test_boundary_bull_threshold(self) -> None:
        """return_24h exactly 2% is NOT Bull (needs > 2%)."""
        assert classify_regime(return_24h=2.0, volatility_24h=2.0) == "Sideways"

    def test_boundary_bear_threshold(self) -> None:
        """return_24h exactly -2% is NOT Bear (needs < -2%)."""
        assert classify_regime(return_24h=-2.0, volatility_24h=2.0) == "Sideways"

    def test_boundary_volatility_5pct(self) -> None:
        """volatility_24h exactly 5% makes it 'Volatile' category."""
        assert classify_regime(return_24h=3.0, volatility_24h=5.0) == "Volatile Bull"

    def test_all_valid_regimes(self) -> None:
        """All classification outputs must be one of the known regimes."""
        valid = {"Bull", "Bear", "Volatile Bull", "Volatile Bear", "Sideways"}
        test_cases = [
            (10, 1), (-10, 1), (1, 10), (-1, 10), (0, 0),
            (2.01, 4.99), (-2.01, 4.99), (0.01, 5), (-0.01, 5),
            (0, 2.99), (1.5, 3.5), (-1.5, 3.5),
        ]
        for ret, vol in test_cases:
            result = classify_regime(ret, vol)
            assert result in valid, f"Unknown regime '{result}' for ({ret}, {vol})"


# =============================================================================
# Sentiment Correlation Helpers
# =============================================================================

class TestSentimentDrivenFlag:
    """Tests for the is_sentiment_driven flag (|correlation| > 0.6)."""

    @staticmethod
    def is_sentiment_driven(correlation: float | None) -> bool:
        """Mirrors the SQL: ABS(COALESCE(correlation_7d, 0)) > 0.6"""
        return abs(correlation if correlation is not None else 0) > 0.6

    def test_strong_positive_correlation(self) -> None:
        assert self.is_sentiment_driven(0.8) is True

    def test_strong_negative_correlation(self) -> None:
        assert self.is_sentiment_driven(-0.75) is True

    def test_weak_correlation(self) -> None:
        assert self.is_sentiment_driven(0.3) is False

    def test_exactly_0_6_is_not_driven(self) -> None:
        """Boundary: exactly 0.6 is NOT sentiment-driven (needs > 0.6)."""
        assert self.is_sentiment_driven(0.6) is False

    def test_exactly_negative_0_6_is_not_driven(self) -> None:
        assert self.is_sentiment_driven(-0.6) is False

    def test_null_correlation_not_driven(self) -> None:
        """NULL correlation coalesces to 0, hence not driven."""
        assert self.is_sentiment_driven(None) is False

    def test_zero_correlation(self) -> None:
        assert self.is_sentiment_driven(0.0) is False


# =============================================================================
# OHLCV Aggregation from Trades
# =============================================================================

class TestOHLCVAggregation:
    """Tests for the WindowBuffer aggregation logic."""

    def test_single_trade_sets_all_prices(self) -> None:
        buf = WindowBuffer(pair="BTCUSDT", window_start_ms=1707500000000)
        buf.update(price=45000.0, quantity=1.0)

        assert buf.open_price == 45000.0
        assert buf.high_price == 45000.0
        assert buf.low_price == 45000.0
        assert buf.close_price == 45000.0
        assert buf.trade_count == 1

    def test_multi_trade_ohlcv(self) -> None:
        buf = WindowBuffer(pair="ETHUSDT", window_start_ms=1707500000000)
        prices = [2500.0, 2550.0, 2480.0, 2520.0]
        for p in prices:
            buf.update(price=p, quantity=0.5)

        assert buf.open_price == 2500.0
        assert buf.high_price == 2550.0
        assert buf.low_price == 2480.0
        assert buf.close_price == 2520.0
        assert buf.trade_count == 4

    def test_vwap_calculation(self) -> None:
        buf = WindowBuffer(pair="BTCUSDT", window_start_ms=1707500000000)
        # Trade 1: 100 @ $45,000
        buf.update(price=45000.0, quantity=100.0)
        # Trade 2: 200 @ $45,300
        buf.update(price=45300.0, quantity=200.0)

        # VWAP = (45000*100 + 45300*200) / (100 + 200) = 13560000 / 300 = 45200
        expected_vwap = (45000.0 * 100 + 45300.0 * 200) / 300.0
        assert buf.vwap == pytest.approx(expected_vwap)

    def test_vwap_none_on_zero_volume(self) -> None:
        buf = WindowBuffer(pair="BTCUSDT", window_start_ms=1707500000000)
        assert buf.vwap is None

    def test_volume_accumulation(self) -> None:
        buf = WindowBuffer(pair="BTCUSDT", window_start_ms=1707500000000)
        buf.update(price=45000.0, quantity=1.5)
        buf.update(price=45100.0, quantity=2.3)
        buf.update(price=44900.0, quantity=0.7)

        assert buf.volume_sum == pytest.approx(4.5)

    def test_to_dict_complete_window(self) -> None:
        buf = WindowBuffer(pair="BTCUSDT", window_start_ms=1707500000000)
        buf.update(price=45000.0, quantity=1.0)
        buf.update(price=45500.0, quantity=2.0)

        d = buf.to_dict(is_partial=False)
        assert d["pair"] == "BTCUSDT"
        assert d["is_partial"] is False
        assert d["open_price"] == 45000.0
        assert d["close_price"] == 45500.0
        assert d["volume"] == 3.0
        assert d["trade_count"] == 2

    def test_to_dict_partial_window(self) -> None:
        buf = WindowBuffer(pair="BTCUSDT", window_start_ms=1707500000000)
        buf.update(price=45000.0, quantity=1.0)

        d = buf.to_dict(is_partial=True)
        assert d["is_partial"] is True

    def test_window_start_datetime(self) -> None:
        ms = 1707500000000
        buf = WindowBuffer(pair="BTCUSDT", window_start_ms=ms)

        expected = datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc)
        assert buf.window_start_dt == expected


# =============================================================================
# Rolling Statistics for Anomaly Detection
# =============================================================================

class TestRollingStatsForTransformations:
    """Tests verifying rolling stats are correctly computed for anomaly-based transforms."""

    def test_mean_of_uniform_values(self) -> None:
        stats = RollingStats(pair="BTCUSDT")
        for _ in range(20):
            stats.add(100.0)
        assert stats.mean == pytest.approx(100.0)

    def test_stddev_of_uniform_values(self) -> None:
        stats = RollingStats(pair="BTCUSDT")
        for _ in range(20):
            stats.add(100.0)
        assert stats.stddev == pytest.approx(0.0, abs=1e-10)

    def test_deviation_pct(self) -> None:
        stats = RollingStats(pair="BTCUSDT")
        for _ in range(10):
            stats.add(100.0)
        stats.add(150.0)
        # deviation = (150 - mean) / mean * 100
        # Mean after 11 values (10x100 + 1x150) / 11 ~= 104.545
        # deviation = (150 - 104.545) / 104.545 * 100 ~= 43.48%
        assert stats.deviation_pct > 40.0

    def test_rolling_window_eviction(self) -> None:
        stats = RollingStats(pair="BTCUSDT")
        stats.volumes = stats.volumes.__class__(maxlen=5)  # Small window
        for v in [10, 20, 30, 40, 50]:
            stats.add(v)
        assert stats.count == 5
        # Adding one more evicts the oldest (10)
        stats.add(60)
        assert stats.count == 5
        assert stats.mean == pytest.approx((20 + 30 + 40 + 50 + 60) / 5.0)
