"""
Tests for volume anomaly detection.

Tests cover:
- Normal volume NOT flagged
- Volume > mean + 3*stddev flagged correctly
- Insufficient data (< 10 observations) not flagged
- Rolling statistics accuracy
- Edge cases (zero stddev, identical volumes)
"""

from __future__ import annotations

import pytest

from streaming.anomaly_detector import RollingStats


class TestRollingStats:
    """Tests for the RollingStats data structure."""

    def test_mean_single_value(self) -> None:
        stats = RollingStats(pair="BTCUSDT")
        stats.add(100.0)
        assert stats.mean == 100.0

    def test_mean_multiple_values(self) -> None:
        stats = RollingStats(pair="BTCUSDT")
        for v in [100.0, 200.0, 300.0]:
            stats.add(v)
        assert abs(stats.mean - 200.0) < 1e-10

    def test_stddev_identical_values(self) -> None:
        """Identical values should have stddev = 0."""
        stats = RollingStats(pair="BTCUSDT")
        for _ in range(20):
            stats.add(100.0)
        assert abs(stats.stddev) < 1e-10

    def test_stddev_known_values(self) -> None:
        """Verify stddev against known data."""
        stats = RollingStats(pair="BTCUSDT")
        values = [10.0, 20.0, 30.0, 40.0, 50.0]
        for v in values:
            stats.add(v)

        # Population stddev of [10,20,30,40,50] = sqrt(200) ≈ 14.142
        import math
        expected_stddev = math.sqrt(200.0)
        assert abs(stats.stddev - expected_stddev) < 0.01

    def test_count(self) -> None:
        stats = RollingStats(pair="BTCUSDT")
        assert stats.count == 0
        stats.add(1.0)
        assert stats.count == 1
        for i in range(99):
            stats.add(float(i))
        # Window maxlen is 60, so count should be capped
        assert stats.count == 60

    def test_empty_mean(self) -> None:
        stats = RollingStats(pair="BTCUSDT")
        assert stats.mean == 0.0

    def test_empty_stddev(self) -> None:
        stats = RollingStats(pair="BTCUSDT")
        assert stats.stddev == 0.0


class TestAnomalyDetection:
    """Tests for the is_anomaly method."""

    def _build_stats(self, values: list[float]) -> RollingStats:
        """Helper to build a RollingStats with given values."""
        stats = RollingStats(pair="BTCUSDT")
        for v in values:
            stats.add(v)
        return stats

    def test_normal_volume_not_flagged(self) -> None:
        """Volume within normal range should NOT be flagged."""
        # 60 values with mean=100, small variation
        values = [100.0 + (i % 5) for i in range(60)]
        stats = self._build_stats(values)

        # Volume of 105 is within normal range
        assert not stats.is_anomaly(105.0, threshold=3.0)

    def test_spike_flagged(self) -> None:
        """Volume > mean + 3*stddev should be flagged."""
        # 60 values around 100 with stddev ~5
        values = [100.0 + (i % 10 - 5) for i in range(60)]
        stats = self._build_stats(values)

        mean = stats.mean
        stddev = stats.stddev

        # Value well above threshold
        spike_volume = mean + 4 * stddev
        assert stats.is_anomaly(spike_volume, threshold=3.0)

    def test_borderline_not_flagged(self) -> None:
        """Volume exactly at mean + 2.9*stddev should NOT be flagged with threshold=3."""
        values = [100.0 + (i % 10 - 5) for i in range(60)]
        stats = self._build_stats(values)

        mean = stats.mean
        stddev = stats.stddev

        borderline = mean + 2.9 * stddev
        assert not stats.is_anomaly(borderline, threshold=3.0)

    def test_insufficient_data_not_flagged(self) -> None:
        """Fewer than 10 observations should never flag anomalies."""
        stats = RollingStats(pair="BTCUSDT")
        for v in [100.0, 100.0, 100.0, 100.0, 100.0]:
            stats.add(v)

        # Even an extreme value should not be flagged with < 10 observations
        assert not stats.is_anomaly(10000.0, threshold=3.0)

    def test_zero_stddev_not_flagged(self) -> None:
        """If all values are identical (stddev=0), nothing should be flagged."""
        values = [100.0] * 60
        stats = self._build_stats(values)

        # Even a different value should not be flagged when stddev=0
        assert not stats.is_anomaly(200.0, threshold=3.0)

    def test_deviation_pct(self) -> None:
        """deviation_pct should correctly compute percentage deviation from mean."""
        stats = RollingStats(pair="BTCUSDT")
        for _ in range(10):
            stats.add(100.0)
        stats.add(200.0)  # 100% above mean

        assert abs(stats.deviation_pct - 83.33) < 5.0  # (200-109.09)/109.09*100 ~= 83.3%

    def test_rolling_window_evicts_old(self) -> None:
        """Window should evict oldest values when at capacity."""
        stats = RollingStats(pair="BTCUSDT")
        stats.volumes = __import__("collections").deque(maxlen=5)
        stats._sum = 0.0
        stats._sum_sq = 0.0

        # Fill with 5 values
        for v in [10.0, 20.0, 30.0, 40.0, 50.0]:
            stats.add(v)
        assert stats.count == 5
        assert abs(stats.mean - 30.0) < 1e-10

        # Add 6th value — oldest (10) should be evicted
        stats.add(60.0)
        assert stats.count == 5
        # New values: [20, 30, 40, 50, 60], mean = 40
        assert abs(stats.mean - 40.0) < 1e-10
