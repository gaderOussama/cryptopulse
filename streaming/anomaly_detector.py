"""
Volume anomaly detection for streaming trades.

Maintains a rolling 1-hour window of 1-minute volume values per pair.
Flags any minute where volume exceeds mean + 3*stddev as an anomaly.
Anomalies are written to warehouse.fact_volume_anomalies.
"""

from __future__ import annotations

import math
import os
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

import structlog
from sqlalchemy import text
from sqlalchemy.engine import Engine

logger = structlog.get_logger(component="anomaly_detector")


@dataclass
class RollingStats:
    """Rolling statistics for a single trading pair's volume."""

    pair: str
    window_size: int = 60  # Number of 1-minute windows (60 = 1 hour)
    volumes: deque[float] = field(default_factory=lambda: deque(maxlen=60))
    _sum: float = 0.0
    _sum_sq: float = 0.0

    def add(self, volume: float) -> None:
        """Add a new volume observation."""
        if len(self.volumes) == self.volumes.maxlen:
            # Remove the oldest value from running sums
            oldest = self.volumes[0]
            self._sum -= oldest
            self._sum_sq -= oldest * oldest

        self.volumes.append(volume)
        self._sum += volume
        self._sum_sq += volume * volume

    @property
    def count(self) -> int:
        return len(self.volumes)

    @property
    def mean(self) -> float:
        if self.count == 0:
            return 0.0
        return self._sum / self.count

    @property
    def stddev(self) -> float:
        if self.count < 2:
            return 0.0
        variance = (self._sum_sq / self.count) - (self.mean ** 2)
        # Guard against floating point errors yielding negative variance
        return math.sqrt(max(0.0, variance))

    def is_anomaly(self, volume: float, threshold: float = 3.0) -> bool:
        """
        Check if a volume value is anomalous.

        Requires at least 10 observations for statistical significance.
        """
        if self.count < 10:
            return False
        if self.stddev == 0:
            return False
        return volume > self.mean + threshold * self.stddev

    @property
    def deviation_pct(self) -> float:
        """How far the latest volume deviates from the mean, as a percentage."""
        if self.count == 0 or self.mean == 0:
            return 0.0
        latest = self.volumes[-1]
        return ((latest - self.mean) / self.mean) * 100.0


ANOMALY_INSERT_SQL = text("""
    INSERT INTO warehouse.fact_volume_anomalies
        (pair, detected_at, window_start, volume, mean_volume,
         stddev_volume, deviation_pct, nearest_news_event)
    VALUES
        (:pair, :detected_at, :window_start, :volume, :mean_volume,
         :stddev_volume, :deviation_pct, :nearest_news_event)
""")

NEAREST_NEWS_SQL = text("""
    SELECT
        coin_id || ': ' || COALESCE(dominant_source, 'unknown') ||
        ' (sentiment=' || avg_sentiment::text || ')' AS event_summary
    FROM warehouse.fact_sentiment
    WHERE window_start BETWEEN :window_start - INTERVAL '30 minutes'
                         AND :window_start + INTERVAL '30 minutes'
    ORDER BY ABS(EXTRACT(EPOCH FROM window_start - :window_start))
    LIMIT 1
""")


class AnomalyDetector:
    """
    Volume anomaly detector.

    Maintains per-pair rolling statistics and flags spikes.
    """

    def __init__(self) -> None:
        self._threshold = float(
            os.environ.get("ANOMALY_STDDEV_THRESHOLD", "3.0")
        )
        window_minutes = int(
            os.environ.get("ANOMALY_ROLLING_WINDOW_MINUTES", "60")
        )
        self._stats: dict[str, RollingStats] = {}
        self._window_size = window_minutes
        self._total_anomalies = 0

    def _get_stats(self, pair: str) -> RollingStats:
        """Get or create rolling stats for a pair."""
        if pair not in self._stats:
            self._stats[pair] = RollingStats(
                pair=pair,
                window_size=self._window_size,
            )
            self._stats[pair].volumes = deque(maxlen=self._window_size)
        return self._stats[pair]

    def check_and_record(
        self,
        pair: str,
        window_start: datetime,
        volume: float,
        engine: Engine,
    ) -> bool:
        """
        Check if a 1-minute volume is anomalous and record if so.

        Args:
            pair: Trading pair (e.g., "BTCUSDT").
            window_start: Start of the 1-minute window.
            volume: Total volume for the window.
            engine: SQLAlchemy engine for database writes.

        Returns:
            True if anomaly was detected.
        """
        stats = self._get_stats(pair)
        is_anomaly = stats.is_anomaly(volume, self._threshold)

        if is_anomaly:
            self._record_anomaly(
                pair=pair,
                window_start=window_start,
                volume=volume,
                stats=stats,
                engine=engine,
            )
            self._total_anomalies += 1

            logger.warning(
                "volume_anomaly_detected",
                pair=pair,
                volume=round(volume, 8),
                mean=round(stats.mean, 8),
                stddev=round(stats.stddev, 8),
                deviation_pct=round(stats.deviation_pct, 2),
            )

        # Add the volume AFTER checking (so current value is compared against history)
        stats.add(volume)

        return is_anomaly

    def _record_anomaly(
        self,
        pair: str,
        window_start: datetime,
        volume: float,
        stats: RollingStats,
        engine: Engine,
    ) -> None:
        """Write an anomaly record to PostgreSQL."""
        now = datetime.now(timezone.utc)

        # Try to find the nearest news event (best-effort)
        nearest_news: str | None = None
        try:
            with engine.connect() as conn:
                result = conn.execute(
                    NEAREST_NEWS_SQL, {"window_start": window_start}
                )
                row = result.fetchone()
                if row:
                    nearest_news = row[0]
        except Exception:
            pass  # Non-critical; log without news context

        try:
            with engine.begin() as conn:
                conn.execute(
                    ANOMALY_INSERT_SQL,
                    {
                        "pair": pair,
                        "detected_at": now,
                        "window_start": window_start,
                        "volume": volume,
                        "mean_volume": stats.mean,
                        "stddev_volume": stats.stddev,
                        "deviation_pct": round(
                            ((volume - stats.mean) / stats.mean * 100)
                            if stats.mean > 0
                            else 0.0,
                            2,
                        ),
                        "nearest_news_event": nearest_news,
                    },
                )
        except Exception as e:
            logger.error("anomaly_record_failed", pair=pair, error=str(e))

    @property
    def total_anomalies(self) -> int:
        return self._total_anomalies
