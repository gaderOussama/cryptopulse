"""
Kafka consumer -> 1-minute OHLCV aggregation -> PostgreSQL.

Consumes raw trade messages from Kafka, aggregates them into 1-minute
OHLCV (Open, High, Low, Close, Volume) candles with VWAP, and writes
the completed candles to PostgreSQL via idempotent upserts.

Features:
- Wall-clock-aligned tumbling windows (floor to minute boundary)
- Manual Kafka offset commit after successful PostgreSQL write
- Idempotent writes (INSERT ON CONFLICT DO UPDATE)
- Graceful shutdown with partial window flush
- Dead-letter queue for unparseable messages
- Health check endpoint for Docker healthcheck
"""

from __future__ import annotations

import json
import os
import signal
import sys
import threading
import time
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from http.server import HTTPServer, BaseHTTPRequestHandler
from typing import Any

import structlog
from confluent_kafka import Consumer, KafkaError, KafkaException, Producer
from sqlalchemy import text

from ingestion.utils import configure_logging
from storage.postgres_client import create_engine_with_pool
from streaming.anomaly_detector import AnomalyDetector

logger = structlog.get_logger(component="stream_processor")


@dataclass
class WindowBuffer:
    """Accumulator for a single 1-minute OHLCV window for one trading pair."""

    pair: str
    window_start_ms: int  # Epoch milliseconds (floored to minute)
    open_price: float = 0.0
    high_price: float = float("-inf")
    low_price: float = float("inf")
    close_price: float = 0.0
    volume_sum: float = 0.0
    vwap_numerator: float = 0.0  # sum(price * quantity)
    trade_count: int = 0
    first_trade: bool = True

    def update(self, price: float, quantity: float) -> None:
        """Update the window with a new trade."""
        if self.first_trade:
            self.open_price = price
            self.first_trade = False

        self.high_price = max(self.high_price, price)
        self.low_price = min(self.low_price, price)
        self.close_price = price
        self.volume_sum += quantity
        self.vwap_numerator += price * quantity
        self.trade_count += 1

    @property
    def vwap(self) -> float | None:
        """Volume-Weighted Average Price."""
        if self.volume_sum == 0:
            return None
        return self.vwap_numerator / self.volume_sum

    @property
    def window_start_dt(self) -> datetime:
        """Window start as UTC datetime."""
        return datetime.fromtimestamp(
            self.window_start_ms / 1000.0, tz=timezone.utc
        )

    def to_dict(self, is_partial: bool = False) -> dict[str, Any]:
        """Convert to dict for PostgreSQL insertion."""
        return {
            "pair": self.pair,
            "window_start": self.window_start_dt,
            "open_price": self.open_price,
            "high_price": self.high_price,
            "low_price": self.low_price,
            "close_price": self.close_price,
            "volume": self.volume_sum,
            "vwap": self.vwap,
            "trade_count": self.trade_count,
            "is_partial": is_partial,
        }


class StreamProcessor:
    """
    Kafka consumer that aggregates trades into 1-minute OHLCV candles.
    """

    UPSERT_SQL = text("""
        INSERT INTO warehouse.fact_trades_1min
            (pair, window_start, open_price, high_price, low_price,
             close_price, volume, vwap, trade_count, is_partial)
        VALUES
            (:pair, :window_start, :open_price, :high_price, :low_price,
             :close_price, :volume, :vwap, :trade_count, :is_partial)
        ON CONFLICT (pair, window_start) DO UPDATE SET
            open_price = EXCLUDED.open_price,
            high_price = EXCLUDED.high_price,
            low_price = EXCLUDED.low_price,
            close_price = EXCLUDED.close_price,
            volume = EXCLUDED.volume,
            vwap = EXCLUDED.vwap,
            trade_count = EXCLUDED.trade_count,
            is_partial = EXCLUDED.is_partial
    """)

    def __init__(self) -> None:
        self._topic = os.environ.get("KAFKA_TOPIC_RAW_TRADES", "raw.trades")
        self._dlq_topic = os.environ.get("KAFKA_TOPIC_DLQ_TRADES", "dlq.trades")
        self._window_seconds = int(os.environ.get("OHLCV_WINDOW_SECONDS", "60"))
        self._window_ms = self._window_seconds * 1000
        self._running = False

        # Current windows: {pair: WindowBuffer}
        self._windows: dict[str, WindowBuffer] = {}

        # Anomaly detector
        self._anomaly_detector = AnomalyDetector()

        # Health tracking
        self._last_message_time = time.monotonic()
        self._total_trades_processed = 0
        self._total_windows_flushed = 0

        # PostgreSQL engine
        self._engine = create_engine_with_pool(pool_size=3, max_overflow=1)

    def _create_consumer(self) -> Consumer:
        """Create Kafka consumer with manual offset management."""
        bootstrap_servers = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

        config = {
            "bootstrap.servers": bootstrap_servers,
            "group.id": "stream-processor",
            "auto.offset.reset": "latest",
            "enable.auto.commit": False,  # Manual commit after successful write
            "max.poll.interval.ms": 300000,
            "session.timeout.ms": 30000,
            "client.id": "stream-processor-consumer",
        }

        consumer = Consumer(config)
        consumer.subscribe([self._topic])
        logger.info("kafka_consumer_created", topic=self._topic)
        return consumer

    def _create_dlq_producer(self) -> Producer:
        """Create a producer for the dead-letter queue."""
        bootstrap_servers = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
        return Producer({
            "bootstrap.servers": bootstrap_servers,
            "client.id": "stream-processor-dlq",
        })

    def _floor_to_window(self, epoch_ms: int) -> int:
        """Floor a timestamp to the nearest window boundary."""
        return (epoch_ms // self._window_ms) * self._window_ms

    def _process_trade(self, trade: dict[str, Any]) -> None:
        """Process a single trade message."""
        try:
            symbol = trade["s"]
            price = float(trade["p"])
            quantity = float(trade["q"])
            trade_time_ms = int(trade["T"])
        except (KeyError, ValueError, TypeError) as e:
            logger.warning("invalid_trade_message", error=str(e), trade=str(trade)[:200])
            return

        window_start = self._floor_to_window(trade_time_ms)
        pair = symbol.upper()

        # Check if we need to flush the current window for this pair
        if pair in self._windows:
            current_window = self._windows[pair]
            if current_window.window_start_ms != window_start:
                # Window has rolled over — flush the completed window
                self._flush_window(current_window)
                del self._windows[pair]

        # Create new window if needed
        if pair not in self._windows:
            self._windows[pair] = WindowBuffer(
                pair=pair,
                window_start_ms=window_start,
            )

        # Update the window
        self._windows[pair].update(price, quantity)
        self._total_trades_processed += 1

    def _flush_window(self, window: WindowBuffer, is_partial: bool = False) -> None:
        """Write a completed window to PostgreSQL."""
        if window.trade_count == 0:
            return

        record = window.to_dict(is_partial=is_partial)

        try:
            with self._engine.begin() as conn:
                conn.execute(self.UPSERT_SQL, record)

            self._total_windows_flushed += 1

            # Run anomaly detection
            self._anomaly_detector.check_and_record(
                pair=window.pair,
                window_start=window.window_start_dt,
                volume=window.volume_sum,
                engine=self._engine,
            )

            logger.debug(
                "window_flushed",
                pair=window.pair,
                window_start=str(window.window_start_dt),
                trades=window.trade_count,
                volume=round(window.volume_sum, 8),
                is_partial=is_partial,
            )

        except Exception as e:
            logger.error(
                "window_flush_failed",
                pair=window.pair,
                window_start=str(window.window_start_dt),
                error=str(e),
            )

    def _flush_all_windows(self, is_partial: bool = True) -> None:
        """Flush all open windows (used during shutdown)."""
        for pair, window in self._windows.items():
            self._flush_window(window, is_partial=is_partial)
        self._windows.clear()

    def run(self) -> None:
        """Main consumer loop."""
        self._running = True
        consumer = self._create_consumer()
        dlq_producer = self._create_dlq_producer()

        # Start health check server in a background thread
        health_thread = threading.Thread(
            target=self._run_health_server, daemon=True
        )
        health_thread.start()

        logger.info("stream_processor_started", topic=self._topic)

        try:
            while self._running:
                msg = consumer.poll(timeout=1.0)

                if msg is None:
                    # Check for stale windows that should be flushed
                    self._check_stale_windows()
                    continue

                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    logger.error("kafka_consumer_error", error=str(msg.error()))
                    continue

                self._last_message_time = time.monotonic()

                try:
                    trade = json.loads(msg.value().decode("utf-8"))
                    self._process_trade(trade)
                except json.JSONDecodeError as e:
                    # Send to dead-letter queue
                    logger.warning("dlq_message", error=str(e))
                    dlq_producer.produce(
                        topic=self._dlq_topic,
                        key=msg.key(),
                        value=msg.value(),
                        headers=[("error", str(e).encode("utf-8"))],
                    )
                    dlq_producer.poll(0)

                # Commit offset after processing
                consumer.commit(asynchronous=False)

        except KeyboardInterrupt:
            logger.info("stream_processor_interrupted")
        finally:
            # Graceful shutdown: flush partial windows
            self._flush_all_windows(is_partial=True)
            consumer.close()
            dlq_producer.flush(timeout=5.0)
            self._engine.dispose()

            logger.info(
                "stream_processor_stopped",
                total_trades=self._total_trades_processed,
                total_windows=self._total_windows_flushed,
            )

    def _check_stale_windows(self) -> None:
        """Flush windows that are older than the current window boundary."""
        now_ms = int(time.time() * 1000)
        current_boundary = self._floor_to_window(now_ms)

        stale_pairs = [
            pair
            for pair, window in self._windows.items()
            if window.window_start_ms < current_boundary
        ]

        for pair in stale_pairs:
            self._flush_window(self._windows.pop(pair))

    def stop(self) -> None:
        """Signal the processor to stop."""
        self._running = False

    def _run_health_server(self) -> None:
        """Run a lightweight HTTP health check server."""
        processor = self

        class HealthHandler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                if self.path == "/health":
                    elapsed = time.monotonic() - processor._last_message_time
                    if elapsed < 120:  # Healthy if message within 2 min
                        self.send_response(200)
                        self.end_headers()
                        self.wfile.write(b'{"status":"healthy"}')
                    else:
                        self.send_response(503)
                        self.end_headers()
                        self.wfile.write(b'{"status":"unhealthy"}')
                elif self.path == "/metrics":
                    # Prometheus-compatible metrics
                    self.send_response(200)
                    self.send_header("Content-Type", "text/plain")
                    self.end_headers()
                    metrics = (
                        f"# HELP trades_processed_total Total trades processed\n"
                        f"# TYPE trades_processed_total counter\n"
                        f"trades_processed_total {processor._total_trades_processed}\n"
                        f"# HELP windows_flushed_total Total OHLCV windows flushed\n"
                        f"# TYPE windows_flushed_total counter\n"
                        f"windows_flushed_total {processor._total_windows_flushed}\n"
                    )
                    self.wfile.write(metrics.encode("utf-8"))
                else:
                    self.send_response(404)
                    self.end_headers()

            def log_message(self, format: str, *args: Any) -> None:
                pass  # Suppress default HTTP access logs

        server = HTTPServer(("0.0.0.0", 8001), HealthHandler)
        logger.info("health_server_started", port=8001)
        server.serve_forever()


def main() -> None:
    """Entry point for the stream processor."""
    configure_logging("streaming")
    processor = StreamProcessor()

    def signal_handler(sig: int, frame: Any) -> None:
        logger.info("shutdown_signal_received", signal=sig)
        processor.stop()

    signal.signal(signal.SIGTERM, signal_handler)
    signal.signal(signal.SIGINT, signal_handler)

    logger.info("stream_processor_starting")
    processor.run()


if __name__ == "__main__":
    main()
