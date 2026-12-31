"""
Binance WebSocket -> Kafka producer.

Connects to Binance combined trade streams for all configured pairs,
receives real-time trade messages, and produces them to the Kafka
'raw.trades' topic.

Features:
- Combined stream (single WebSocket for all pairs)
- Automatic reconnection with exponential backoff
- Idempotent Kafka producer (enable.idempotence=True)
- LZ4 compression for reduced network/disk usage
- Graceful shutdown on SIGTERM/SIGINT
"""

from __future__ import annotations

import asyncio
import json
import os
import signal
import sys
import time
from typing import Any

import structlog
from confluent_kafka import KafkaError, KafkaException, Producer

from ingestion.utils import configure_logging, get_binance_pairs

logger = structlog.get_logger(component="binance_producer")

# Binance combined stream URL
BINANCE_WS_BASE = "wss://stream.binance.com:9443/stream"

# Reconnection parameters
INITIAL_BACKOFF = 1.0
MAX_BACKOFF = 30.0
BACKOFF_MULTIPLIER = 2.0

# Heartbeat interval (seconds)
HEARTBEAT_INTERVAL = 30


class BinanceProducer:
    """
    Binance WebSocket -> Kafka producer.

    Connects to Binance combined trade stream, receives trade messages,
    and produces them to the 'raw.trades' Kafka topic.
    """

    def __init__(self) -> None:
        self._pairs = get_binance_pairs()
        self._topic = os.environ.get("KAFKA_TOPIC_RAW_TRADES", "raw.trades")
        self._running = False
        self._producer: Producer | None = None
        self._messages_produced = 0
        self._last_heartbeat = time.monotonic()

    def _create_producer(self) -> Producer:
        """Create an idempotent Kafka producer."""
        bootstrap_servers = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

        config = {
            "bootstrap.servers": bootstrap_servers,
            "enable.idempotence": True,
            "acks": "all",
            "retries": 5,
            "retry.backoff.ms": 1000,
            "linger.ms": 50,
            "batch.num.messages": 500,
            "compression.type": "lz4",
            "client.id": "binance-producer",
        }

        producer = Producer(config)
        logger.info("kafka_producer_created", bootstrap_servers=bootstrap_servers)
        return producer

    def _build_ws_url(self) -> str:
        """Build combined stream WebSocket URL."""
        streams = "/".join(f"{pair}@trade" for pair in self._pairs)
        return f"{BINANCE_WS_BASE}?streams={streams}"

    def _delivery_callback(self, err: KafkaError | None, msg: Any) -> None:
        """Callback for Kafka producer delivery reports."""
        if err is not None:
            logger.error(
                "kafka_delivery_failed",
                error=str(err),
                topic=msg.topic() if msg else "unknown",
            )
        else:
            self._messages_produced += 1

    async def _connect_and_consume(self) -> None:
        """Connect to Binance WebSocket and produce messages to Kafka."""
        from websockets.asyncio.client import connect

        ws_url = self._build_ws_url()
        logger.info("binance_ws_connecting", url=ws_url, pairs=self._pairs)

        async with connect(
            ws_url,
            ping_interval=20,
            ping_timeout=10,
            close_timeout=5,
            max_size=2**20,  # 1 MB max message size
        ) as ws:
            logger.info("binance_ws_connected", pairs_count=len(self._pairs))

            while self._running:
                try:
                    raw_msg = await asyncio.wait_for(ws.recv(), timeout=30.0)
                except asyncio.TimeoutError:
                    # No message received in 30s; Binance sends trades frequently
                    # so this likely indicates a connection issue
                    logger.warning("binance_ws_recv_timeout")
                    continue

                try:
                    message = json.loads(raw_msg)
                    trade_data = message.get("data", message)
                    symbol = trade_data.get("s", "UNKNOWN")

                    # Produce to Kafka with symbol as key (ensures per-pair ordering)
                    self._producer.produce(
                        topic=self._topic,
                        key=symbol.encode("utf-8"),
                        value=json.dumps(trade_data).encode("utf-8"),
                        callback=self._delivery_callback,
                    )

                    # Poll for delivery reports (non-blocking)
                    self._producer.poll(0)

                except json.JSONDecodeError as e:
                    logger.warning("binance_ws_invalid_json", error=str(e))
                except KafkaException as e:
                    logger.error("kafka_produce_error", error=str(e))
                except Exception as e:
                    logger.error("binance_ws_error", error=str(e), error_type=type(e).__name__)

                # Periodic heartbeat
                now = time.monotonic()
                if now - self._last_heartbeat >= HEARTBEAT_INTERVAL:
                    logger.info(
                        "binance_producer_heartbeat",
                        messages_produced=self._messages_produced,
                        pairs=len(self._pairs),
                    )
                    self._last_heartbeat = now

    async def run(self) -> None:
        """Main run loop with reconnection logic."""
        self._running = True
        self._producer = self._create_producer()
        backoff = INITIAL_BACKOFF

        while self._running:
            try:
                await self._connect_and_consume()
            except Exception as e:
                if not self._running:
                    break

                logger.warning(
                    "binance_ws_disconnected",
                    error=str(e),
                    error_type=type(e).__name__,
                    reconnect_delay=backoff,
                )

                await asyncio.sleep(backoff)
                backoff = min(backoff * BACKOFF_MULTIPLIER, MAX_BACKOFF)
            else:
                # Reset backoff on clean disconnect
                backoff = INITIAL_BACKOFF

        self._shutdown()

    def _shutdown(self) -> None:
        """Flush remaining Kafka messages and clean up."""
        logger.info(
            "binance_producer_shutting_down",
            total_messages_produced=self._messages_produced,
        )
        if self._producer:
            remaining = self._producer.flush(timeout=10.0)
            if remaining > 0:
                logger.warning("kafka_flush_incomplete", remaining_messages=remaining)
        logger.info("binance_producer_stopped")

    def stop(self) -> None:
        """Signal the producer to stop gracefully."""
        self._running = False


def main() -> None:
    """Entry point for the Binance producer process."""
    configure_logging("streaming")
    producer = BinanceProducer()

    # Register signal handlers for graceful shutdown
    def signal_handler(sig: int, frame: Any) -> None:
        logger.info("shutdown_signal_received", signal=sig)
        producer.stop()

    signal.signal(signal.SIGTERM, signal_handler)
    signal.signal(signal.SIGINT, signal_handler)

    logger.info("binance_producer_starting")
    asyncio.run(producer.run())


if __name__ == "__main__":
    main()
