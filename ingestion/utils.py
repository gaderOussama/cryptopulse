"""
Ingestion utilities: rate limiting, retry logic, and structured logging.

Provides reusable components for all API clients in the ingestion layer.
"""

from __future__ import annotations

import asyncio
import functools
import logging
import os
import random
import time
import uuid
from collections.abc import Callable
from typing import Any, TypeVar

import structlog

# =============================================================================
# Structured Logging Configuration
# =============================================================================

_LOG_LEVELS = {
    "DEBUG": logging.DEBUG,
    "INFO": logging.INFO,
    "WARNING": logging.WARNING,
    "ERROR": logging.ERROR,
    "CRITICAL": logging.CRITICAL,
}


def configure_logging(service_name: str = "cryptopulse") -> None:
    """
    Configure structlog for JSON-structured logging.

    Call once at service startup. All subsequent structlog.get_logger()
    calls will produce JSON logs with correlation IDs.

    The log level can be set via the LOG_LEVEL environment variable
    (DEBUG, INFO, WARNING, ERROR, CRITICAL). Defaults to DEBUG (0).
    """
    log_level = _LOG_LEVELS.get(
        os.environ.get("LOG_LEVEL", "DEBUG").upper(), logging.DEBUG
    )
    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso", utc=True),
            structlog.processors.StackInfoRenderer(),
            structlog.processors.format_exc_info,
            structlog.processors.JSONRenderer(),
        ],
        wrapper_class=structlog.make_filtering_bound_logger(log_level),
        context_class=dict,
        logger_factory=structlog.PrintLoggerFactory(),
        cache_logger_on_first_use=True,
    )


def get_logger(component: str, **initial_context: Any) -> structlog.BoundLogger:
    """Get a logger bound with component name and correlation ID."""
    return structlog.get_logger(
        component=component,
        correlation_id=str(uuid.uuid4())[:8],
        **initial_context,
    )


# =============================================================================
# Rate Limiter
# =============================================================================


class RateLimiter:
    """
    Token-bucket rate limiter for API calls.

    Allows `max_calls` calls per `period` seconds. When the limit is reached,
    `acquire()` blocks until a token is available.

    Usage:
        limiter = RateLimiter(max_calls=25, period=60.0)
        async with limiter:
            await make_api_call()
    """

    def __init__(self, max_calls: int, period: float = 60.0) -> None:
        self._max_calls = max_calls
        self._period = period
        self._semaphore = asyncio.Semaphore(max_calls)
        self._timestamps: list[float] = []
        self._lock = asyncio.Lock()

    async def acquire(self) -> None:
        """Acquire a rate limit token, blocking if necessary."""
        while True:
            async with self._lock:
                now = time.monotonic()
                # Remove timestamps outside the current window
                self._timestamps = [
                    t for t in self._timestamps if now - t < self._period
                ]
                if len(self._timestamps) < self._max_calls:
                    self._timestamps.append(now)
                    return
                # Calculate wait time until the oldest token expires
                wait_time = self._period - (now - self._timestamps[0])

            await asyncio.sleep(wait_time + 0.1)  # Small buffer

    async def __aenter__(self) -> "RateLimiter":
        await self.acquire()
        return self

    async def __aexit__(self, *args: Any) -> None:
        pass


# =============================================================================
# Retry Decorator
# =============================================================================

T = TypeVar("T")


def retry_async(
    max_retries: int = 3,
    base_delay: float = 30.0,
    max_delay: float = 120.0,
    jitter: bool = True,
    retry_on: tuple[type[Exception], ...] = (Exception,),
) -> Callable:
    """
    Async retry decorator with exponential backoff.

    Args:
        max_retries: Maximum number of retry attempts.
        base_delay: Initial delay between retries in seconds.
        max_delay: Maximum delay between retries.
        jitter: Add random jitter to prevent thundering herd.
        retry_on: Tuple of exception types to retry on.
    """

    def decorator(func: Callable) -> Callable:
        @functools.wraps(func)
        async def wrapper(*args: Any, **kwargs: Any) -> Any:
            logger = structlog.get_logger(component="retry")
            last_exception = None

            for attempt in range(1, max_retries + 2):  # +1 for initial attempt
                try:
                    return await func(*args, **kwargs)
                except retry_on as e:
                    last_exception = e
                    if attempt > max_retries:
                        logger.error(
                            "max_retries_exceeded",
                            function=func.__name__,
                            attempt=attempt,
                            error=str(e),
                        )
                        raise

                    delay = min(base_delay * (2 ** (attempt - 1)), max_delay)
                    if jitter:
                        delay += random.uniform(0, delay * 0.1)

                    logger.warning(
                        "retry_attempt",
                        function=func.__name__,
                        attempt=attempt,
                        max_retries=max_retries,
                        delay_seconds=round(delay, 1),
                        error=str(e),
                    )
                    await asyncio.sleep(delay)

            raise last_exception  # type: ignore[misc]

        return wrapper

    return decorator


def retry_sync(
    max_retries: int = 3,
    base_delay: float = 10.0,
    max_delay: float = 60.0,
    jitter: bool = True,
    retry_on: tuple[type[Exception], ...] = (Exception,),
) -> Callable:
    """Synchronous retry decorator with exponential backoff."""

    def decorator(func: Callable) -> Callable:
        @functools.wraps(func)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            logger = structlog.get_logger(component="retry")
            last_exception = None

            for attempt in range(1, max_retries + 2):
                try:
                    return func(*args, **kwargs)
                except retry_on as e:
                    last_exception = e
                    if attempt > max_retries:
                        logger.error(
                            "max_retries_exceeded",
                            function=func.__name__,
                            attempt=attempt,
                            error=str(e),
                        )
                        raise

                    delay = min(base_delay * (2 ** (attempt - 1)), max_delay)
                    if jitter:
                        delay += random.uniform(0, delay * 0.1)

                    logger.warning(
                        "retry_attempt",
                        function=func.__name__,
                        attempt=attempt,
                        delay_seconds=round(delay, 1),
                        error=str(e),
                    )
                    time.sleep(delay)

            raise last_exception  # type: ignore[misc]

        return wrapper

    return decorator


# =============================================================================
# Coin Configuration
# =============================================================================


def get_tracked_coins() -> list[str]:
    """Get the list of CoinGecko coin IDs to track from environment."""
    coins_str = os.environ.get(
        "TRACKED_COINS",
        "bitcoin,ethereum,solana,binancecoin,ripple,cardano,dogecoin,avalanche-2,polkadot,chainlink",
    )
    return [c.strip() for c in coins_str.split(",") if c.strip()]


def get_binance_pairs() -> list[str]:
    """Get the list of Binance trading pairs from environment."""
    pairs_str = os.environ.get(
        "BINANCE_PAIRS",
        "btcusdt,ethusdt,solusdt,bnbusdt,xrpusdt,adausdt,dogeusdt,avaxusdt,dotusdt,linkusdt",
    )
    return [p.strip().lower() for p in pairs_str.split(",") if p.strip()]
