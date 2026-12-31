"""
NewsAPI client for batch news article ingestion.

Fetches crypto-related news articles from the /v2/everything endpoint.
Free tier: 100 requests/day, 100 results max per query, 24-hour lookback.
"""

from __future__ import annotations

import os
from datetime import datetime, timezone
from typing import Any

import httpx
import structlog

from ingestion.utils import retry_async

NEWSAPI_BASE_URL = "https://newsapi.org/v2"

logger = structlog.get_logger(component="newsapi")


class NewsAPIError(Exception):
    """Raised when the NewsAPI returns an error."""

    def __init__(self, status_code: int, message: str) -> None:
        self.status_code = status_code
        self.message = message
        super().__init__(f"NewsAPI error {status_code}: {message}")


class NewsAPIClient:
    """
    Async NewsAPI client.

    Usage:
        async with NewsAPIClient(api_key="...") as client:
            articles = await client.fetch_crypto_news()
    """

    def __init__(self, api_key: str | None = None) -> None:
        self._api_key = api_key or os.environ.get("NEWSAPI_KEY", "")
        if not self._api_key:
            logger.warning("newsapi_no_key", message="NEWSAPI_KEY not set")
        self._client: httpx.AsyncClient | None = None

    async def __aenter__(self) -> "NewsAPIClient":
        self._client = httpx.AsyncClient(
            base_url=NEWSAPI_BASE_URL,
            headers={"X-Api-Key": self._api_key},
            timeout=httpx.Timeout(30.0, connect=10.0),
        )
        return self

    async def __aexit__(self, *args: Any) -> None:
        if self._client:
            await self._client.aclose()

    @retry_async(
        max_retries=3,
        base_delay=10.0,
        max_delay=60.0,
        retry_on=(httpx.HTTPError, NewsAPIError),
    )
    async def fetch_crypto_news(
        self,
        query: str = "bitcoin OR ethereum OR crypto OR cryptocurrency",
        sort_by: str = "publishedAt",
        page_size: int = 100,
        language: str = "en",
    ) -> list[dict[str, Any]]:
        """
        Fetch crypto-related news articles.

        Args:
            query: Search query string.
            sort_by: Sort order (publishedAt, relevancy, popularity).
            page_size: Number of results (max 100 on free tier).
            language: Article language filter.

        Returns:
            List of article dicts.
        """
        assert self._client is not None, "Client not initialized. Use 'async with'."

        params = {
            "q": query,
            "sortBy": sort_by,
            "pageSize": page_size,
            "language": language,
        }

        response = await self._client.get("/everything", params=params)

        if response.status_code == 429:
            raise NewsAPIError(429, "Rate limit exceeded")
        if response.status_code == 401:
            raise NewsAPIError(401, "Invalid API key")
        if response.status_code != 200:
            raise NewsAPIError(response.status_code, response.text[:200])

        data = response.json()

        if data.get("status") != "ok":
            raise NewsAPIError(
                response.status_code,
                data.get("message", "Unknown error"),
            )

        articles = data.get("articles", [])

        logger.info(
            "newsapi_fetch_complete",
            total_results=data.get("totalResults", 0),
            articles_returned=len(articles),
            query=query,
        )

        return articles


def parse_news_articles(
    raw_articles: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """
    Parse raw NewsAPI articles into structured records.

    Args:
        raw_articles: Raw API response articles list.

    Returns:
        List of cleaned article dicts ready for sentiment scoring.
    """
    now = datetime.now(timezone.utc)
    records: list[dict[str, Any]] = []

    for article in raw_articles:
        # Skip removed articles (NewsAPI sometimes returns these)
        if article.get("title") == "[Removed]":
            continue

        published_at = _parse_iso_timestamp(article.get("publishedAt"))
        if published_at is None:
            continue

        record = {
            "source_type": "newsapi",
            "source_name": (article.get("source") or {}).get("name", "Unknown"),
            "title": article.get("title", ""),
            "content": article.get("description", "") or article.get("content", ""),
            "url": article.get("url", ""),
            "published_at": published_at,
            "fetched_at": now,
            "upvotes": None,
            "comment_count": None,
            "coin_mentions": _extract_coin_mentions(
                (article.get("title", "") or "")
                + " "
                + (article.get("description", "") or "")
            ),
        }

        records.append(record)

    logger.info(
        "newsapi_articles_parsed",
        input_count=len(raw_articles),
        output_count=len(records),
        skipped=len(raw_articles) - len(records),
    )

    return records


# =============================================================================
# Coin mention detection
# =============================================================================

# Map of keywords to CoinGecko IDs for mention detection
COIN_KEYWORDS: dict[str, str] = {
    "bitcoin": "bitcoin",
    "btc": "bitcoin",
    "ethereum": "ethereum",
    "eth": "ethereum",
    "solana": "solana",
    "sol": "solana",
    "binance": "binancecoin",
    "bnb": "binancecoin",
    "ripple": "ripple",
    "xrp": "ripple",
    "cardano": "cardano",
    "ada": "cardano",
    "dogecoin": "dogecoin",
    "doge": "dogecoin",
    "avalanche": "avalanche-2",
    "avax": "avalanche-2",
    "polkadot": "polkadot",
    "dot": "polkadot",
    "chainlink": "chainlink",
    "link": "chainlink",
}


def _extract_coin_mentions(text: str) -> list[str]:
    """Extract mentioned coin IDs from text."""
    text_lower = text.lower()
    mentions: set[str] = set()
    for keyword, coin_id in COIN_KEYWORDS.items():
        if keyword in text_lower:
            mentions.add(coin_id)
    return sorted(mentions)


def _parse_iso_timestamp(ts_str: str | None) -> datetime | None:
    """Parse an ISO 8601 timestamp string to UTC datetime."""
    if not ts_str:
        return None
    try:
        # Handle various ISO formats
        ts_str = ts_str.replace("Z", "+00:00")
        dt = datetime.fromisoformat(ts_str)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt
    except (ValueError, TypeError):
        return None
