"""
Google News RSS client for cryptocurrency news.

Fetches crypto-related news from Google News RSS feeds.
No API key required - uses public RSS endpoints.
"""

from __future__ import annotations

import asyncio
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from typing import Any

import httpx
import structlog

from ingestion.utils import retry_async

GOOGLE_NEWS_RSS_URL = "https://news.google.com/rss/search"

logger = structlog.get_logger(component="google_news")


class GoogleNewsError(Exception):
    """Raised when Google News RSS fetch fails."""

    def __init__(self, message: str) -> None:
        self.message = message
        super().__init__(f"Google News error: {message}")


class GoogleNewsClient:
    """
    Async Google News RSS client.

    Usage:
        async with GoogleNewsClient() as client:
            articles = await client.fetch_crypto_news()
    """

    # Crypto-related search queries for comprehensive coverage
    CRYPTO_QUERIES = [
        "bitcoin cryptocurrency",
        "ethereum crypto",
        "solana blockchain",
        "cryptocurrency market",
        "crypto regulation",
        "defi decentralized finance",
        "bitcoin price",
        "ethereum news",
    ]

    def __init__(self, timeout: float = 30.0) -> None:
        self._timeout = timeout
        self._client: httpx.AsyncClient | None = None

    async def __aenter__(self) -> "GoogleNewsClient":
        self._client = httpx.AsyncClient(
            timeout=httpx.Timeout(self._timeout, connect=10.0),
            headers={
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
            },
        )
        return self

    async def __aexit__(self, *args: Any) -> None:
        if self._client:
            await self._client.aclose()

    def _parse_rss_date(self, date_str: str | None) -> datetime | None:
        """Parse RSS date format to UTC datetime."""
        if not date_str:
            return None
        try:
            dt = parsedate_to_datetime(date_str)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return dt
        except (ValueError, TypeError):
            return None

    def _parse_rss_response(
        self, xml_content: str, query: str
    ) -> list[dict[str, Any]]:
        """Parse RSS XML into article dictionaries."""
        articles = []

        try:
            root = ET.fromstring(xml_content)
            channel = root.find("channel")

            if channel is None:
                logger.warning("google_news_no_channel", query=query)
                return articles

            for item in channel.findall("item"):
                title_elem = item.find("title")
                link_elem = item.find("link")
                pub_date_elem = item.find("pubDate")
                source_elem = item.find("source")

                if title_elem is None or link_elem is None:
                    continue

                title = title_elem.text or ""
                link = link_elem.text or ""
                source = source_elem.text if source_elem is not None else "Google News"
                pub_date = self._parse_rss_date(
                    pub_date_elem.text if pub_date_elem is not None else None
                )

                # Skip if no valid date (likely old/invalid)
                if pub_date is None:
                    pub_date = datetime.now(timezone.utc)

                articles.append({
                    "title": title,
                    "url": link,
                    "source_name": source,
                    "published_at": pub_date,
                    "query": query,
                })

        except ET.ParseError as e:
            logger.error("google_news_parse_error", error=str(e), query=query)

        return articles

    @retry_async(
        max_retries=3,
        base_delay=5.0,
        max_delay=30.0,
        retry_on=(httpx.HTTPError, GoogleNewsError),
    )
    async def _fetch_query(self, query: str, max_results: int = 15) -> list[dict[str, Any]]:
        """Fetch news for a single query."""
        if not self._client:
            raise RuntimeError("Client not initialized. Use 'async with' context.")

        params = {
            "q": query,
            "hl": "en-US",
            "gl": "US",
            "ceid": "US:en",
        }

        try:
            response = await self._client.get(GOOGLE_NEWS_RSS_URL, params=params)
            response.raise_for_status()

            articles = self._parse_rss_response(response.text, query)

            logger.debug(
                "google_news_query_complete",
                query=query,
                articles_count=len(articles),
            )

            return articles[:max_results]

        except httpx.HTTPStatusError as e:
            raise GoogleNewsError(f"HTTP {e.response.status_code} for query: {query}")

    async def fetch_crypto_news(
        self, max_per_query: int = 15
    ) -> list[dict[str, Any]]:
        """
        Fetch crypto news from all predefined queries.

        Args:
            max_per_query: Maximum articles per query.

        Returns:
            Deduplicated list of article dicts.
        """
        all_articles: list[dict[str, Any]] = []
        seen_urls: set[str] = set()

        for query in self.CRYPTO_QUERIES:
            try:
                articles = await self._fetch_query(query, max_per_query)

                # Deduplicate by URL
                for article in articles:
                    if article["url"] not in seen_urls:
                        seen_urls.add(article["url"])
                        all_articles.append(article)

                # Small delay between queries to be respectful
                await asyncio.sleep(0.5)

            except GoogleNewsError as e:
                logger.warning(
                    "google_news_query_failed",
                    query=query,
                    error=str(e),
                )
                continue

        logger.info(
            "google_news_fetch_complete",
            total_articles=len(all_articles),
            queries_count=len(self.CRYPTO_QUERIES),
        )

        return all_articles


def parse_google_news_articles(
    raw_articles: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """
    Parse raw Google News articles into structured records.

    Args:
        raw_articles: Raw RSS articles list.

    Returns:
        List of cleaned article dicts ready for sentiment scoring.
    """
    now = datetime.now(timezone.utc)
    records: list[dict[str, Any]] = []

    for article in raw_articles:
        title = article.get("title", "")
        if not title:
            continue

        published_at = article.get("published_at")
        if isinstance(published_at, str):
            try:
                published_at = datetime.fromisoformat(published_at.replace("Z", "+00:00"))
            except ValueError:
                published_at = now

        record = {
            "source_type": "google_news",
            "source_name": article.get("source_name", "Google News"),
            "title": title,
            "content": "",  # RSS doesn't provide content
            "url": article.get("url", ""),
            "published_at": published_at or now,
            "fetched_at": now,
            "upvotes": None,
            "comment_count": None,
            "coin_mentions": _extract_coin_mentions(title),
        }

        records.append(record)

    logger.info(
        "google_news_articles_parsed",
        input_count=len(raw_articles),
        output_count=len(records),
    )

    return records


# =============================================================================
# Coin mention detection (same as newsapi.py)
# =============================================================================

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
    "crypto": "market",
    "cryptocurrency": "market",
}


def _extract_coin_mentions(text: str) -> list[str]:
    """Extract mentioned coin IDs from text."""
    text_lower = text.lower()
    mentions: set[str] = set()
    for keyword, coin_id in COIN_KEYWORDS.items():
        if keyword in text_lower:
            mentions.add(coin_id)
    return sorted(mentions)


# =============================================================================
# Convenience function for standalone usage
# =============================================================================

async def fetch_google_news() -> list[dict[str, Any]]:
    """Convenience function to fetch all crypto news."""
    async with GoogleNewsClient() as client:
        raw = await client.fetch_crypto_news()
        return parse_google_news_articles(raw)


if __name__ == "__main__":
    # Test the client
    async def main():
        articles = await fetch_google_news()
        print(f"\nFetched {len(articles)} articles:")
        for article in articles[:5]:
            print(f"  - {article['title'][:60]}... ({article['source_name']})")

    asyncio.run(main())
