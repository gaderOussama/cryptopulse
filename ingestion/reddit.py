"""
Reddit ingestion client using PRAW.

Fetches hot and new posts from crypto-related subreddits.
Rate limit: 60 requests/min (PRAW handles this internally).
"""

from __future__ import annotations

import os
from datetime import datetime, timezone
from typing import Any

import praw
import structlog

logger = structlog.get_logger(component="reddit")

# Subreddits to monitor
SUBREDDITS = ["cryptocurrency", "bitcoin", "ethereum"]


class RedditClient:
    """
    Reddit client using PRAW for fetching crypto subreddit posts.

    Usage:
        client = RedditClient()
        posts = client.fetch_posts()
    """

    def __init__(
        self,
        client_id: str | None = None,
        client_secret: str | None = None,
        username: str | None = None,
        password: str | None = None,
        user_agent: str | None = None,
    ) -> None:
        self._reddit = praw.Reddit(
            client_id=client_id or os.environ.get("REDDIT_CLIENT_ID", ""),
            client_secret=client_secret or os.environ.get("REDDIT_CLIENT_SECRET", ""),
            username=username or os.environ.get("REDDIT_USERNAME", ""),
            password=password or os.environ.get("REDDIT_PASSWORD", ""),
            user_agent=user_agent or os.environ.get("REDDIT_USER_AGENT", "CryptoPulse/1.0"),
        )

    def fetch_posts(
        self,
        subreddits: list[str] | None = None,
        limit_per_sub: int = 25,
    ) -> list[dict[str, Any]]:
        """
        Fetch hot and new posts from crypto subreddits.

        Args:
            subreddits: List of subreddit names (default: SUBREDDITS).
            limit_per_sub: Number of posts to fetch per category per sub.

        Returns:
            List of post dicts ready for sentiment scoring.
        """
        if subreddits is None:
            subreddits = SUBREDDITS

        all_posts: list[dict[str, Any]] = []
        seen_ids: set[str] = set()

        for sub_name in subreddits:
            try:
                subreddit = self._reddit.subreddit(sub_name)

                # Fetch hot posts
                for post in subreddit.hot(limit=limit_per_sub):
                    if post.id not in seen_ids:
                        seen_ids.add(post.id)
                        all_posts.append(_parse_post(post, sub_name))

                # Fetch new posts
                for post in subreddit.new(limit=limit_per_sub):
                    if post.id not in seen_ids:
                        seen_ids.add(post.id)
                        all_posts.append(_parse_post(post, sub_name))

                logger.info(
                    "reddit_subreddit_fetched",
                    subreddit=sub_name,
                    posts_fetched=sum(
                        1 for p in all_posts if p["source_name"] == f"r/{sub_name}"
                    ),
                )

            except Exception as e:
                logger.error(
                    "reddit_subreddit_error",
                    subreddit=sub_name,
                    error=str(e),
                )
                continue

        logger.info(
            "reddit_fetch_complete",
            total_posts=len(all_posts),
            subreddits_fetched=len(subreddits),
        )

        return all_posts


def _parse_post(post: Any, subreddit_name: str) -> dict[str, Any]:
    """Parse a PRAW submission into a structured dict."""
    # Combine title and selftext for content
    content = post.selftext or ""
    if len(content) > 5000:
        content = content[:5000]  # Truncate very long posts

    created_at = datetime.fromtimestamp(post.created_utc, tz=timezone.utc)

    return {
        "source_type": "reddit",
        "source_name": f"r/{subreddit_name}",
        "title": post.title or "",
        "content": content,
        "url": f"https://reddit.com{post.permalink}",
        "published_at": created_at,
        "fetched_at": datetime.now(timezone.utc),
        "upvotes": post.score,
        "comment_count": post.num_comments,
        "coin_mentions": _extract_coin_mentions(
            f"{post.title or ''} {content}"
        ),
    }


def _extract_coin_mentions(text: str) -> list[str]:
    """Extract mentioned coin IDs from text (mirrors newsapi implementation)."""
    from ingestion.newsapi import COIN_KEYWORDS

    text_lower = text.lower()
    mentions: set[str] = set()
    for keyword, coin_id in COIN_KEYWORDS.items():
        if keyword in text_lower:
            mentions.add(coin_id)
    return sorted(mentions)
