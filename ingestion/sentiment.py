"""
VADER sentiment scoring with crypto-specific lexicon additions.

Provides sentiment analysis for news articles and Reddit posts.
Each text is scored with compound, positive, negative, and neutral scores.
"""

from __future__ import annotations

from typing import Any

import structlog
from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer

logger = structlog.get_logger(component="sentiment")

# =============================================================================
# Crypto-specific lexicon additions
# =============================================================================
# VADER was designed for general social media text. These additions improve
# accuracy for crypto-specific terminology. Scores range from -4 to +4.
CRYPTO_LEXICON: dict[str, float] = {
    "moon": 2.0,
    "mooning": 3.0,
    "hodl": 1.5,
    "hodling": 1.5,
    "rug pull": -3.5,
    "rugpull": -3.5,
    "rugged": -3.0,
    "fud": -1.5,
    "pump": 1.0,
    "pumping": 1.5,
    "dump": -2.0,
    "dumping": -2.5,
    "bullish": 2.5,
    "bearish": -2.5,
    "rekt": -3.0,
    "dip": -1.0,
    "buy the dip": 1.5,
    "btd": 1.5,
    "ath": 2.0,
    "all time high": 2.5,
    "all-time high": 2.5,
    "breakout": 2.0,
    "rally": 2.0,
    "rallying": 2.5,
    "crash": -3.0,
    "crashing": -3.5,
    "plunge": -3.0,
    "plunging": -3.5,
    "surge": 2.5,
    "surging": 2.5,
    "soar": 2.5,
    "soaring": 2.5,
    "tank": -2.5,
    "tanking": -3.0,
    "whale": 0.5,
    "diamond hands": 2.0,
    "paper hands": -1.5,
    "scam": -3.0,
    "fraud": -3.5,
    "hack": -2.5,
    "hacked": -3.0,
    "exploit": -2.0,
    "exploit found": -3.0,
    "adoption": 2.0,
    "institutional": 1.5,
    "regulation": -0.5,
    "ban": -2.5,
    "banned": -3.0,
    "sec": -0.5,
    "lawsuit": -2.0,
    "halving": 1.5,
    "airdrop": 1.0,
    "staking": 1.0,
    "yield": 1.0,
    "defi": 0.5,
    "nft": 0.5,
}


def create_analyzer() -> SentimentIntensityAnalyzer:
    """
    Create a VADER sentiment analyzer with crypto-specific lexicon.

    Returns a configured SentimentIntensityAnalyzer instance.
    """
    analyzer = SentimentIntensityAnalyzer()
    analyzer.lexicon.update(CRYPTO_LEXICON)
    return analyzer


# Module-level analyzer instance (created once, reused)
_analyzer: SentimentIntensityAnalyzer | None = None


def get_analyzer() -> SentimentIntensityAnalyzer:
    """Get or create the module-level analyzer instance."""
    global _analyzer
    if _analyzer is None:
        _analyzer = create_analyzer()
    return _analyzer


def score_text(text: str) -> dict[str, float]:
    """
    Compute VADER sentiment scores for a text string.

    Args:
        text: Input text (article title, content, or Reddit post).

    Returns:
        Dict with keys: compound, pos, neg, neu.
        compound ranges from -1 (most negative) to +1 (most positive).
        pos, neg, neu range from 0 to 1 and sum to 1.
    """
    if not text or not text.strip():
        return {
            "compound": 0.0,
            "pos": 0.0,
            "neg": 0.0,
            "neu": 1.0,
        }

    analyzer = get_analyzer()
    scores = analyzer.polarity_scores(text)

    return {
        "compound": scores["compound"],
        "pos": scores["pos"],
        "neg": scores["neg"],
        "neu": scores["neu"],
    }


def score_article(article: dict[str, Any]) -> dict[str, Any]:
    """
    Score a news article or Reddit post.

    Combines title and content for scoring. Title is weighted more
    heavily (prepended twice) since it carries the primary sentiment signal.

    Args:
        article: Dict with 'title' and optionally 'content' keys.

    Returns:
        Original article dict enriched with sentiment scores.
    """
    title = article.get("title", "") or ""
    content = article.get("content", "") or ""

    # Weight title more heavily by prepending it
    combined_text = f"{title}. {title}. {content}"

    scores = score_text(combined_text)

    return {
        **article,
        "sentiment_compound": scores["compound"],
        "sentiment_positive": scores["pos"],
        "sentiment_negative": scores["neg"],
        "sentiment_neutral": scores["neu"],
    }


def score_batch(articles: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """
    Score a batch of articles/posts.

    Args:
        articles: List of article dicts.

    Returns:
        List of articles enriched with sentiment scores.
    """
    scored = [score_article(a) for a in articles]

    compounds = [a["sentiment_compound"] for a in scored]
    if compounds:
        avg = sum(compounds) / len(compounds)
        positive = sum(1 for c in compounds if c > 0.05)
        negative = sum(1 for c in compounds if c < -0.05)
        neutral = len(compounds) - positive - negative
    else:
        avg, positive, negative, neutral = 0.0, 0, 0, 0

    logger.info(
        "sentiment_batch_scored",
        total=len(scored),
        avg_compound=round(avg, 4),
        positive_count=positive,
        negative_count=negative,
        neutral_count=neutral,
    )

    return scored
