"""
Tests for VADER sentiment scoring with crypto-specific lexicon.

Tests cover:
- Basic sentiment scoring
- Crypto-specific terminology
- Edge cases (empty strings, None)
- Batch scoring
- Score range validation [-1, 1]
"""

from __future__ import annotations

import pytest

from ingestion.sentiment import (
    CRYPTO_LEXICON,
    create_analyzer,
    score_article,
    score_batch,
    score_text,
)


class TestScoreText:
    """Tests for the score_text function."""

    def test_positive_text(self) -> None:
        """Clearly positive text should have positive compound score."""
        scores = score_text("Bitcoin surges past all time high, incredible rally!")
        assert scores["compound"] > 0.05
        assert scores["pos"] > 0

    def test_negative_text(self) -> None:
        """Clearly negative text should have negative compound score."""
        scores = score_text("Ethereum crashes 20% amid market panic and fear")
        assert scores["compound"] < -0.05
        assert scores["neg"] > 0

    def test_neutral_text(self) -> None:
        """Factual neutral text should have near-zero compound score."""
        scores = score_text("The meeting is scheduled for next Tuesday")
        assert abs(scores["compound"]) < 0.3

    def test_empty_string(self) -> None:
        """Empty string should return neutral scores."""
        scores = score_text("")
        assert scores["compound"] == 0.0
        assert scores["neu"] == 1.0

    def test_whitespace_only(self) -> None:
        """Whitespace-only string should return neutral scores."""
        scores = score_text("   \t\n  ")
        assert scores["compound"] == 0.0

    def test_compound_range(self) -> None:
        """Compound score must always be in [-1, 1]."""
        test_texts = [
            "Amazing incredible wonderful fantastic!",
            "Terrible horrible awful disaster catastrophe!",
            "Normal text here.",
            "",
            "A" * 1000,
        ]
        for text in test_texts:
            scores = score_text(text)
            assert -1.0 <= scores["compound"] <= 1.0, f"Out of range for: {text}"

    def test_scores_sum_to_one(self) -> None:
        """Positive + negative + neutral should approximately sum to 1."""
        scores = score_text("Bitcoin is doing well but there are concerns")
        total = scores["pos"] + scores["neg"] + scores["neu"]
        assert abs(total - 1.0) < 0.01


class TestCryptoLexicon:
    """Tests for crypto-specific lexicon additions."""

    def test_mooning_is_positive(self) -> None:
        """'Mooning' should be scored as strongly positive."""
        scores = score_text("Bitcoin is mooning right now")
        assert scores["compound"] > 0.3

    def test_rug_pull_is_negative(self) -> None:
        """'Rugpull' should be scored as strongly negative."""
        scores = score_text("Another rugpull scam in the defi space")
        assert scores["compound"] < -0.3

    def test_bullish_is_positive(self) -> None:
        scores = score_text("Very bullish on this project")
        assert scores["compound"] > 0.3

    def test_bearish_is_negative(self) -> None:
        scores = score_text("Extremely bearish outlook for crypto")
        assert scores["compound"] < -0.3

    def test_rekt_is_negative(self) -> None:
        scores = score_text("Got completely rekt on that trade")
        assert scores["compound"] < -0.3

    def test_hodl_is_positive(self) -> None:
        scores = score_text("Just hodl and wait for the recovery")
        assert scores["compound"] > 0.0

    def test_crash_is_negative(self) -> None:
        scores = score_text("The market is crashing hard")
        assert scores["compound"] < -0.3

    def test_lexicon_contains_expected_terms(self) -> None:
        """All critical crypto terms should be in the lexicon."""
        expected_terms = [
            "moon", "hodl", "rug pull", "bullish", "bearish",
            "rekt", "crash", "pump", "dump", "diamond hands",
        ]
        for term in expected_terms:
            assert term in CRYPTO_LEXICON, f"Missing term: {term}"


class TestScoreArticle:
    """Tests for the score_article function."""

    def test_enriches_article_with_scores(self) -> None:
        """Article dict should be enriched with sentiment score keys."""
        article = {
            "title": "Bitcoin hits new all time high",
            "content": "The cryptocurrency market is seeing unprecedented growth.",
            "url": "https://example.com",
        }

        scored = score_article(article)

        assert "sentiment_compound" in scored
        assert "sentiment_positive" in scored
        assert "sentiment_negative" in scored
        assert "sentiment_neutral" in scored
        # Original fields preserved
        assert scored["url"] == "https://example.com"

    def test_title_weighted_more(self) -> None:
        """Title should influence score more than content."""
        # Positive title with crypto terms, neutral content
        article = {
            "title": "Bitcoin surging mooning to incredible rallying highs",
            "content": "Market activity was observed today.",
        }
        scored = score_article(article)
        # Title is prepended twice, so positive should dominate
        assert scored["sentiment_compound"] > 0

    def test_handles_missing_content(self) -> None:
        """Article with only title should still score."""
        article = {"title": "Bitcoin crashes hard", "content": None}
        scored = score_article(article)
        assert scored["sentiment_compound"] < 0

    def test_handles_missing_title(self) -> None:
        article = {"title": None, "content": "Market is bullish"}
        scored = score_article(article)
        assert "sentiment_compound" in scored


class TestScoreBatch:
    """Tests for the score_batch function."""

    def test_scores_multiple_articles(self) -> None:
        articles = [
            {"title": "Bitcoin surges", "content": "Great news"},
            {"title": "Ethereum crashes", "content": "Bad outlook"},
            {"title": "Market update", "content": "Normal activity"},
        ]

        scored = score_batch(articles)
        assert len(scored) == 3
        assert all("sentiment_compound" in a for a in scored)

    def test_empty_batch(self) -> None:
        scored = score_batch([])
        assert scored == []
