"""
Airflow DAG: sentiment_pipeline

Runs every 6 hours to fetch news (NewsAPI) and Google News RSS,
score sentiment via VADER, and load into PostgreSQL.

Schedule: Every 6 hours (0 */6 * * *)
Retry: 3 retries, 2-min delay
Timeout: 10 minutes per task
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from typing import Any

import pandas as pd
import pyarrow as pa
from airflow.decorators import dag, task
from sqlalchemy import text

from ingestion.newsapi import NewsAPIClient, parse_news_articles
from ingestion.google_news import GoogleNewsClient, parse_google_news_articles
from ingestion.sentiment import score_batch
from ingestion.utils import configure_logging
from storage.minio_client import (
    create_minio_client,
    upload_bronze_json,
    upload_silver_parquet,
)
from storage.postgres_client import create_engine_with_pool
from storage.schemas import SENTIMENT_SCHEMA, validate_table

default_args = {
    "owner": "cryptopulse",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=10),
}


@dag(
    dag_id="sentiment_pipeline",
    default_args=default_args,
    schedule="0 */6 * * *",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    tags=["ingestion", "sentiment", "newsapi", "google_news"],
    description="6-hourly news and Google News sentiment ingestion",
    max_active_runs=1,
)
def sentiment_pipeline():
    """
    Sentiment pipeline:
    1. Fetch news articles from NewsAPI
    2. Fetch articles from Google News RSS
    3. Score sentiment via VADER
    4. Upload bronze + silver to MinIO
    5. Load aggregated sentiment into PostgreSQL
    6. Run dbt sentiment mart models
    """

    @task(retries=3, retry_delay=timedelta(minutes=2))
    def fetch_newsapi() -> list[dict[str, Any]]:
        """Fetch crypto news articles from NewsAPI."""
        configure_logging("airflow")

        async def _fetch() -> list[dict[str, Any]]:
            async with NewsAPIClient() as client:
                return await client.fetch_crypto_news()

        raw_articles = asyncio.run(_fetch())
        return parse_news_articles(raw_articles)

    @task(retries=3, retry_delay=timedelta(minutes=2))
    def fetch_google_news() -> list[dict[str, Any]]:
        """Fetch crypto news from Google News RSS (no API key required)."""
        configure_logging("airflow")

        async def _fetch() -> list[dict[str, Any]]:
            async with GoogleNewsClient() as client:
                return await client.fetch_crypto_news()

        raw_articles = asyncio.run(_fetch())
        return parse_google_news_articles(raw_articles)

    @task()
    def score_sentiment(articles: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """Score sentiment for articles/posts using VADER."""
        configure_logging("airflow")
        return score_batch(articles)

    @task()
    def upload_bronze(scored: list[dict[str, Any]], source: str) -> str:
        """Upload scored articles to bronze layer."""
        configure_logging("airflow")
        client = create_minio_client()
        ts = datetime.now(timezone.utc)

        # Convert datetime objects for JSON serialization
        serializable = []
        for item in scored:
            item_copy = {**item}
            for key, value in item_copy.items():
                if isinstance(value, datetime):
                    item_copy[key] = value.isoformat()
            serializable.append(item_copy)

        path = upload_bronze_json(
            client=client,
            source=source,
            data=serializable,
            timestamp=ts,
        )
        return path

    @task()
    def clean_to_silver(scored: list[dict[str, Any]], source: str) -> str:
        """Validate and write silver Parquet."""
        configure_logging("airflow")

        if not scored:
            return "no_records"

        df = pd.DataFrame(scored)
        df["published_at"] = pd.to_datetime(df["published_at"], utc=True)
        df["fetched_at"] = pd.to_datetime(df["fetched_at"], utc=True)

        table = pa.Table.from_pandas(df)
        validated_table = validate_table(table, SENTIMENT_SCHEMA)

        client = create_minio_client()
        path = upload_silver_parquet(
            client=client,
            source=source,
            table=validated_table,
            timestamp=datetime.now(timezone.utc),
        )
        return path

    @task()
    def load_sentiment_to_postgres(
        news_scored: list[dict[str, Any]],
        google_news_scored: list[dict[str, Any]],
    ) -> int:
        """
        Aggregate sentiment per coin per window and load into fact_sentiment.

        Weighting: NewsAPI articles get weight 2, Google News get weight 1.5.
        """
        configure_logging("airflow")
        all_items = news_scored + google_news_scored

        if not all_items:
            return 0

        # Aggregate sentiment by coin
        window_start = datetime.now(timezone.utc).replace(
            minute=0, second=0, microsecond=0
        )

        coin_sentiments: dict[str, dict[str, Any]] = {}

        for item in all_items:
            mentions = item.get("coin_mentions", [])
            if not mentions:
                # If no specific coin mentioned, attribute to "market" (general)
                mentions = ["market"]

            source_type = item.get("source_type", "unknown")
            # NewsAPI gets higher weight, Google News slightly lower
            weight = 2.0 if source_type == "newsapi" else 1.5
            compound = item.get("sentiment_compound", 0.0)

            for coin_id in mentions:
                if coin_id not in coin_sentiments:
                    coin_sentiments[coin_id] = {
                        "weighted_sum": 0.0,
                        "weight_total": 0.0,
                        "article_count": 0,
                        "google_news_count": 0,
                        "sources": [],
                    }

                entry = coin_sentiments[coin_id]
                entry["weighted_sum"] += compound * weight
                entry["weight_total"] += weight
                if source_type == "newsapi":
                    entry["article_count"] += 1
                else:
                    entry["google_news_count"] += 1
                entry["sources"].append(item.get("source_name", ""))

        # Write to PostgreSQL
        engine = create_engine_with_pool(pool_size=2, max_overflow=1)
        rows_written = 0

        with engine.begin() as conn:
            for coin_id, agg in coin_sentiments.items():
                if agg["weight_total"] == 0:
                    continue

                avg_sentiment = agg["weighted_sum"] / agg["weight_total"]

                # Determine dominant source
                from collections import Counter

                source_counts = Counter(agg["sources"])
                dominant_source = source_counts.most_common(1)[0][0] if source_counts else None

                conn.execute(
                    text("""
                        INSERT INTO warehouse.fact_sentiment
                            (coin_id, window_start, avg_sentiment, article_count,
                             google_news_count, dominant_source)
                        VALUES
                            (:coin_id, :window_start, :avg_sentiment, :article_count,
                             :google_news_count, :dominant_source)
                        ON CONFLICT (coin_id, window_start) DO UPDATE SET
                            avg_sentiment = EXCLUDED.avg_sentiment,
                            article_count = EXCLUDED.article_count,
                            google_news_count = EXCLUDED.google_news_count,
                            dominant_source = EXCLUDED.dominant_source
                    """),
                    {
                        "coin_id": coin_id,
                        "window_start": window_start,
                        "avg_sentiment": round(avg_sentiment, 4),
                        "article_count": agg["article_count"],
                        "google_news_count": agg["google_news_count"],
                        "dominant_source": dominant_source,
                    },
                )
                rows_written += 1

        engine.dispose()
        return rows_written

    @task()
    def run_dbt_sentiment_marts(rows_loaded: int) -> str:
        """Run dbt sentiment-specific mart models."""
        import subprocess

        if rows_loaded == 0:
            return "skipped_no_data"

        result = subprocess.run(
            ["dbt", "run", "--select", "stg_sentiment", "int_sentiment_agg",
             "mart_sentiment_correlation", "mart_dashboard"],
            cwd="/opt/airflow/dbt_cryptopulse",
            capture_output=True,
            text=True,
            timeout=300,
        )

        if result.returncode != 0:
            raise RuntimeError(f"dbt run failed: {result.stderr}")

        return "dbt_sentiment_marts_complete"

    # DAG flow
    news_raw = fetch_newsapi()
    google_news_raw = fetch_google_news()

    news_scored = score_sentiment.override(task_id="score_news_sentiment")(news_raw)
    google_news_scored = score_sentiment.override(task_id="score_google_news_sentiment")(google_news_raw)

    # Bronze uploads (parallel)
    news_bronze = upload_bronze.override(task_id="upload_news_bronze")(news_scored, "newsapi")
    google_news_bronze = upload_bronze.override(task_id="upload_google_news_bronze")(google_news_scored, "google_news")

    # Silver uploads (parallel)
    news_silver = clean_to_silver.override(task_id="clean_news_silver")(news_scored, "newsapi")
    google_news_silver = clean_to_silver.override(task_id="clean_google_news_silver")(google_news_scored, "google_news")

    # Load aggregated sentiment to PostgreSQL
    rows = load_sentiment_to_postgres(news_scored, google_news_scored)

    # Run dbt after postgres load
    dbt_result = run_dbt_sentiment_marts(rows)


sentiment_pipeline()
