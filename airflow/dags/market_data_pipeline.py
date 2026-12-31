"""
Airflow DAG: market_data_pipeline

Runs hourly to fetch CoinGecko market data, land in bronze (MinIO),
clean to silver (Parquet), and load into PostgreSQL.
Then triggers dbt staging and mart models.

Schedule: Every hour (0 * * * *)
SLA: 15 minutes
Retry: 3 retries, 5-min delay, exponential backoff on API tasks
"""

from __future__ import annotations

import asyncio
import json
from datetime import datetime, timedelta, timezone
from typing import Any

import pandas as pd
import pyarrow as pa
from airflow.decorators import dag, task
from sqlalchemy import text

# All heavy logic lives in project modules, NOT in the DAG file
from ingestion.coingecko import (
    CoinGeckoClient,
    extract_dim_coins,
    parse_market_data,
)
from ingestion.utils import configure_logging, get_tracked_coins
from storage.minio_client import (
    create_minio_client,
    upload_bronze_json,
    upload_silver_parquet,
)
from storage.postgres_client import create_engine_with_pool
from storage.schemas import MARKET_DATA_SCHEMA, validate_table

default_args = {
    "owner": "cryptopulse",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
    "execution_timeout": timedelta(minutes=15),
}


@dag(
    dag_id="market_data_pipeline",
    default_args=default_args,
    schedule="0 * * * *",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    tags=["ingestion", "coingecko", "hourly"],
    description="Hourly CoinGecko market data ingestion and processing",
    max_active_runs=1,
    sla_miss_callback=None,  # Configure for email/Slack in production
)
def market_data_pipeline():
    """
    Hourly pipeline:
    1. Fetch market data from CoinGecko
    2. Upload raw JSON to MinIO bronze
    3. Clean and validate to silver (Parquet)
    4. Load into PostgreSQL
    5. Run dbt staging and mart models
    """

    @task(retries=3, retry_delay=timedelta(minutes=5))
    def fetch_coingecko_markets() -> dict[str, Any]:
        """Fetch market data for all tracked coins."""
        configure_logging("airflow")
        coin_ids = get_tracked_coins()

        async def _fetch() -> list[dict[str, Any]]:
            async with CoinGeckoClient() as client:
                return await client.fetch_markets(coin_ids)

        raw_data = asyncio.run(_fetch())
        return {"raw_data": raw_data, "fetch_timestamp": datetime.now(timezone.utc).isoformat()}

    @task()
    def upload_bronze(fetch_result: dict[str, Any]) -> str:
        """Upload raw API response to MinIO bronze layer."""
        configure_logging("airflow")
        client = create_minio_client()
        ts = datetime.fromisoformat(fetch_result["fetch_timestamp"])

        object_path = upload_bronze_json(
            client=client,
            source="coingecko",
            data=fetch_result["raw_data"],
            timestamp=ts,
        )
        return object_path

    @task()
    def clean_to_silver(fetch_result: dict[str, Any]) -> str:
        """Parse, validate, and write silver Parquet to MinIO."""
        configure_logging("airflow")
        raw_data = fetch_result["raw_data"]
        ts = datetime.fromisoformat(fetch_result["fetch_timestamp"])

        # Parse raw API response
        records = parse_market_data(raw_data)

        if not records:
            return "no_records"

        # Convert to PyArrow table and validate against schema
        df = pd.DataFrame(records)
        df["timestamp"] = pd.to_datetime(df["timestamp"], utc=True)
        table = pa.Table.from_pandas(df)
        validated_table = validate_table(table, MARKET_DATA_SCHEMA)

        # Upload to silver
        client = create_minio_client()
        object_path = upload_silver_parquet(
            client=client,
            source="market_data",
            table=validated_table,
            timestamp=ts,
        )
        return object_path

    @task()
    def load_to_postgres(fetch_result: dict[str, Any]) -> int:
        """Load parsed market data into PostgreSQL fact_market_hourly and dim_coins."""
        configure_logging("airflow")
        raw_data = fetch_result["raw_data"]
        records = parse_market_data(raw_data)

        if not records:
            return 0

        engine = create_engine_with_pool(pool_size=2, max_overflow=1)

        with engine.begin() as conn:
            # Upsert dim_coins
            dim_records = extract_dim_coins(records)
            for dim in dim_records:
                conn.execute(
                    text("""
                        INSERT INTO warehouse.dim_coins (coin_id, symbol, name, market_cap_rank, updated_at)
                        VALUES (:coin_id, :symbol, :name, :market_cap_rank, NOW())
                        ON CONFLICT (coin_id) DO UPDATE SET
                            symbol = EXCLUDED.symbol,
                            name = EXCLUDED.name,
                            market_cap_rank = EXCLUDED.market_cap_rank,
                            updated_at = NOW()
                    """),
                    dim,
                )

            # Insert fact_market_hourly (idempotent via ON CONFLICT)
            for r in records:
                conn.execute(
                    text("""
                        INSERT INTO warehouse.fact_market_hourly
                            (coin_id, timestamp, price_usd, market_cap, total_volume,
                             price_change_24h_pct, ath_usd, circulating_supply, high_24h, low_24h)
                        VALUES
                            (:coin_id, :timestamp, :price_usd, :market_cap, :total_volume,
                             :price_change_24h_pct, :ath_usd, :circulating_supply, :high_24h, :low_24h)
                        ON CONFLICT (coin_id, timestamp) DO UPDATE SET
                            price_usd = EXCLUDED.price_usd,
                            market_cap = EXCLUDED.market_cap,
                            total_volume = EXCLUDED.total_volume,
                            price_change_24h_pct = EXCLUDED.price_change_24h_pct,
                            ath_usd = EXCLUDED.ath_usd,
                            circulating_supply = EXCLUDED.circulating_supply,
                            high_24h = EXCLUDED.high_24h,
                            low_24h = EXCLUDED.low_24h
                    """),
                    r,
                )

        engine.dispose()
        return len(records)

    @task()
    def run_dbt_staging(rows_loaded: int) -> str:
        """Run dbt staging and mart models after data load."""
        import subprocess

        if rows_loaded == 0:
            return "skipped_no_data"

        result = subprocess.run(
            ["dbt", "run", "--select", "staging", "intermediate", "marts",
             "--exclude", "mart_sentiment_correlation"],
            cwd="/opt/airflow/dbt_cryptopulse",
            capture_output=True,
            text=True,
            timeout=300,
        )

        if result.returncode != 0:
            raise RuntimeError(f"dbt run failed: {result.stderr}")

        return "dbt_run_complete"

    # DAG task dependencies
    fetch_result = fetch_coingecko_markets()
    bronze_path = upload_bronze(fetch_result)
    silver_path = clean_to_silver(fetch_result)
    rows = load_to_postgres(fetch_result)
    dbt_result = run_dbt_staging(rows)

    # bronze and silver uploads run in parallel with postgres load
    # dbt runs after postgres load completes
    bronze_path >> dbt_result  # noqa: Airflow dependency notation
    silver_path >> dbt_result  # noqa


# Instantiate the DAG
market_data_pipeline()
