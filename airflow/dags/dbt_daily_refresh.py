"""
Airflow DAG: dbt_daily_refresh

Runs daily at 02:00 UTC to perform a full dbt refresh.
Seeds static data, runs all models with full-refresh, and runs all tests.

Schedule: Daily at 02:00 UTC (0 2 * * *)
"""

from __future__ import annotations

import subprocess
from datetime import datetime, timedelta, timezone

from airflow.decorators import dag, task

from ingestion.utils import configure_logging

default_args = {
    "owner": "cryptopulse",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(minutes=30),
}

DBT_PROJECT_DIR = "/opt/airflow/dbt_cryptopulse"


@dag(
    dag_id="dbt_daily_refresh",
    default_args=default_args,
    schedule="0 2 * * *",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    tags=["dbt", "transformation", "daily"],
    description="Daily dbt full refresh: seed, run, test",
    max_active_runs=1,
)
def dbt_daily_refresh():
    """
    Daily dbt pipeline:
    1. dbt seed (load static reference data)
    2. dbt run --full-refresh (rebuild all models)
    3. dbt test (run all data quality tests)
    """

    @task()
    def dbt_seed() -> str:
        """Load seed data (coin_metadata.csv)."""
        configure_logging("airflow")
        result = subprocess.run(
            ["dbt", "seed"],
            cwd=DBT_PROJECT_DIR,
            capture_output=True,
            text=True,
            timeout=120,
        )
        if result.returncode != 0:
            raise RuntimeError(f"dbt seed failed: {result.stderr}")
        return "seed_complete"

    @task()
    def dbt_run_full(seed_status: str) -> str:
        """Run all dbt models with full refresh."""
        configure_logging("airflow")
        result = subprocess.run(
            ["dbt", "run", "--full-refresh"],
            cwd=DBT_PROJECT_DIR,
            capture_output=True,
            text=True,
            timeout=600,
        )
        if result.returncode != 0:
            raise RuntimeError(f"dbt run failed: {result.stderr}")
        return "run_complete"

    @task()
    def dbt_test(run_status: str) -> str:
        """Run all dbt tests (generic + custom)."""
        configure_logging("airflow")
        result = subprocess.run(
            ["dbt", "test"],
            cwd=DBT_PROJECT_DIR,
            capture_output=True,
            text=True,
            timeout=300,
        )
        if result.returncode != 0:
            raise RuntimeError(f"dbt test failed: {result.stderr}\n{result.stdout}")
        return "test_complete"

    # Sequential pipeline
    seed = dbt_seed()
    run = dbt_run_full(seed)
    test = dbt_test(run)


dbt_daily_refresh()
