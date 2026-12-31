"""
MinIO client helpers for the CryptoPulse data lake.

Provides upload/download operations for bronze (JSON), silver (Parquet),
and gold (Parquet) layers with Hive-style partitioning.
"""

from __future__ import annotations

import io
import json
import os
from datetime import datetime, timezone
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
from minio import Minio
from minio.error import S3Error


def create_minio_client() -> Minio:
    """Create a MinIO client from environment variables."""
    endpoint = os.environ.get("MINIO_ENDPOINT", "localhost:9000")
    access_key = os.environ.get("MINIO_ROOT_USER", "minioadmin")
    secret_key = os.environ.get("MINIO_ROOT_PASSWORD", "changeme_minio_password")

    return Minio(
        endpoint=endpoint,
        access_key=access_key,
        secret_key=secret_key,
        secure=False,  # MinIO in Docker uses HTTP
    )


def ensure_buckets(client: Minio) -> None:
    """Create bronze, silver, and gold buckets if they don't exist."""
    buckets = [
        os.environ.get("MINIO_BUCKET_BRONZE", "bronze"),
        os.environ.get("MINIO_BUCKET_SILVER", "silver"),
        os.environ.get("MINIO_BUCKET_GOLD", "gold"),
    ]
    for bucket_name in buckets:
        if not client.bucket_exists(bucket_name):
            client.make_bucket(bucket_name)


def build_partition_path(
    source: str,
    timestamp: datetime | None = None,
    suffix: str = "",
) -> str:
    """
    Build a Hive-style partition path.

    Example: coingecko/year=2026/month=02/day=09/hour=14/markets_1707500000.json
    """
    if timestamp is None:
        timestamp = datetime.now(timezone.utc)

    parts = [
        source,
        f"year={timestamp.year:04d}",
        f"month={timestamp.month:02d}",
        f"day={timestamp.day:02d}",
        f"hour={timestamp.hour:02d}",
    ]
    path = "/".join(parts)
    if suffix:
        path = f"{path}/{suffix}"
    return path


def upload_json(
    client: Minio,
    bucket: str,
    object_name: str,
    data: dict[str, Any] | list[Any],
) -> str:
    """
    Upload a JSON object to MinIO.

    Returns the full object path.
    """
    json_bytes = json.dumps(data, default=str, ensure_ascii=False).encode("utf-8")
    stream = io.BytesIO(json_bytes)

    client.put_object(
        bucket_name=bucket,
        object_name=object_name,
        data=stream,
        length=len(json_bytes),
        content_type="application/json",
    )
    return f"{bucket}/{object_name}"


def upload_parquet(
    client: Minio,
    bucket: str,
    object_name: str,
    table: pa.Table,
    compression: str = "snappy",
) -> str:
    """
    Upload a PyArrow table as a Parquet file to MinIO.

    Returns the full object path.
    """
    buf = io.BytesIO()
    pq.write_table(table, buf, compression=compression)
    buf.seek(0)
    data_length = buf.getbuffer().nbytes

    client.put_object(
        bucket_name=bucket,
        object_name=object_name,
        data=buf,
        length=data_length,
        content_type="application/octet-stream",
    )
    return f"{bucket}/{object_name}"


def download_json(
    client: Minio,
    bucket: str,
    object_name: str,
) -> dict[str, Any] | list[Any]:
    """Download and parse a JSON object from MinIO."""
    response = client.get_object(bucket_name=bucket, object_name=object_name)
    try:
        data = json.loads(response.read().decode("utf-8"))
    finally:
        response.close()
        response.release_conn()
    return data


def download_parquet(
    client: Minio,
    bucket: str,
    object_name: str,
) -> pa.Table:
    """Download and parse a Parquet file from MinIO into a PyArrow table."""
    response = client.get_object(bucket_name=bucket, object_name=object_name)
    try:
        buf = io.BytesIO(response.read())
    finally:
        response.close()
        response.release_conn()
    return pq.read_table(buf)


def list_objects(
    client: Minio,
    bucket: str,
    prefix: str = "",
    recursive: bool = True,
) -> list[str]:
    """List object names in a MinIO bucket under a given prefix."""
    objects = client.list_objects(
        bucket_name=bucket,
        prefix=prefix,
        recursive=recursive,
    )
    return [obj.object_name for obj in objects]


def upload_bronze_json(
    client: Minio,
    source: str,
    data: dict[str, Any] | list[Any],
    timestamp: datetime | None = None,
) -> str:
    """
    Upload raw API response to bronze layer with proper partitioning.

    Args:
        client: MinIO client instance.
        source: Data source name (e.g., "coingecko", "newsapi", "reddit").
        data: Raw API response data.
        timestamp: Timestamp for partitioning (defaults to now UTC).

    Returns:
        Full object path in MinIO.
    """
    if timestamp is None:
        timestamp = datetime.now(timezone.utc)

    bucket = os.environ.get("MINIO_BUCKET_BRONZE", "bronze")
    epoch = int(timestamp.timestamp())
    filename = f"{source}_{epoch}.json"
    object_name = build_partition_path(source, timestamp, suffix=filename)

    return upload_json(client, bucket, object_name, data)


def upload_silver_parquet(
    client: Minio,
    source: str,
    table: pa.Table,
    timestamp: datetime | None = None,
) -> str:
    """
    Upload cleaned Parquet to silver layer with proper partitioning.

    Args:
        client: MinIO client instance.
        source: Data source name.
        table: Validated PyArrow table.
        timestamp: Timestamp for partitioning.

    Returns:
        Full object path in MinIO.
    """
    if timestamp is None:
        timestamp = datetime.now(timezone.utc)

    bucket = os.environ.get("MINIO_BUCKET_SILVER", "silver")
    epoch = int(timestamp.timestamp())
    filename = f"{source}_{epoch}.parquet"
    object_name = build_partition_path(source, timestamp, suffix=filename)

    return upload_parquet(client, bucket, object_name, table)
