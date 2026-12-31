"""
PyArrow schema definitions for Parquet validation.

These schemas are the source of truth for bronze-to-silver data cleaning
and for validating Parquet files before writing to MinIO.
Every field is explicitly typed — no schema inference allowed.
"""

import pyarrow as pa


# =============================================================================
# Silver Layer Schemas (Cleaned Parquet)
# =============================================================================

MARKET_DATA_SCHEMA = pa.schema(
    [
        pa.field("coin_id", pa.string(), nullable=False),
        pa.field("symbol", pa.string(), nullable=False),
        pa.field("name", pa.string(), nullable=False),
        pa.field("timestamp", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("price_usd", pa.float64(), nullable=False),
        pa.field("market_cap", pa.float64(), nullable=True),
        pa.field("total_volume", pa.float64(), nullable=True),
        pa.field("price_change_24h_pct", pa.float64(), nullable=True),
        pa.field("ath_usd", pa.float64(), nullable=True),
        pa.field("ath_change_pct", pa.float64(), nullable=True),
        pa.field("circulating_supply", pa.float64(), nullable=True),
        pa.field("total_supply", pa.float64(), nullable=True),
        pa.field("max_supply", pa.float64(), nullable=True),
        pa.field("market_cap_rank", pa.int32(), nullable=True),
        pa.field("high_24h", pa.float64(), nullable=True),
        pa.field("low_24h", pa.float64(), nullable=True),
    ],
    metadata={
        b"source": b"coingecko",
        b"layer": b"silver",
        b"version": b"1",
    },
)

TRADES_1MIN_SCHEMA = pa.schema(
    [
        pa.field("pair", pa.string(), nullable=False),
        pa.field("window_start", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("open_price", pa.float64(), nullable=False),
        pa.field("high_price", pa.float64(), nullable=False),
        pa.field("low_price", pa.float64(), nullable=False),
        pa.field("close_price", pa.float64(), nullable=False),
        pa.field("volume", pa.float64(), nullable=False),
        pa.field("vwap", pa.float64(), nullable=True),
        pa.field("trade_count", pa.int64(), nullable=False),
        pa.field("is_partial", pa.bool_(), nullable=False),
    ],
    metadata={
        b"source": b"binance",
        b"layer": b"silver",
        b"version": b"1",
    },
)

SENTIMENT_SCHEMA = pa.schema(
    [
        pa.field("source_type", pa.string(), nullable=False),  # "newsapi" or "google_news"
        pa.field("source_name", pa.string(), nullable=True),   # outlet name or source
        pa.field("title", pa.string(), nullable=False),
        pa.field("content", pa.string(), nullable=True),
        pa.field("url", pa.string(), nullable=True),
        pa.field("published_at", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("fetched_at", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("sentiment_compound", pa.float64(), nullable=False),
        pa.field("sentiment_positive", pa.float64(), nullable=False),
        pa.field("sentiment_negative", pa.float64(), nullable=False),
        pa.field("sentiment_neutral", pa.float64(), nullable=False),
        pa.field("upvotes", pa.int64(), nullable=True),
        pa.field("comment_count", pa.int64(), nullable=True),
        pa.field("coin_mentions", pa.list_(pa.string()), nullable=True),
    ],
    metadata={
        b"source": b"newsapi_google_news",
        b"layer": b"silver",
        b"version": b"1",
    },
)

# =============================================================================
# Raw Trade Message Schema (Kafka message validation)
# =============================================================================

RAW_TRADE_SCHEMA = pa.schema(
    [
        pa.field("event_type", pa.string(), nullable=False),      # "trade"
        pa.field("event_time", pa.int64(), nullable=False),       # epoch ms
        pa.field("symbol", pa.string(), nullable=False),          # "BTCUSDT"
        pa.field("trade_id", pa.int64(), nullable=False),
        pa.field("price", pa.string(), nullable=False),           # string from Binance
        pa.field("quantity", pa.string(), nullable=False),         # string from Binance
        pa.field("buyer_order_id", pa.int64(), nullable=False),
        pa.field("seller_order_id", pa.int64(), nullable=False),
        pa.field("trade_time", pa.int64(), nullable=False),       # epoch ms
        pa.field("is_buyer_maker", pa.bool_(), nullable=False),
    ],
    metadata={
        b"source": b"binance_ws",
        b"layer": b"bronze",
        b"version": b"1",
    },
)


def validate_table(table: pa.Table, schema: pa.Schema) -> pa.Table:
    """
    Validate and cast a PyArrow table against a schema.

    Handles column reordering (dict insertion order may differ from schema)
    and all-null columns (pa.null() type) before casting.

    Raises pa.ArrowInvalid if the table cannot be cast to the target schema.
    Returns the cast table on success.
    """
    # Reorder columns to match schema field order.
    # DataFrame column order depends on dict insertion order, which may not
    # match the schema (e.g. sentiment scores appended after upvotes/coin_mentions).
    schema_names = [field.name for field in schema]
    if table.column_names != schema_names:
        if set(table.column_names) == set(schema_names):
            table = table.select(schema_names)

    # Replace null-typed columns with properly typed null arrays.
    # This happens when pandas columns are all-None (e.g. upvotes for news articles),
    # producing pa.null() type that can't be cast to int64/float64/etc.
    for field in schema:
        if field.name in table.column_names:
            col_type = table.schema.field(field.name).type
            if col_type == pa.null():
                null_array = pa.nulls(len(table), type=field.type)
                col_index = table.column_names.index(field.name)
                table = table.set_column(col_index, field, null_array)

    try:
        return table.cast(schema)
    except (pa.ArrowInvalid, pa.ArrowNotImplementedError) as e:
        # Collect detailed mismatch information for debugging
        mismatches: list[str] = []
        for field in schema:
            if field.name not in table.column_names:
                mismatches.append(f"Missing column: {field.name}")
            else:
                actual_type = table.schema.field(field.name).type
                if actual_type != field.type:
                    mismatches.append(
                        f"Column '{field.name}': expected {field.type}, got {actual_type}"
                    )
        detail = "; ".join(mismatches) if mismatches else str(e)
        raise pa.ArrowInvalid(
            f"Schema validation failed: {detail}"
        ) from e
