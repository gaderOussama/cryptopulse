# CryptoPulse Data Dictionary

Column-level documentation for all tables in the `warehouse` schema.

---

## Dimension Tables

### `dim_coins`

Coin reference data, upserted on each CoinGecko market data fetch.

| Column | Type | Nullable | Description |
|---|---|---|---|
| `coin_id` | VARCHAR(50) | No (PK) | CoinGecko identifier (e.g., `bitcoin`, `ethereum`) |
| `symbol` | VARCHAR(10) | No | Ticker symbol, uppercased (e.g., `BTC`, `ETH`) |
| `name` | VARCHAR(100) | No | Full display name (e.g., `Bitcoin`) |
| `category` | VARCHAR(50) | Yes | Coin category from seed data (e.g., `Layer 1`, `DeFi`) |
| `market_cap_rank` | INTEGER | Yes | CoinGecko market cap ranking (1 = largest) |
| `updated_at` | TIMESTAMPTZ | No | Last update timestamp (defaults to `NOW()`) |

---

## Fact Tables

### `fact_market_hourly`

Hourly market snapshots from CoinGecko `/coins/markets` endpoint. One row per coin per hour.

| Column | Type | Nullable | Description |
|---|---|---|---|
| `coin_id` | VARCHAR(50) | No (PK) | Foreign key to `dim_coins.coin_id` |
| `timestamp` | TIMESTAMPTZ | No (PK) | Snapshot timestamp (UTC, hourly) |
| `price_usd` | NUMERIC(20,8) | No | Current price in USD |
| `market_cap` | NUMERIC(24,2) | Yes | Market capitalization in USD |
| `total_volume` | NUMERIC(24,2) | Yes | 24-hour trading volume in USD |
| `price_change_24h_pct` | NUMERIC(10,4) | Yes | Price change over last 24 hours (percentage) |
| `ath_usd` | NUMERIC(20,8) | Yes | All-time high price in USD |
| `circulating_supply` | NUMERIC(24,2) | Yes | Circulating token supply |
| `high_24h` | NUMERIC(20,8) | Yes | 24-hour high price in USD |
| `low_24h` | NUMERIC(20,8) | Yes | 24-hour low price in USD |

**Primary Key:** `(coin_id, timestamp)`
**Indexes:** `idx_market_hourly_ts` on `timestamp DESC`
**Write Pattern:** `INSERT ON CONFLICT DO NOTHING` (idempotent)

---

### `fact_trades_1min`

1-minute OHLCV candles aggregated from Binance WebSocket trade stream.

| Column | Type | Nullable | Description |
|---|---|---|---|
| `pair` | VARCHAR(20) | No (PK) | Trading pair (e.g., `BTCUSDT`, `ETHUSDT`) |
| `window_start` | TIMESTAMPTZ | No (PK) | Window start (UTC, floored to minute boundary) |
| `open_price` | NUMERIC(20,8) | No | First trade price in the window |
| `high_price` | NUMERIC(20,8) | No | Highest trade price in the window |
| `low_price` | NUMERIC(20,8) | No | Lowest trade price in the window |
| `close_price` | NUMERIC(20,8) | No | Last trade price in the window |
| `volume` | NUMERIC(24,8) | No | Total traded quantity (base asset) |
| `vwap` | NUMERIC(20,8) | Yes | Volume-Weighted Average Price: `SUM(price*qty) / SUM(qty)` |
| `trade_count` | INTEGER | No | Number of individual trades in the window |
| `is_partial` | BOOLEAN | No | `TRUE` if window was flushed before completion (e.g., shutdown) |

**Primary Key:** `(pair, window_start)`
**Indexes:** `idx_trades_1min_pair_window_desc` on `pair, window_start DESC`
**Write Pattern:** `INSERT ON CONFLICT DO UPDATE` (idempotent upsert)

---

### `fact_sentiment`

Aggregated sentiment scores per coin per 6-hour window. Combines NewsAPI articles and Reddit posts, scored with VADER + crypto lexicon.

| Column | Type | Nullable | Description |
|---|---|---|---|
| `coin_id` | VARCHAR(50) | No (PK) | Foreign key to `dim_coins.coin_id` |
| `window_start` | TIMESTAMPTZ | No (PK) | 6-hour window start (UTC) |
| `avg_sentiment` | NUMERIC(6,4) | No | Weighted average compound sentiment score [-1, 1] |
| `article_count` | INTEGER | No | Number of news articles in the window |
| `reddit_count` | INTEGER | No | Number of Reddit posts in the window |
| `dominant_source` | VARCHAR(100) | Yes | Most frequent news source in the window |

**Primary Key:** `(coin_id, window_start)`
**Indexes:** `idx_sentiment_window` on `window_start DESC`
**Write Pattern:** `INSERT ON CONFLICT DO UPDATE`

---

### `fact_volume_anomalies`

Volume spike alerts detected by the streaming anomaly detector (3-sigma threshold).

| Column | Type | Nullable | Description |
|---|---|---|---|
| `id` | SERIAL | No (PK) | Auto-incrementing surrogate key |
| `pair` | VARCHAR(20) | No | Trading pair where anomaly was detected |
| `detected_at` | TIMESTAMPTZ | No | Timestamp when the anomaly was flagged |
| `window_start` | TIMESTAMPTZ | No | 1-minute window where the spike occurred |
| `volume` | NUMERIC(24,8) | No | Actual volume of the anomalous window |
| `mean_volume` | NUMERIC(24,8) | No | Rolling 1-hour mean volume at detection time |
| `stddev_volume` | NUMERIC(24,8) | No | Rolling 1-hour standard deviation at detection time |
| `deviation_pct` | NUMERIC(10,2) | No | `(volume - mean) / mean * 100` |
| `nearest_news_event` | TEXT | Yes | Summary of nearest sentiment event within +/- 30 min |

**Primary Key:** `id`
**Indexes:** `idx_anomaly_pair_ts` on `pair, detected_at DESC`
**Write Pattern:** `INSERT` (append-only)

---

## Mart Tables

Populated by dbt. Do not write directly; managed via `dbt run`.

### `mart_market_regime`

Market regime classification per coin per hour based on rolling 24h return and volatility.

| Column | Type | Nullable | Description |
|---|---|---|---|
| `coin_id` | VARCHAR(50) | No (PK) | Foreign key to `dim_coins.coin_id` |
| `timestamp` | TIMESTAMPTZ | No (PK) | Hourly timestamp |
| `price_usd` | NUMERIC(20,8) | No | Price at this timestamp |
| `return_24h` | NUMERIC(10,4) | Yes | Rolling 24-hour return (percentage) |
| `volatility_24h` | NUMERIC(10,4) | Yes | Rolling 24-hour volatility (stddev of hourly returns) |
| `regime` | VARCHAR(20) | No | Classification label (see below) |

**Regime Classification Rules:**

| Regime | Condition |
|---|---|
| Bull | `return_24h > 2%` AND `volatility < 5%` |
| Bear | `return_24h < -2%` AND `volatility < 5%` |
| Volatile Bull | `return_24h > 0%` AND `volatility >= 5%` |
| Volatile Bear | `return_24h <= 0%` AND `volatility >= 5%` |
| Sideways | `|return_24h| <= 2%` AND `volatility < 3%` (or default) |

**Primary Key:** `(coin_id, timestamp)`
**Indexes:** `idx_regime_coin_ts` on `coin_id, timestamp DESC`

---

### `mart_sentiment_correlation`

Rolling 7-day Pearson correlation between sentiment and 6-hour price change, per coin.

| Column | Type | Nullable | Description |
|---|---|---|---|
| `coin_id` | VARCHAR(50) | No (PK) | Foreign key to `dim_coins.coin_id` |
| `computed_at` | TIMESTAMPTZ | No (PK) | When the correlation was computed |
| `correlation_7d` | NUMERIC(8,6) | Yes | 7-day Pearson correlation: sentiment vs. concurrent price change |
| `is_sentiment_driven` | BOOLEAN | No | `TRUE` if `|correlation_7d| > 0.6` |
| `sentiment_lead_6h` | NUMERIC(8,6) | Yes | Correlation: 6h-lagged sentiment vs. current price change |
| `sentiment_lead_12h` | NUMERIC(8,6) | Yes | Correlation: 12h-lagged sentiment vs. current price change |
| `sentiment_lead_24h` | NUMERIC(8,6) | Yes | Correlation: 24h-lagged sentiment vs. current price change |

**Primary Key:** `(coin_id, computed_at)`
**Minimum Data:** Requires >= 5 data points for a valid correlation.

---

### `mart_dashboard`

Pre-computed snapshot for dashboard rendering. One row per coin with latest metrics.

| Column | Type | Nullable | Description |
|---|---|---|---|
| `coin_id` | VARCHAR(50) | No (PK) | Foreign key to `dim_coins.coin_id` |
| `snapshot_time` | TIMESTAMPTZ | No (PK) | Time of the snapshot |
| `current_price` | NUMERIC(20,8) | Yes | Latest price in USD |
| `price_change_1h` | NUMERIC(10,4) | Yes | 1-hour price change (percentage) |
| `price_change_24h` | NUMERIC(10,4) | Yes | 24-hour price change (percentage) |
| `volume_24h` | NUMERIC(24,2) | Yes | 24-hour trading volume in USD |
| `market_cap` | NUMERIC(24,2) | Yes | Market capitalization in USD |
| `sentiment_score` | NUMERIC(6,4) | Yes | Latest 6-hour sentiment compound score |
| `regime` | VARCHAR(20) | Yes | Current market regime label |
| `anomaly_count_1h` | INTEGER | Yes | Volume anomalies in the last hour |

**Primary Key:** `(coin_id, snapshot_time)`
**Indexes:** `idx_dashboard_snapshot` on `snapshot_time DESC`

---

## Parquet Schemas (MinIO)

### Silver Layer: `MARKET_DATA_SCHEMA`

Used for validated market data Parquet files in the `silver` bucket.

| Field | Arrow Type | Nullable | Maps To |
|---|---|---|---|
| `coin_id` | `string` | No | `fact_market_hourly.coin_id` |
| `symbol` | `string` | No | `dim_coins.symbol` |
| `name` | `string` | No | `dim_coins.name` |
| `timestamp` | `timestamp[us, UTC]` | No | `fact_market_hourly.timestamp` |
| `price_usd` | `float64` | No | `fact_market_hourly.price_usd` |
| `market_cap` | `float64` | Yes | `fact_market_hourly.market_cap` |
| `total_volume` | `float64` | Yes | `fact_market_hourly.total_volume` |
| `price_change_24h_pct` | `float64` | Yes | `fact_market_hourly.price_change_24h_pct` |
| `ath_usd` | `float64` | Yes | `fact_market_hourly.ath_usd` |
| `ath_change_pct` | `float64` | Yes | Not stored in PostgreSQL |
| `circulating_supply` | `float64` | Yes | `fact_market_hourly.circulating_supply` |
| `total_supply` | `float64` | Yes | Not stored in PostgreSQL |
| `max_supply` | `float64` | Yes | Not stored in PostgreSQL |
| `market_cap_rank` | `int32` | Yes | `dim_coins.market_cap_rank` |
| `high_24h` | `float64` | Yes | `fact_market_hourly.high_24h` |
| `low_24h` | `float64` | Yes | `fact_market_hourly.low_24h` |

### Silver Layer: `TRADES_1MIN_SCHEMA`

Mirrors `fact_trades_1min` columns exactly.

### Silver Layer: `SENTIMENT_SCHEMA`

Per-article/post sentiment data before aggregation into `fact_sentiment`.

| Field | Arrow Type | Nullable | Description |
|---|---|---|---|
| `source_type` | `string` | No | `"newsapi"` or `"reddit"` |
| `source_name` | `string` | Yes | News outlet name or subreddit |
| `title` | `string` | No | Article/post title |
| `content` | `string` | Yes | Article body or post selftext |
| `url` | `string` | Yes | Source URL |
| `published_at` | `timestamp[us, UTC]` | No | Original publish time |
| `fetched_at` | `timestamp[us, UTC]` | No | When CryptoPulse fetched it |
| `sentiment_compound` | `float64` | No | VADER compound score [-1, 1] |
| `sentiment_positive` | `float64` | No | VADER positive proportion [0, 1] |
| `sentiment_negative` | `float64` | No | VADER negative proportion [0, 1] |
| `sentiment_neutral` | `float64` | No | VADER neutral proportion [0, 1] |
| `upvotes` | `int64` | Yes | Reddit upvotes (NULL for news) |
| `comment_count` | `int64` | Yes | Reddit comment count (NULL for news) |
| `coin_mentions` | `list<string>` | Yes | CoinGecko IDs mentioned in text |

### Bronze Layer: `RAW_TRADE_SCHEMA`

Raw Binance WebSocket trade messages (for validation only; bronze stored as JSON).

| Field | Arrow Type | Description |
|---|---|---|
| `event_type` | `string` | Always `"trade"` |
| `event_time` | `int64` | Event timestamp (epoch ms) |
| `symbol` | `string` | Trading pair (e.g., `BTCUSDT`) |
| `trade_id` | `int64` | Binance trade ID |
| `price` | `string` | Trade price (string from Binance) |
| `quantity` | `string` | Trade quantity (string from Binance) |
| `buyer_order_id` | `int64` | Buyer's order ID |
| `seller_order_id` | `int64` | Seller's order ID |
| `trade_time` | `int64` | Trade execution time (epoch ms) |
| `is_buyer_maker` | `bool` | Whether buyer was the maker |

---

## Kafka Topics

| Topic | Partitions | Retention | Message Format | Key |
|---|---|---|---|---|
| `raw.trades` | 10 | 24 hours | JSON (Binance trade event) | Symbol (e.g., `BTCUSDT`) |
| `dlq.trades` | 1 | 7 days | Original failed message bytes | Original key |

---

## MinIO Buckets

| Bucket | Lifecycle | Partitioning | Contents |
|---|---|---|---|
| `bronze` | 30 days | `source/year=YYYY/month=MM/day=DD/hour=HH/` | Raw JSON from APIs |
| `silver` | 90 days | `source/year=YYYY/month=MM/day=DD/hour=HH/` | Validated Parquet files |
| `gold` | No expiry | `source/year=YYYY/month=MM/day=DD/hour=HH/` | Aggregated exports |
