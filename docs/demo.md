# CryptoPulse -- Full Demo Walkthrough (From Zero)

This guide walks you through a **complete demo** of CryptoPulse starting from a clean state (`make down-v`). Every scenario tells you exactly **what to do**, **what success looks like**, **what failure looks like**, and **how to debug**.

---

## Tech Stack Overview (For Presentation)

| Layer | Technology | Purpose |
|-------|-----------|---------|
| Streaming | Binance WebSocket + Kafka (KRaft) | Real-time trade ingestion |
| Batch Ingestion | CoinGecko, NewsAPI, Google News RSS | Hourly prices + 6-hourly sentiment |
| Orchestration | Apache Airflow 2.10 | DAG scheduling (3 pipelines) |
| Transformation | dbt 1.7 | SQL models (staging/intermediate/marts) |
| Warehouse | PostgreSQL 16 | Analytical queries, 8 tables |
| Data Lake | MinIO (S3-compatible) | Medallion architecture (bronze/silver/gold) |
| Sentiment | VADER + crypto lexicon (50+ terms) | News scoring [-1, +1] |
| API | FastAPI + asyncpg | REST endpoints with Swagger docs |
| Dashboard | Streamlit + Plotly | 4-page interactive UI |
| Monitoring | Prometheus + Grafana | Metrics, dashboards |
| Containerization | Docker Compose | 11 services + 2 init containers |

---

## Phase 0: Clean Slate

```bash
make down-v
```

**What this does:** Stops all containers AND deletes all Docker volumes (PostgreSQL data, Kafka logs, MinIO data, Grafana config). Everything is wiped.

**Success:** All containers stop. Output shows `Removing volume cryptopulse_postgres_data ...` etc.

**Failure:** If containers were never started before, you will see warnings like `No resource found` -- this is fine, ignore it.

---

## Phase 1: Start Everything

```bash
make up
```

**What this does:** Builds 3 Docker images and starts 13 services in dependency order.

### 1.1 Watch Startup Progress

```bash
make status
```

Run this repeatedly (every 15-20 seconds) to watch containers come up.

**Startup order and timing:**

| Order | Container | Expected Time | Health Check |
|-------|-----------|--------------|--------------|
| 1 | postgres | ~10s | `pg_isready` |
| 2 | minio | ~10s | `curl /minio/health/live` |
| 3 | kafka | ~45-60s | Broker API check |
| 4 | init-postgres | ~5s (then exits) | Runs once |
| 5 | init-minio | ~5s (then exits) | Runs once |
| 6 | airflow-init | ~30s (then exits) | DB migrate + create user |
| 7 | airflow-webserver | ~60s | `curl /health` |
| 8 | airflow-scheduler | ~30s | Runs alongside webserver |
| 9 | streaming | ~10s after kafka | `curl :8001/health` |
| 10 | dashboard | ~15s | Streamlit UI |
| 11 | api | ~10s | Uvicorn |
| 12 | prometheus | ~5s | Scraping |
| 13 | grafana | ~10s | UI ready |

**All services healthy: ~2-3 minutes total.**

### How to Know Phase 1 Succeeded

Run `make status` and check:

```
SUCCESS indicators:
- postgres:       "healthy"
- minio:          "healthy"
- kafka:          "healthy"
- streaming:      "healthy"
- airflow-webserver: "healthy"
- init-postgres:  "Exited (0)"
- init-minio:     "Exited (0)"
- airflow-init:   "Exited (0)"
- All other services: "Up" or "running"
```

### How to Know Phase 1 Failed

```
FAILURE indicators:
- Any container shows "Exited (1)" (except init containers which should show Exited 0)
- Any container is "Restarting"
- kafka stays "starting" for more than 2 minutes
- streaming shows "unhealthy"
```

**Debug commands if something fails:**

```bash
# See which containers are unhealthy
make health

# Check specific container logs
docker compose logs postgres
docker compose logs kafka
docker compose logs streaming
docker compose logs airflow-init
docker compose logs init-postgres

# Common issues:
# - kafka: Takes 45-60s on first start. Just wait.
# - airflow-init: If postgres is slow, it may fail and restart. Wait.
# - streaming: Needs kafka healthy first. If kafka is slow, streaming will retry.
# - init-postgres: If it shows "Exited (1)", check: docker compose logs init-postgres
```

---

## Phase 2: Seed Historical Data

```bash
make seed
```

**What this does:** Fetches 7 days of historical price data from CoinGecko for 50 tracked coins. Loads into PostgreSQL `warehouse.fact_market_hourly` and saves raw JSON to MinIO bronze layer.

**Rate limit:** 25 API calls/min (CoinGecko free tier). With 50 coins, this takes about 2-3 minutes.

### How to Know Phase 2 Succeeded

**In the terminal output you will see:**

```
"event":"backfill_coin","coin_id":"bitcoin","progress":"1/50"
"event":"backfill_coin_complete","coin_id":"bitcoin","records":168
...
"event":"backfill_coin","coin_id":"ethereum","progress":"2/50"
"event":"backfill_coin_complete","coin_id":"ethereum","records":168
...
"event":"backfill_complete","total_records":8400,"coins_processed":50
```

Each coin should produce ~168 records (7 days x 24 hours).

**Verify in the database:**

```bash
docker compose exec postgres psql -U cryptopulse -c "SELECT COUNT(*) FROM warehouse.fact_market_hourly;"
```

Expected: ~8,000+ rows.

```bash
docker compose exec postgres psql -U cryptopulse -c "SELECT coin_id, COUNT(*) as records, MIN(timestamp) as oldest, MAX(timestamp) as newest FROM warehouse.fact_market_hourly GROUP BY coin_id ORDER BY coin_id LIMIT 10;"
```

Expected: Each coin has ~168 rows spanning 7 days.

### How to Know Phase 2 Failed

```
FAILURE indicators:
- "backfill_coin_failed" messages in the output
- "429" or "rate limit" errors -- CoinGecko throttled you
- "connection refused" -- postgres or streaming container is down
- Final "total_records" is 0 or very low
```

**Debug:**

```bash
# Check if streaming container is running (seed runs inside it)
docker compose ps streaming

# Check postgres connectivity
docker compose exec postgres psql -U cryptopulse -c "SELECT 1;"

# If rate limited, wait 2 minutes and run again (it's idempotent, safe to rerun)
make seed
```

---

## Phase 3: Verify the Real-Time Streaming Pipeline

This is the first major scenario. The streaming container is already running since Phase 1.

### Scenario 3.1: Check Streaming Health

```bash
curl http://localhost:8001/health
```

**Success:**

```json
{"status": "healthy", "uptime_seconds": 120.5, "producer": "connected", "processor": "running"}
```

**Failure:** Connection refused = streaming container is not running or not healthy. Check `docker compose logs streaming`.

### Scenario 3.2: Verify Live Trades Flowing Into PostgreSQL

Wait at least 2 minutes after `make up` (the streaming service needs to accumulate 1-minute candles before flushing).

```bash
docker compose exec postgres psql -U cryptopulse -c "SELECT pair, window_start, close_price, volume, trade_count FROM warehouse.fact_trades_1min ORDER BY window_start DESC LIMIT 10;"
```

**Success:** You see rows with recent timestamps (within the last few minutes), pairs like BTCUSDT, ETHUSDT, etc., with realistic prices and trade counts.

```
    pair    |       window_start        | close_price  |   volume    | trade_count
------------+---------------------------+--------------+-------------+-------------
 BTCUSDT    | 2026-02-13 10:05:00+00    | 97432.50     | 12.34567    | 847
 ETHUSDT    | 2026-02-13 10:05:00+00    | 3245.67      | 89.12345    | 523
```

**Failure / Need to Wait:**

- **Empty results:** The processor flushes every 60 seconds. Wait 2 minutes and try again.
- **Only 1-2 rows:** Still accumulating. Wait another minute.
- **No BTCUSDT rows at all:** Check `docker compose logs streaming` for WebSocket connection errors.

**Debug streaming issues:**

```bash
# Full streaming logs
docker compose logs -f streaming

# Look for these success messages:
# "event":"producer_connected"
# "event":"websocket_connected"
# "event":"window_flushed","pair":"BTCUSDT"

# Look for these failure messages:
# "event":"websocket_error" -- Binance connection issue
# "event":"kafka_produce_error" -- Kafka is down
# "event":"flush_error" -- PostgreSQL write failed
```

### Scenario 3.3: Check Volume Anomaly Detection

Anomalies are rare (3-sigma events). After the streaming has been running for 60+ minutes (to build a statistical baseline), you can check:

```bash
docker compose exec postgres psql -U cryptopulse -c "SELECT pair, detected_at, volume, mean_volume, deviation_pct, nearest_news_event FROM warehouse.fact_volume_anomalies ORDER BY detected_at DESC LIMIT 5;"
```

**Success:** You see anomaly rows (may be empty if no 3-sigma volume spikes have occurred -- this is normal and expected).

**Note:** Anomalies require 60 data points (60 minutes of 1-min candles) before detection kicks in. Don't expect any in the first hour.

---

## Phase 4: Dashboard Walkthrough (4 Pages)

Open: **http://localhost:8501**

### Scenario 4.1: Main Page

**What you see:** Title "CryptoPulse", description of the 4 pages, sidebar showing "Dashboard is running".

**Success:** Page loads, sidebar shows green "Dashboard is running" badge.

**Failure:** "Connection refused" or blank page. Check: `docker compose logs dashboard`.

### Scenario 4.2: Live Market Page

Click **"Live Market"** in the sidebar.

**What to look for:**

1. **Price Ticker (top)** -- Cards showing BTC, ETH, SOL, etc. with current price and % change. Numbers update every 10 seconds.
2. **Candlestick Chart** -- Select a pair (e.g., BTCUSDT). You see 1-minute candles with a volume bar chart below.
3. **Volume Anomaly Markers** -- Red triangles on the volume chart (if any anomalies detected).
4. **Market Regime Badge** -- Shows "Bull", "Bear", "Sideways", "Volatile Bull", or "Volatile Bear".

**Success indicators:**

- Price ticker shows real dollar amounts (BTC ~$90k-110k, ETH ~$2k-4k)
- Candlestick chart renders with at least a few candles
- Chart auto-refreshes every 10 seconds (you can see the auto-refresh countdown in the top-right)

**What to say during demo:** "This is live data from Binance flowing through Kafka into PostgreSQL. The candlestick chart shows 1-minute OHLCV candles computed from raw trade streams. Every candle represents the aggregation of hundreds of individual trades."

**Failure / Need to Wait:**

- **Price ticker shows zeros or "No data":** Seed data may not have loaded, or the query is looking for `mart_dashboard` data which requires a dbt run. If seeded data appears but the ticker is empty, the mart tables need to be populated first (see Phase 5 -- trigger the market_data_pipeline DAG).
- **Candlestick chart is empty:** Streaming candles need 2+ minutes to accumulate. Wait.
- **"Error" message on the page:** Check `docker compose logs dashboard` for the Python traceback.

### Scenario 4.3: Sentiment Page

Click **"Sentiment"** in the sidebar.

**What to look for:**

1. **Sentiment Heatmap** -- Grid of coins x time windows, color-coded green (positive) to red (negative).
2. **Price vs Sentiment Overlay** -- Select a coin. Dual Y-axis chart: price on the left, sentiment [-1, +1] on the right.
3. **Correlation Leaderboard** -- Table showing which coins are "sentiment-driven" (correlation > 0.6).

**Success after seeding:** You will have price data but NO sentiment data initially (sentiment requires the Airflow pipeline to run). The heatmap may be empty. This is expected.

**After triggering the sentiment pipeline (Phase 5):** The heatmap populates, the overlay chart shows both lines, and the correlation table shows computed values.

**What to say during demo:** "The sentiment pipeline aggregates news from NewsAPI and Google News, scores each article using VADER with our custom crypto lexicon (moon, hodl, rekt, FUD, etc.), and correlates sentiment with price movements over a 7-day rolling window."

### Scenario 4.4: Historical Analytics Page

Click **"Historical"** in the sidebar.

**What to look for:**

1. **Multi-Coin Normalized Comparison** -- All selected coins normalized to 100% at the start, showing relative performance.
2. **Market Regime Timeline** -- Stacked bar chart of Bull/Bear/Sideways periods.
3. **Data Freshness Panel** -- Timestamps showing when each data source was last updated.

**Success after seeding:** You should see 7 days of normalized price comparison. The regime timeline will populate after dbt runs.

**Failure:** Empty charts usually mean the dbt marts have not been built yet. Proceed to Phase 5.

### Scenario 4.5: Pipeline Health Page

Click **"Pipeline Health"** in the sidebar.

**What to look for:**

1. **Embedded Grafana Dashboard** -- If Grafana is configured, you see pipeline metrics.
2. **Service Links** -- Quick links to Airflow, MinIO, API docs, Prometheus.

**Success:** Links render. Grafana iframe may show "No data" initially (normal until Prometheus has scraped metrics for a few minutes).

---

## Phase 5: Airflow DAGs (Batch Orchestration)

Open: **http://localhost:8080** (login: `admin` / `admin`)

### Scenario 5.1: Trigger the Market Data Pipeline

1. Find `market_data_pipeline` in the DAG list.
2. Toggle the **pause switch** to unpause it (switch to blue/on).
3. Click the **Play button** (right side) -> **Trigger DAG**.
4. Click on the DAG name to open it, then switch to **Graph** view.

**Success -- watch tasks turn green one by one:**

```
fetch_coingecko_markets  -> (green, ~10s)
upload_bronze            -> (green, ~5s)
clean_to_silver          -> (green, ~5s)
load_to_postgres         -> (green, ~5s)
run_dbt_staging          -> (green, ~30s)
```

**Total: ~1 minute for the full pipeline.**

**How to verify it worked:**

```bash
# Check that new data landed in postgres
docker compose exec postgres psql -U cryptopulse -c "SELECT coin_id, price_usd, timestamp FROM warehouse.fact_market_hourly ORDER BY timestamp DESC LIMIT 5;"

# Check that mart tables are now populated
docker compose exec postgres psql -U cryptopulse -c "SELECT * FROM warehouse.mart_market_regime ORDER BY timestamp DESC LIMIT 5;"
docker compose exec postgres psql -U cryptopulse -c "SELECT * FROM warehouse.mart_dashboard ORDER BY snapshot_time DESC LIMIT 5;"
```

**What to say during demo:** "The pipeline fetches fresh market data from CoinGecko, stores the raw JSON in the MinIO data lake (bronze), validates and converts to Parquet (silver), loads into PostgreSQL, then runs dbt to build the analytical mart tables -- all orchestrated by Airflow with retry logic, SLA monitoring, and structured logging."

**Failure indicators:**

- Task turns **red** (failed) or **orange** (upstream_failed).
- Click the failed task -> **Log** tab to see the error.

**Common failures and fixes:**

| Task | Error | Fix |
|------|-------|-----|
| `fetch_coingecko_markets` | "429 Too Many Requests" | CoinGecko rate limit. Wait 2 min, retry. |
| `fetch_coingecko_markets` | "Connection timeout" | Network issue. Click retry. |
| `upload_bronze` | "Bucket does not exist" | init-minio failed. Run: `docker compose run --rm init-minio` |
| `load_to_postgres` | "relation does not exist" | init-postgres failed. Run: `docker compose run --rm init-postgres` |
| `run_dbt_staging` | "compilation error" | Check dbt model SQL. View task log for details. |

### Scenario 5.2: Trigger the Sentiment Pipeline

1. Find `sentiment_pipeline` in the DAG list.
2. **Unpause** it.
3. Click **Trigger DAG**.
4. Watch the Graph view.

**Success -- tasks turn green:**

```
fetch_newsapi              -> (green, ~10s)
fetch_google_news          -> (green, ~15s)
score_news_sentiment       -> (green, ~5s)
score_google_news_sentiment -> (green, ~5s)
upload_news_bronze         -> (green, ~5s)
upload_google_news_bronze  -> (green, ~5s)
clean_news_silver          -> (green, ~5s)
clean_google_news_silver   -> (green, ~5s)
load_sentiment_to_postgres -> (green, ~5s)
run_dbt_sentiment_marts    -> (green, ~30s)
```

**Verify:**

```bash
docker compose exec postgres psql -U cryptopulse -c "SELECT coin_id, window_start, avg_sentiment, article_count, google_news_count, dominant_source FROM warehouse.fact_sentiment ORDER BY window_start DESC LIMIT 10;"
```

Expected: Rows with sentiment scores between -1 and +1, article counts > 0.

```bash
docker compose exec postgres psql -U cryptopulse -c "SELECT * FROM warehouse.mart_sentiment_correlation ORDER BY computed_at DESC LIMIT 5;"
```

Expected: Correlation values for each coin.

**After this succeeds:** Go back to the Dashboard **Sentiment page** -- the heatmap and correlation table should now be populated.

**Common failures:**

| Task | Error | Fix |
|------|-------|-----|
| `fetch_newsapi` | "401 Unauthorized" | NEWSAPI_KEY in `.env` is invalid or expired. Get a new free key from newsapi.org. |
| `fetch_newsapi` | "426 rateLimited" | Free tier: 100 requests/day. If you already used them, wait until tomorrow or the Google News tasks will still work. |
| `fetch_google_news` | "No articles found" | Rare. Google News RSS may be temporarily unavailable. Retry. |

### Scenario 5.3: Trigger the dbt Daily Refresh

1. Find `dbt_daily_refresh` in the DAG list.
2. **Unpause** and **Trigger DAG**.

**Success:**

```
dbt_seed     -> (green, ~10s)
dbt_run_full -> (green, ~60s)
dbt_test     -> (green, ~15s)
```

**What to say during demo:** "The dbt daily refresh rebuilds all models from scratch, runs data quality tests to ensure no negative prices, no sentiment values outside [-1, +1], and no future timestamps, then updates the mart tables used by the dashboard."

**Verify dbt tests passed:**

Click `dbt_test` task -> Log. You should see:

```
Finished running 3 tests ... PASS=3 WARN=0 ERROR=0 SKIP=0
```

---

## Phase 6: Data Lake (MinIO)

Open: **http://localhost:9001** (login: `minioadmin` / `changeme_minio_password`)

### Scenario 6.1: Browse the Bronze Layer

1. Click **Object Browser** in the sidebar.
2. Click the **bronze** bucket.
3. Navigate the Hive-style partitioned folder structure: `market_data/year=2026/month=02/day=13/hour=10/`
4. Click on a `.json` file to preview or download.

**Success:** You see JSON files with raw CoinGecko API responses. Each file contains full market data for all tracked coins.

**What to say during demo:** "Bronze is our immutable audit trail. The exact API responses, untouched. We partitioned by date using Hive-style paths for easy querying."

### Scenario 6.2: Browse the Silver Layer

1. Click the **silver** bucket.
2. Navigate the partitioned folders.
3. You will see `.parquet` files.

**Success:** Parquet files exist. They are smaller than the corresponding JSON files (compression + columnar format).

**What to say during demo:** "Silver is our cleaned and validated data. We converted JSON to Parquet using PyArrow with explicit schemas. 10x query performance, 5x compression. Any data that fails schema validation is rejected."

### Scenario 6.3: No Gold Bucket Content Yet

The **gold** bucket exists but is currently empty (gold-level data lives in the PostgreSQL mart tables instead).

---

## Phase 7: FastAPI REST Endpoints

Open: **http://localhost:8000/docs** (Swagger UI)

### Scenario 7.1: Health Check

Expand `GET /health`, click **Try it out** -> **Execute**.

**Success:**

```json
{"status": "healthy", "version": "1.0.0"}
```

### Scenario 7.2: Query Prices

Expand `GET /api/v1/prices`, click **Try it out**.
- Set `coin_id` to `bitcoin`
- Set `limit` to `24`
- Click **Execute**

**Success:** JSON array of 24 hourly price records with fields: `coin_id`, `timestamp`, `price_usd`, `market_cap`, `total_volume`, `price_change_24h_pct`.

**Failure:** Empty array `[]` = no data in `fact_market_hourly`. Run `make seed` or trigger the market_data_pipeline DAG.

### Scenario 7.3: Query Live Trades

Expand `GET /api/v1/prices/live`, click **Try it out**.
- Set `pair` to `BTCUSDT`
- Set `minutes` to `60`
- Click **Execute**

**Success:** JSON array of 1-minute OHLCV candles: `pair`, `window_start`, `open_price`, `high_price`, `low_price`, `close_price`, `volume`, `vwap`, `trade_count`.

**Failure:** Empty array = streaming has not been running long enough. Wait 2+ minutes.

### Scenario 7.4: Query Sentiment

Expand `GET /api/v1/sentiment`, click **Try it out**.
- Set `coin_id` to `bitcoin`
- Set `days` to `7`
- Click **Execute**

**Success:** JSON array with sentiment records: `avg_sentiment`, `article_count`, `google_news_count`, `dominant_source`.

**Failure:** Empty array = the sentiment pipeline hasn't run yet. Go to Airflow and trigger `sentiment_pipeline`.

### Scenario 7.5: Query Sentiment Correlations

Expand `GET /api/v1/sentiment/correlations`, click **Try it out** -> **Execute**.

**Success:** JSON array showing each coin's `correlation_7d`, `is_sentiment_driven`, and sentiment lead values (6h/12h/24h).

**Failure:** Requires both market data AND sentiment data plus a dbt run.

### Scenario 7.6: Query Volume Anomaly Alerts

Expand `GET /api/v1/alerts`, click **Try it out**.
- Set `pair` to `BTCUSDT`
- Click **Execute**

**Success:** JSON array of anomaly events with `volume`, `mean_volume`, `deviation_pct`, `nearest_news_event`. May be empty if no anomalies have been detected yet.

**What to say during demo:** "The API is fully async using asyncpg connection pools. Any external system -- a trading bot, mobile app, or BI tool -- can consume this data. Auto-generated Swagger docs make integration trivial."

---

## Phase 8: Monitoring Stack

### Scenario 8.1: Prometheus

Open: **http://localhost:9090**

1. In the query box type: `up`
2. Click **Execute**
3. Switch to the **Graph** tab.

**Success:** You see targets with `up{} = 1` for the streaming service.

**Try another query:** `trades_processed_total` -- shows how many trades the streaming service has processed.

### Scenario 8.2: Grafana

Open: **http://localhost:3001** (login: `admin` / `admin`)

1. Look for a pre-provisioned **CryptoPulse Pipeline Health** dashboard in the sidebar under Dashboards.
2. If present, open it.

**Success:** Dashboard panels showing streaming metrics, Kafka lag, and service health.

**If "No data" on panels:** Prometheus needs a few minutes to scrape metrics. Wait 2-3 minutes and refresh.

---

## Phase 9: Verify Database (Warehouse Deep Dive)

These queries demonstrate the full data lifecycle.

### 9.1: Dimension Table

```bash
docker compose exec postgres psql -U cryptopulse -c "SELECT coin_id, symbol, name, market_cap_rank FROM warehouse.dim_coins ORDER BY market_cap_rank LIMIT 10;"
```

**Success:** Top 10 coins by market cap rank (BTC, ETH, SOL, BNB, etc.).

### 9.2: Fact Tables Row Counts

```bash
docker compose exec postgres psql -U cryptopulse -c "
SELECT 'fact_market_hourly' as table_name, COUNT(*) as rows FROM warehouse.fact_market_hourly
UNION ALL
SELECT 'fact_trades_1min', COUNT(*) FROM warehouse.fact_trades_1min
UNION ALL
SELECT 'fact_sentiment', COUNT(*) FROM warehouse.fact_sentiment
UNION ALL
SELECT 'fact_volume_anomalies', COUNT(*) FROM warehouse.fact_volume_anomalies
ORDER BY table_name;
"
```

**Expected ranges (after full demo):**

| Table | Expected Rows |
|-------|--------------|
| fact_market_hourly | 8,000+ (from seed) + more from pipeline |
| fact_trades_1min | 10 x (minutes since startup). e.g., 30 min = ~300 rows |
| fact_sentiment | 0 until sentiment pipeline runs, then 10-50 |
| fact_volume_anomalies | 0 to a few (3-sigma events are rare) |

### 9.3: Mart Tables (dbt Output)

```bash
docker compose exec postgres psql -U cryptopulse -c "SELECT coin_id, regime, COUNT(*) FROM warehouse.mart_market_regime GROUP BY coin_id, regime ORDER BY coin_id, regime LIMIT 20;"
```

**Success:** Shows how many hours each coin spent in each regime (Bull/Bear/Sideways/Volatile Bull/Volatile Bear).

---

## Phase 10: Chaos Engineering (Fault Tolerance Demo)

### Scenario 10.1: Kill the Streaming Service

```bash
docker stop cryptopulse-streaming
```

**Observe:**

- Dashboard Live Market page: Candlestick chart stops updating (no new candles appear).
- Run: `docker compose exec postgres psql -U cryptopulse -c "SELECT MAX(window_start) FROM warehouse.fact_trades_1min;"` -- the timestamp is frozen.

### Scenario 10.2: Recover the Streaming Service

```bash
docker start cryptopulse-streaming
```

**Observe (within 30 seconds):**

- `docker compose logs -f streaming` shows: `"event":"websocket_connected"`, then `"event":"window_flushed"`.
- Dashboard Live Market page: New candles start appearing again.
- The service reconnects to Binance WebSocket with exponential backoff and resumes consuming from Kafka where it left off (offset tracking).

**What to say during demo:** "The streaming service has automatic reconnection with exponential backoff. Kafka retains messages, so no data is lost during the outage. When the consumer restarts, it picks up from the last committed offset."

### Scenario 10.3: Kill Kafka (More Aggressive)

```bash
docker stop cryptopulse-kafka
```

**Observe:**

- Streaming logs: `"event":"kafka_produce_error"` -- the producer cannot send messages.
- The producer buffers messages locally and retries.

**Recover:**

```bash
docker start cryptopulse-kafka
```

**Observe:** After Kafka restarts (~45s), the streaming service reconnects and resumes. Check `docker compose logs -f streaming`.

---

## Phase 11: Full Dashboard Showcase Checklist

After all pipelines have run, go through each dashboard page and verify:

| Page | Feature | What to Show | Data Required |
|------|---------|-------------|---------------|
| Live Market | Price Ticker | BTC, ETH, SOL prices with % change | mart_dashboard (dbt run) |
| Live Market | Candlestick Chart | 1-min candles for selected pair | fact_trades_1min (streaming, 2+ min) |
| Live Market | Volume Anomalies | Red markers on chart (if any) | fact_volume_anomalies (streaming, 60+ min) |
| Live Market | Regime Badge | "Bull" / "Bear" label | mart_market_regime (dbt run) |
| Sentiment | Heatmap | Color grid of coins x time | fact_sentiment (sentiment pipeline) |
| Sentiment | Price vs Sentiment | Dual-axis overlay chart | Both price + sentiment data |
| Sentiment | Correlation Table | Coin, correlation_7d, is_driven | mart_sentiment_correlation (dbt) |
| Historical | Normalized Comparison | Multi-coin line chart (base 100%) | fact_market_hourly (seed) |
| Historical | Regime Timeline | Stacked bars Bull/Bear/Sideways | mart_market_regime (dbt) |
| Historical | Data Freshness | Last updated timestamps | All fact tables |
| Pipeline Health | Grafana Embed | System metrics | Prometheus (2+ min running) |
| Pipeline Health | Service Links | Clickable links to all UIs | All services running |

---

## Quick Reference: All Service URLs

| Service | URL | Credentials |
|---------|-----|-------------|
| Dashboard | http://localhost:8501 | None |
| FastAPI Docs | http://localhost:8000/docs | None |
| FastAPI ReDoc | http://localhost:8000/redoc | None |
| Airflow | http://localhost:8080 | admin / admin |
| MinIO Console | http://localhost:9001 | minioadmin / changeme_minio_password |
| Grafana | http://localhost:3001 | admin / admin |
| Prometheus | http://localhost:9090 | None |
| Streaming Health | http://localhost:8001/health | None |
| Streaming Metrics | http://localhost:8001/metrics | None |
| PostgreSQL | localhost:5433 | cryptopulse / changeme_postgres_password |

---

## Quick Reference: Debug Commands

```bash
# Overall status of all containers
make status
make health

# Follow all logs
make logs

# Follow specific service logs
docker compose logs -f streaming
docker compose logs -f airflow-scheduler
docker compose logs -f dashboard
docker compose logs -f api

# Check database directly
docker compose exec postgres psql -U cryptopulse -c "SET search_path TO warehouse; \dt"

# Check MinIO buckets
docker compose exec minio mc ls local/bronze/
docker compose exec minio mc ls local/silver/

# Re-initialize if schemas are missing
docker compose run --rm init-postgres
docker compose run --rm init-minio

# Re-seed if data is missing
make seed

# Full restart (keeps data)
make restart

# Nuclear option (destroys all data, start over)
make down-v && make up && make seed
```

---

## Recommended Demo Flow (Optimized Order)

1. `make down-v` -- Start clean
2. `make up` -- Start everything
3. Wait 2-3 min for all containers to become healthy (`make status`)
4. `make seed` -- Load 7 days of historical data (~2-3 min)
5. Open **Airflow** (http://localhost:8080) -- Trigger `market_data_pipeline` -- Watch tasks go green
6. While Airflow runs: Open **MinIO** (http://localhost:9001) -- Browse bronze/silver buckets
7. Trigger `sentiment_pipeline` in Airflow
8. Open **Dashboard** (http://localhost:8501) -- Walk through all 4 pages
9. Open **FastAPI Docs** (http://localhost:8000/docs) -- Try each endpoint
10. Open **Grafana** (http://localhost:3001) -- Show monitoring
11. Run the **database verification queries** (Phase 9)
12. Optionally demo **chaos engineering** (Phase 10)
13. Trigger `dbt_daily_refresh` in Airflow -- Show data quality tests passing
