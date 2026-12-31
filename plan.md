# CryptoPulse — Real-Time Cryptocurrency Market Intelligence Platform

## Vision

CryptoPulse is an end-to-end data engineering platform that ingests, processes, and visualizes cryptocurrency market data alongside news sentiment in real time. It answers one question: **"What is the market doing right now, why, and what patterns emerge over time?"**

The platform correlates live trade streams from Binance with scheduled market snapshots from CoinGecko and sentiment analysis from NewsAPI/Reddit, producing a live dashboard that updates in real time and refreshes aggregated insights every hour.

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                            DATA SOURCES                                     │
│                                                                             │
│  ┌──────────────┐   ┌──────────────┐   ┌──────────────────────┐            │
│  │  CoinGecko   │   │   NewsAPI /  │   │  Binance WebSocket   │            │
│  │  REST API    │   │   Reddit API │   │  (Live Trades)       │            │
│  │  (Batch)     │   │   (Batch)    │   │  (Real-Time)         │            │
│  └──────┬───────┘   └──────┬───────┘   └──────────┬───────────┘            │
│         │                  │                      │                         │
└─────────┼──────────────────┼──────────────────────┼─────────────────────────┘
          │                  │                      │
          ▼                  ▼                      ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                         INGESTION LAYER                                     │
│                                                                             │
│  ┌──────────────────────────┐    ┌──────────────────────────────┐          │
│  │  Airflow DAGs            │    │  Kafka Producer              │          │
│  │  • fetch_market_data     │    │  • binance_ws_producer.py    │          │
│  │  • fetch_news_sentiment  │    │  • Topic: raw.trades         │          │
│  │  (Hourly + Daily)        │    │  • Topic: raw.orderbook      │          │
│  └──────────┬───────────────┘    └──────────────┬───────────────┘          │
│             │                                   │                           │
└─────────────┼───────────────────────────────────┼───────────────────────────┘
              │                                   │
              ▼                                   ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                         STORAGE LAYER (Lakehouse)                           │
│                                                                             │
│  ┌───────────────────────────────────────────────────────────┐              │
│  │  MinIO (S3-compatible Data Lake)                          │              │
│  │  ├── bronze/   ← raw JSON (immutable landing zone)        │              │
│  │  ├── silver/   ← cleaned Parquet (deduplicated, typed)    │              │
│  │  └── gold/     ← aggregated Parquet (business-ready)      │              │
│  └───────────────────────────┬───────────────────────────────┘              │
│                              │                                              │
│  ┌───────────────────────────▼───────────────────────────────┐              │
│  │  PostgreSQL (Data Warehouse — serving layer)               │              │
│  │  ├── dim_coins         (coin metadata)                     │              │
│  │  ├── fact_market_hourly (OHLCV per hour)                   │              │
│  │  ├── fact_trades_1min   (1-min aggregated trades)          │              │
│  │  ├── fact_sentiment     (news sentiment scores)            │              │
│  │  └── mart_dashboard     (pre-computed dashboard views)     │              │
│  └───────────────────────────────────────────────────────────┘              │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
              │
              ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                      TRANSFORMATION LAYER                                   │
│                                                                             │
│  ┌──────────────────────────────────────────────────────┐                   │
│  │  dbt (SQL transformations in PostgreSQL)              │                   │
│  │  ├── staging models     (type casting, renaming)      │                   │
│  │  ├── intermediate       (joins, dedup, enrichment)    │                   │
│  │  └── marts              (business aggregations)       │                   │
│  └──────────────────────────────────────────────────────┘                   │
│                                                                             │
│  ┌──────────────────────────────────────────────────────┐                   │
│  │  Kafka Consumer + Faust/Pandas (stream processing)    │                   │
│  │  • 1-minute trade aggregation (OHLCV)                 │                   │
│  │  • Rolling VWAP computation                           │                   │
│  │  • Anomaly detection (volume spikes)                  │                   │
│  └──────────────────────────────────────────────────────┘                   │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
              │
              ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                       SERVING & MONITORING                                  │
│                                                                             │
│  ┌────────────────────┐  ┌────────────────────┐  ┌──────────────────┐      │
│  │  Streamlit          │  │  FastAPI            │  │  Grafana          │      │
│  │  Live Dashboard     │  │  /api/v1/prices     │  │  Pipeline Health  │      │
│  │  (Public URL)       │  │  /api/v1/sentiment  │  │  Kafka Lag        │      │
│  │                     │  │  /api/v1/alerts     │  │  Airflow Metrics  │      │
│  └────────────────────┘  └────────────────────┘  └──────────────────┘      │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## Data Sources

### Source 1 — CoinGecko API (Batch, Hourly)

- **Endpoint**: `/api/v3/coins/markets` + `/api/v3/coins/{id}/market_chart`
- **Data**: Top 50 coins — price, market cap, volume, 24h change, ATH, supply
- **Format**: JSON
- **Rate limit**: 30 calls/min (free tier)
- **Schedule**: Every hour via Airflow
- **Coins tracked**: BTC, ETH, SOL, BNB, XRP, ADA, DOGE, AVAX, DOT, LINK + 40 others

### Source 2 — NewsAPI + Reddit (Batch, Every 6 Hours)

- **NewsAPI**: `/v2/everything?q=bitcoin OR ethereum OR crypto`
- **Reddit**: PRAW library → r/cryptocurrency, r/bitcoin, r/ethereum (hot + new posts)
- **Data**: Title, content, source, timestamp, upvotes, comment count
- **Enrichment**: Sentiment score computed via TextBlob/VADER at ingestion
- **Schedule**: Every 6 hours via Airflow

### Source 3 — Binance WebSocket (Real-Time, Continuous)

- **Endpoint**: `wss://stream.binance.com:9443/ws`
- **Streams**: `btcusdt@trade`, `ethusdt@trade`, `solusdt@trade` (+ 7 more pairs)
- **Data**: Trade price, quantity, timestamp, buyer/seller maker flag
- **Throughput**: ~100-500 messages/second
- **Sink**: Kafka topic `raw.trades`

---

## Technology Stack

| Layer | Technology | Justification |
|---|---|---|
| **Ingestion (Batch)** | Python + httpx | Async HTTP for parallel API calls, lightweight |
| **Ingestion (Stream)** | Kafka (KRaft mode) | Industry standard, handles Binance throughput, exactly-once semantics |
| **Kafka Producer** | Python + confluent-kafka | Official client, high performance, schema registry compatible |
| **Data Lake** | MinIO | S3-compatible, runs locally in Docker, free, medallion architecture support |
| **Data Warehouse** | PostgreSQL 16 | Robust, free, excellent dbt support, great for analytical queries with proper indexing |
| **Table Format** | Parquet files (via Pandas/PyArrow) | Columnar, compressed, schema-enforced — used in MinIO bronze/silver/gold |
| **Transformation (Batch)** | dbt-core + dbt-postgres | SQL-first, testable, documented, DAG-based lineage |
| **Transformation (Stream)** | Python Kafka Consumer + Pandas | Lightweight stream processor for 1-min OHLCV windows |
| **Orchestration** | Apache Airflow 2.9 | Industry standard, rich UI, dependency management, retry/alerting built-in |
| **Dashboard** | Streamlit | Python-native, real-time refresh, easy deployment, interactive |
| **API** | FastAPI | Async, auto-documented (Swagger), high performance |
| **Monitoring** | Grafana + Prometheus | Pipeline health, Kafka consumer lag, Airflow task duration |
| **Logging** | structlog (Python) | JSON-structured logs, correlation IDs, machine-parseable |
| **Testing** | pytest + dbt tests + Great Expectations | Unit tests, data quality tests, schema validation |
| **Containerization** | Docker + Docker Compose | Single `docker-compose up` for entire stack |
| **Sentiment Analysis** | VADER (nltk) | No API dependency, fast, good for social media text |

---

## Medallion Architecture (Data Lake — MinIO)

### Bronze Layer (Raw)
- Immutable JSON dumps exactly as received from APIs
- Partitioned by `source/year/month/day/hour/`
- Retained for 30 days (lifecycle policy)
- No transformations, no schema enforcement

### Silver Layer (Cleaned)
- Parquet format, schema-enforced via PyArrow
- Deduplication by composite key (coin_id + timestamp)
- Type casting (strings → floats, ISO timestamps → datetime)
- Null handling (forward-fill for missing prices, drop for missing IDs)

### Gold Layer (Business-Ready)
- Pre-aggregated Parquet for dashboard consumption
- Hourly OHLCV candles, daily summaries, sentiment-price correlation matrices
- Loaded into PostgreSQL for fast serving

---

## 5 Business Transformations

### T1 — 1-Minute OHLCV Aggregation (Stream)
**Input**: Raw trades from Kafka (`raw.trades`)
**Logic**: Window every 60 seconds per trading pair → compute Open, High, Low, Close, Volume, VWAP, trade count
**Output**: `fact_trades_1min` in PostgreSQL + `silver/trades_1min/` in MinIO

### T2 — Sentiment Scoring & Aggregation (Batch)
**Input**: Raw news articles + Reddit posts
**Logic**: VADER compound score per article → weighted average per coin per 6-hour window (weighted by source reliability: major outlets ×2, Reddit ×1)
**Output**: `fact_sentiment` with columns: coin_id, window_start, avg_sentiment, article_count, dominant_source

### T3 — Market Regime Classification (Batch — dbt)
**Input**: `fact_market_hourly`
**Logic**: Rolling 24h return + rolling 24h volatility (std of hourly returns) → classify into regimes:
- **Bull**: return > 2% AND volatility < 5%
- **Bear**: return < -2% AND volatility < 5%
- **Volatile Bull**: return > 0% AND volatility ≥ 5%
- **Volatile Bear**: return ≤ 0% AND volatility ≥ 5%
- **Sideways**: |return| ≤ 2% AND volatility < 3%

**Output**: `mart_market_regime`

### T4 — Sentiment-Price Correlation Enrichment (Batch — dbt)
**Input**: `fact_market_hourly` JOIN `fact_sentiment`
**Logic**: For each coin, compute rolling 7-day Pearson correlation between sentiment score and price change. Flag coins where |correlation| > 0.6 as "sentiment-driven". Compute sentiment lead/lag (does sentiment predict price move by 6h/12h/24h?)
**Output**: `mart_sentiment_correlation`

### T5 — Volume Anomaly Detection (Stream)
**Input**: `fact_trades_1min`
**Logic**: Rolling 1-hour mean + stddev of volume. Flag any minute where volume > mean + 3×stddev as anomaly. Enrich with % deviation and nearest news event (time-join with sentiment table within ±30 min window).
**Output**: `fact_volume_anomalies` → triggers alert in dashboard

---

## Airflow DAGs

### DAG 1: `market_data_pipeline` (Hourly)
```
fetch_coingecko_markets  →  upload_bronze_minio  →  clean_to_silver  →  load_to_postgres  →  dbt_run_staging  →  dbt_run_marts
                                                                                                      ↑
fetch_coingecko_charts   →  upload_bronze_minio  →  clean_to_silver  →  load_to_postgres  ───────────┘
```
- **Schedule**: `0 * * * *` (every hour)
- **Retry**: 3 retries, 5-min delay, exponential backoff on API tasks
- **SLA**: Alert if DAG exceeds 15 minutes

### DAG 2: `sentiment_pipeline` (Every 6 Hours)
```
fetch_newsapi  →  score_sentiment  →  upload_bronze  →  clean_to_silver  →  load_to_postgres  →  dbt_run_sentiment_marts
                                            ↑
fetch_reddit   →  score_sentiment  →  upload_bronze  ┘
```
- **Schedule**: `0 */6 * * *`
- **Retry**: 3 retries, 2-min delay on API tasks
- **Timeout**: 10 minutes per task

### DAG 3: `dbt_full_refresh` (Daily at 02:00 UTC)
```
dbt_seed  →  dbt_run_full  →  dbt_test  →  notify_on_failure
```
- **Schedule**: `0 2 * * *`
- **dbt tests**: not_null, unique, accepted_values, relationships, custom data quality

### Streaming Service (Always-On)
```
binance_ws_producer.py  →  Kafka (raw.trades)  →  stream_processor.py  →  PostgreSQL (fact_trades_1min)
                                                                        →  MinIO (silver/trades_1min/)
```
- Runs as a Docker service (not Airflow-managed)
- Supervised with auto-restart on failure
- Heartbeat every 30s logged to structlog

---

## Dashboard (Streamlit)

### Page 1 — Live Market Overview
- Real-time price ticker (top 10 coins, auto-refresh 10s)
- 1-minute candlestick chart (Plotly) for selected coin
- Volume anomaly alerts (red markers on chart)
- Market regime badge (current state per coin)

### Page 2 — Sentiment Analysis
- Sentiment heatmap (coins × time windows, color = sentiment score)
- News feed with sentiment color coding (green/red/gray)
- Sentiment vs Price overlay chart (dual Y-axis)
- Correlation leaderboard (most sentiment-driven coins)

### Page 3 — Historical Analytics
- Multi-coin comparison (normalized price chart)
- Volume distribution histograms
- Market regime timeline (stacked bar over 30 days)
- Data quality metrics (freshness, completeness, record counts)

### Page 4 — Pipeline Health (Embedded Grafana)
- Airflow task success/failure rates
- Kafka consumer lag
- Data freshness per source
- Error log stream

**Deployment**: Streamlit Cloud (free tier) or Docker container with Nginx reverse proxy on a small VPS.

---

## Project Structure

```
cyptor/
├── docker-compose.yml              # Full stack: Kafka, MinIO, PostgreSQL, Airflow, Streamlit, Grafana
├── Dockerfile.airflow               # Custom Airflow image with dependencies
├── Dockerfile.streaming             # Kafka producer + stream processor
├── Dockerfile.dashboard             # Streamlit app
├── .env.example                     # Template for environment variables
├── Makefile                         # Shortcuts: make up, make down, make test, make seed
├── requirements.txt                 # Python dependencies (pinned versions)
│
├── airflow/
│   ├── dags/
│   │   ├── market_data_pipeline.py
│   │   ├── sentiment_pipeline.py
│   │   └── dbt_daily_refresh.py
│   ├── plugins/
│   │   └── hooks/
│   │       └── minio_hook.py
│   └── config/
│       └── airflow.cfg
│
├── ingestion/
│   ├── __init__.py
│   ├── coingecko.py                 # CoinGecko API client
│   ├── newsapi.py                   # NewsAPI client
│   ├── reddit.py                    # Reddit/PRAW client
│   ├── sentiment.py                 # VADER sentiment scoring
│   └── utils.py                     # Retry decorator, rate limiter, logging setup
│
├── streaming/
│   ├── __init__.py
│   ├── binance_producer.py          # WebSocket → Kafka producer
│   ├── stream_processor.py          # Kafka consumer → 1-min OHLCV → PostgreSQL
│   └── anomaly_detector.py          # Volume spike detection
│
├── storage/
│   ├── __init__.py
│   ├── minio_client.py              # MinIO upload/download helpers
│   ├── postgres_client.py           # SQLAlchemy models + connection
│   └── schemas.py                   # PyArrow schemas for Parquet validation
│
├── dbt_cryptopulse/
│   ├── dbt_project.yml
│   ├── profiles.yml
│   ├── models/
│   │   ├── staging/
│   │   │   ├── stg_market_data.sql
│   │   │   ├── stg_trades.sql
│   │   │   └── stg_sentiment.sql
│   │   ├── intermediate/
│   │   │   ├── int_hourly_ohlcv.sql
│   │   │   └── int_sentiment_agg.sql
│   │   └── marts/
│   │       ├── mart_market_regime.sql
│   │       ├── mart_sentiment_correlation.sql
│   │       └── mart_dashboard.sql
│   ├── tests/
│   │   ├── assert_price_positive.sql
│   │   ├── assert_sentiment_range.sql
│   │   └── assert_no_future_timestamps.sql
│   └── seeds/
│       └── coin_metadata.csv
│
├── dashboard/
│   ├── app.py                       # Streamlit entry point
│   ├── pages/
│   │   ├── 1_live_market.py
│   │   ├── 2_sentiment.py
│   │   ├── 3_historical.py
│   │   └── 4_pipeline_health.py
│   └── components/
│       ├── charts.py                # Plotly chart builders
│       ├── metrics.py               # KPI card components
│       └── data_loader.py           # Cached PostgreSQL queries
│
├── api/
│   ├── main.py                      # FastAPI app
│   ├── routers/
│   │   ├── prices.py
│   │   ├── sentiment.py
│   │   └── alerts.py
│   └── schemas.py                   # Pydantic response models
│
├── monitoring/
│   ├── grafana/
│   │   ├── provisioning/
│   │   │   ├── dashboards/
│   │   │   │   └── pipeline_health.json
│   │   │   └── datasources/
│   │   │       └── prometheus.yml
│   │   └── grafana.ini
│   └── prometheus/
│       └── prometheus.yml
│
├── tests/
│   ├── conftest.py                  # Fixtures: mock API responses, test DB
│   ├── test_coingecko.py            # Test API parsing + error handling
│   ├── test_sentiment.py            # Test VADER scoring logic
│   ├── test_ohlcv_aggregation.py    # Test 1-min candle computation
│   ├── test_anomaly_detection.py    # Test volume spike detection
│   ├── test_schema_validation.py    # Test Parquet schema enforcement
│   ├── test_data_quality.py         # Test no nulls in PKs, valid ranges
│   └── test_transformations.py      # Test dbt model outputs
│
├── scripts/
│   ├── init_minio_buckets.py        # Create bronze/silver/gold buckets
│   ├── init_postgres_schema.py      # Create tables + indexes
│   └── seed_historical_data.py      # Backfill 7 days of historical data
│
├── docs/
│   ├── architecture_diagram.png     # Generated from Mermaid/Draw.io
│   ├── rapport.pdf                  # Technical report (≤15 pages)
│   └── data_dictionary.md           # Column descriptions for all tables
│
└── README.md                        # Full project documentation
```

---

## Docker Compose Services

| Service | Image | Ports | Depends On |
|---|---|---|---|
| `postgres` | postgres:16-alpine | 5432 | — |
| `minio` | minio/minio:latest | 9000, 9001 | — |
| `kafka` | apache/kafka:3.7 (KRaft) | 9092 | — |
| `airflow-webserver` | custom (Dockerfile.airflow) | 8080 | postgres, minio |
| `airflow-scheduler` | custom (Dockerfile.airflow) | — | postgres, minio |
| `airflow-init` | custom (Dockerfile.airflow) | — | postgres |
| `streaming` | custom (Dockerfile.streaming) | — | kafka, postgres, minio |
| `dashboard` | custom (Dockerfile.dashboard) | 8501 | postgres |
| `api` | custom (Dockerfile.dashboard) | 8000 | postgres |
| `grafana` | grafana/grafana:latest | 3000 | prometheus |
| `prometheus` | prom/prometheus:latest | 9090 | — |

**Total**: 11 containers, single `docker-compose up -d` to launch everything.

---

## Logging & Reliability

### Structured Logging (structlog)
```python
# Every log entry includes:
{
    "timestamp": "2026-02-09T14:23:01Z",
    "level": "info",
    "event": "coingecko_fetch_complete",
    "correlation_id": "abc-123",
    "source": "coingecko",
    "records_fetched": 50,
    "duration_ms": 1234,
    "dag_run_id": "market_data_pipeline__2026-02-09T14:00:00"
}
```

### Retry Strategy
- **API ingestion tasks**: 3 retries, exponential backoff (30s, 60s, 120s), with jitter
- **Kafka producer**: Built-in retries (acks=all, retries=5, retry.backoff.ms=1000)
- **PostgreSQL writes**: Retry on connection errors (3 attempts, 10s delay)
- **Stream processor**: Auto-restart on crash (Docker `restart: always` + internal reconnect logic)

### Alerting
- Airflow email/Slack on DAG failure
- Grafana alert if Kafka consumer lag > 10,000 messages
- Grafana alert if data freshness > 2× expected interval

---

## Testing Plan (≥ 8 Tests)

| # | Test | Type | File | What It Validates |
|---|---|---|---|---|
| 1 | `test_coingecko_parsing` | Unit | test_coingecko.py | CoinGecko JSON → structured dict, handles missing fields |
| 2 | `test_sentiment_scoring` | Unit | test_sentiment.py | VADER returns score in [-1, 1], handles empty strings |
| 3 | `test_ohlcv_aggregation` | Unit | test_ohlcv_aggregation.py | 10 raw trades → correct OHLCV candle (open=first, close=last, etc.) |
| 4 | `test_anomaly_detection` | Unit | test_anomaly_detection.py | Volume > 3σ correctly flagged, normal volume not flagged |
| 5 | `test_schema_validation` | Unit | test_schema_validation.py | Parquet schema rejects wrong types, accepts valid data |
| 6 | `test_price_positive` | dbt | assert_price_positive.sql | All prices in fact_market_hourly > 0 |
| 7 | `test_sentiment_range` | dbt | assert_sentiment_range.sql | All sentiment scores between -1 and 1 |
| 8 | `test_no_future_timestamps` | dbt | assert_no_future_timestamps.sql | No record has timestamp > current_timestamp |

---

## Implementation Timeline (4 Weeks)

### Week 1 — Foundation
- [ ] Set up Docker Compose with PostgreSQL, MinIO, Kafka
- [ ] Implement CoinGecko ingestion client + bronze landing
- [ ] Implement NewsAPI + Reddit ingestion + VADER sentiment
- [ ] Write PyArrow schemas + silver layer cleaning scripts
- [ ] Create PostgreSQL schema (tables + indexes)
- [ ] Write first 3 unit tests

### Week 2 — Streaming & Orchestration
- [ ] Implement Binance WebSocket → Kafka producer
- [ ] Implement Kafka consumer → 1-min OHLCV aggregation
- [ ] Implement volume anomaly detector
- [ ] Set up Airflow with DAG 1 (market data) and DAG 2 (sentiment)
- [ ] Add structured logging (structlog) to all components
- [ ] Add retry logic to API ingestion tasks

### Week 3 — Transformations & Serving
- [ ] Initialize dbt project with staging models
- [ ] Build intermediate models (hourly OHLCV, sentiment aggregation)
- [ ] Build mart models (market regime, sentiment correlation)
- [ ] Add dbt tests (3 custom data quality tests)
- [ ] Build Streamlit dashboard (4 pages)
- [ ] Build FastAPI with 3 endpoints

### Week 4 — Monitoring, Polish & Deployment
- [ ] Set up Grafana + Prometheus dashboards
- [ ] Deploy dashboard to public URL (Streamlit Cloud or VPS)
- [ ] Seed 7 days of historical data (backfill script)
- [ ] Write README.md with full documentation
- [ ] Create architecture diagram
- [ ] Record demo video (5 min)
- [ ] Write technical report (≤15 pages PDF)
- [ ] Final testing pass + cleanup

---

## Deployment Strategy

### Local Development
```bash
git clone https://github.com/<user>/cryptopulse.git
cd cryptopulse
cp .env.example .env    # Add API keys
make up                 # docker-compose up -d --build
make seed               # Backfill historical data
# Dashboard: http://localhost:8501
# Airflow:   http://localhost:8080
# API:       http://localhost:8000/docs
# Grafana:   http://localhost:3000
# MinIO:     http://localhost:9001
```

### Production (Public URL)
- **Dashboard**: Deploy Streamlit app to Streamlit Community Cloud (free, public URL, auto-deploys from GitHub)
- **API**: Deploy FastAPI to Railway or Render free tier
- **Infrastructure**: Keep Kafka, PostgreSQL, MinIO on a single €5/month VPS (Hetzner) via Docker Compose
- **Domain**: Use free subdomain from deployment platform

### Keeping It Alive (7+ Days Post-Submission)
- Streamlit Cloud: Always-on, free hosting
- VPS: Prepay 1 month, cron job pings health endpoint every 5 min
- Airflow triggers via cron on VPS (lightweight scheduler mode)
- Total cost: ~€5/month

---

## API Keys Required (Free Tiers)

| Service | Free Tier Limit | Sign Up |
|---|---|---|
| CoinGecko | 30 calls/min, no key needed | https://www.coingecko.com/en/api |
| NewsAPI | 100 requests/day (developer) | https://newsapi.org/register |
| Reddit (PRAW) | 60 requests/min | https://www.reddit.com/prefs/apps |
| Binance WebSocket | Unlimited (public streams) | No key needed |

---

## Key Design Decisions

1. **PostgreSQL over DuckDB for warehouse**: PostgreSQL supports concurrent reads from dashboard + API + dbt simultaneously. DuckDB is single-process. Since the dashboard needs live queries, PostgreSQL wins.

2. **MinIO over local filesystem for lake**: Enforces S3 API discipline, making migration to AWS S3 trivial. Also provides a web UI for browsing raw data.

3. **Kafka KRaft over Kafka+Zookeeper**: KRaft mode removes Zookeeper dependency, reducing Docker services by 1 and simplifying operations.

4. **dbt over pure Python transformations**: SQL-first transformations are readable, testable (built-in test framework), and produce automatic documentation + lineage graphs.

5. **Streamlit over Metabase/Superset**: Faster to build custom real-time visualizations. Python-native means direct access to ML models and custom computations. Free cloud deployment.

6. **VADER over LLM-based sentiment**: Zero API cost, runs locally, deterministic, fast. Good enough for social media text sentiment.

7. **Medallion architecture (Bronze/Silver/Gold)**: Clear data lineage, easy debugging (check raw data in bronze), supports reprocessing from any layer.
