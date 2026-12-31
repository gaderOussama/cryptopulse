# CryptoPulse

Real-time cryptocurrency market intelligence platform. Combines batch and streaming data pipelines with sentiment analysis to deliver market regime classification, anomaly detection, and sentiment-price correlation insights.

## Architecture

```
                         +------------------+
                         |   Data Sources   |
                         +--------+---------+
                                  |
              +-------------------+-------------------+
              |                   |                   |
     +--------v-------+  +-------v--------+  +-------v--------+
     | CoinGecko API  |  | NewsAPI/Reddit |  |  Binance WS    |
     | (Batch, 1h)    |  | (Batch, 6h)    |  | (Streaming)    |
     +--------+-------+  +-------+--------+  +-------+--------+
              |                   |                   |
              |    +--------------+                   |
              |    |                                  |
     +--------v----v-------+                +--------v---------+
     |     Airflow DAGs    |                |  Kafka (KRaft)   |
     | market_data_pipeline|                |  raw.trades      |
     | sentiment_pipeline  |                |  dlq.trades      |
     | dbt_daily_refresh   |                +--------+---------+
     +--------+------------+                         |
              |                             +--------v---------+
     +--------v------------+                | Stream Processor |
     |     MinIO (S3)      |                | OHLCV + Anomaly  |
     | bronze/ silver/ gold|                +--------+---------+
     +---------------------+                         |
              |                                      |
     +--------v-----------+--------+-----------------+
     |              PostgreSQL 16                    |
     |    warehouse schema (analytical tables)       |
     |    airflow schema   (metadata)                |
     +--------+--------------------+-----------------+
              |                    |
     +--------v-------+  +--------v--------+
     |   dbt Models   |  |                 |
     | staging -> int  |  |                 |
     | -> marts        |  |                 |
     +--------+-------+  |                 |
              |           |                 |
     +--------v-------+  +--------v--------+
     |   Streamlit    |  |    FastAPI      |
     |   Dashboard    |  |    REST API     |
     |   :8501        |  |    :8000        |
     +----------------+  +-----------------+

     +-------------------------------------------+
     |            Monitoring                      |
     |  Prometheus :9090  |  Grafana :3000        |
     +-------------------------------------------+
```

## Data Pipeline

| Pipeline    | Source                     | Schedule          | Output                                                               |
| ----------- | -------------------------- | ----------------- | -------------------------------------------------------------------- |
| Market Data | CoinGecko `/coins/markets` | Hourly            | `fact_market_hourly`, `dim_coins`                                    |
| Sentiment   | NewsAPI + Reddit + VADER   | Every 6 hours     | `fact_sentiment`                                                     |
| Streaming   | Binance WebSocket          | Continuous        | `fact_trades_1min`, `fact_volume_anomalies`                          |
| dbt Models  | PostgreSQL                 | Daily (02:00 UTC) | `mart_market_regime`, `mart_sentiment_correlation`, `mart_dashboard` |

## Prerequisites

- **Docker Desktop** with WSL2 backend (Windows) or Docker Engine (Linux/macOS)
- **6 GB+ RAM** allocated to Docker (11 containers, ~2.8 GB minimum)
- **Python 3.11+** (for local development/testing)
- **20 GB free disk** space

### API Keys

| Service           | Required            | How to Get                                         |
| ----------------- | ------------------- | -------------------------------------------------- |
| CoinGecko         | No (free Demo tier) | Optional: sign up at coingecko.com                 |
| NewsAPI           | Yes                 | Register at newsapi.org/register                   |
| Reddit (PRAW)     | Yes                 | Create app at reddit.com/prefs/apps (type: script) |
| Binance WebSocket | No                  | Public, unauthenticated                            |

## Quick Start

```bash
# 1. Clone and configure
git clone <repository-url> && cd cyptor
cp .env.example .env
# Edit .env: set NEWSAPI_KEY, REDDIT_CLIENT_ID, REDDIT_CLIENT_SECRET, etc.

# 2. Generate Airflow Fernet key
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
# Paste the output into AIRFLOW__CORE__FERNET_KEY in .env

# 3. Start all services
make up
# Or: docker compose up -d --build

# 4. Seed historical data (7 days of CoinGecko data)
make seed
```

Wait ~2 minutes for all services to initialize (Kafka and Airflow take the longest).

## Service Endpoints

| Service             | URL                          | Credentials             |
| ------------------- | ---------------------------- | ----------------------- |
| Streamlit Dashboard | http://localhost:8501        | None                    |
| FastAPI (Swagger)   | http://localhost:8000/docs   | None                    |
| FastAPI (ReDoc)     | http://localhost:8000/redoc  | None                    |
| Airflow UI          | http://localhost:8080        | admin / admin           |
| MinIO Console       | http://localhost:9001        | minioadmin / (see .env) |
| Grafana             | http://localhost:3000        | admin / admin           |
| Prometheus          | http://localhost:9090        | None                    |
| Streaming Health    | http://localhost:8001/health | None                    |

## API Endpoints

```
GET /health                         # Service health check
GET /metrics                        # Prometheus metrics

GET /api/v1/prices?coin_id=bitcoin&limit=24
    # Hourly price data from fact_market_hourly

GET /api/v1/prices/live?pair=BTCUSDT&minutes=60
    # 1-minute OHLCV candles from fact_trades_1min

GET /api/v1/sentiment?coin_id=bitcoin&days=7
    # Sentiment time series from fact_sentiment

GET /api/v1/sentiment/correlations
    # Sentiment-price correlation leaderboard

GET /api/v1/alerts?pair=BTCUSDT&limit=20
    # Volume anomaly alerts from fact_volume_anomalies
```

## Dashboard Pages

1. **Live Market** - Real-time candlestick charts (10s refresh), volume anomaly markers, price tickers
2. **Sentiment** - Sentiment heatmap, sentiment-price correlation leaderboard, overlay charts
3. **Historical** - Multi-coin normalized comparison, market regime timeline, data quality metrics
4. **Pipeline Health** - Embedded Grafana dashboard with trades/sec, windows/min, API status

## Project Structure

```
cyptor/
+-- airflow/
|   +-- dags/                    # Airflow DAG definitions
|   |   +-- market_data_pipeline.py   # Hourly CoinGecko ingestion
|   |   +-- sentiment_pipeline.py     # 6-hourly news + Reddit + VADER
|   |   +-- dbt_daily_refresh.py      # Daily dbt run
|   +-- plugins/                 # Airflow plugins
+-- api/
|   +-- main.py                  # FastAPI entry point
|   +-- schemas.py               # Pydantic response models
|   +-- routers/                 # Route handlers (prices, sentiment, alerts)
+-- dashboard/
|   +-- app.py                   # Streamlit entry point
|   +-- pages/                   # Multi-page dashboard (4 pages)
|   +-- components/              # Charts, metrics, data loaders
+-- dbt_cryptopulse/
|   +-- models/
|   |   +-- staging/             # Views: stg_market_data, stg_trades, stg_sentiment
|   |   +-- intermediate/       # Incremental: int_hourly_ohlcv, int_sentiment_agg
|   |   +-- marts/              # Tables: mart_market_regime, mart_sentiment_correlation, mart_dashboard
|   +-- tests/                   # Custom dbt tests
|   +-- seeds/                   # coin_metadata.csv
+-- ingestion/
|   +-- coingecko.py             # Async CoinGecko client
|   +-- newsapi.py               # Async NewsAPI client
|   +-- reddit.py                # PRAW Reddit client
|   +-- sentiment.py             # VADER scorer + crypto lexicon
|   +-- utils.py                 # Rate limiter, retry, logging
+-- monitoring/
|   +-- grafana/provisioning/    # Datasources, dashboards
|   +-- prometheus/              # Scrape configuration
+-- scripts/
|   +-- init_postgres_schema.py  # Create schemas + tables
|   +-- init_minio_buckets.py    # Create bronze/silver/gold buckets
|   +-- seed_historical_data.py  # 7-day CoinGecko backfill
|   +-- run_streaming.sh         # Streaming supervisor script
+-- storage/
|   +-- schemas.py               # PyArrow schema contracts
|   +-- postgres_client.py       # SQLAlchemy 2.0 models + pool
|   +-- minio_client.py          # MinIO upload/download helpers
+-- streaming/
|   +-- binance_producer.py      # WebSocket -> Kafka producer
|   +-- stream_processor.py      # Kafka -> OHLCV -> PostgreSQL
|   +-- anomaly_detector.py      # 3-sigma volume spike detection
+-- tests/                       # pytest test suite
+-- docker-compose.yml           # Full stack (11+ services)
+-- Dockerfile.airflow
+-- Dockerfile.streaming
+-- Dockerfile.dashboard
+-- Makefile
+-- requirements.txt
+-- .env.example
```

## Database Schema

### `warehouse` Schema

| Table                        | Description                                                |
| ---------------------------- | ---------------------------------------------------------- |
| `dim_coins`                  | Coin metadata (id, symbol, name, rank)                     |
| `fact_market_hourly`         | Hourly price snapshots from CoinGecko                      |
| `fact_trades_1min`           | 1-minute OHLCV candles from Binance                        |
| `fact_sentiment`             | 6-hourly sentiment aggregates                              |
| `fact_volume_anomalies`      | Volume spike alerts (3-sigma)                              |
| `mart_market_regime`         | Market regime classification (Bull/Bear/Sideways/Volatile) |
| `mart_sentiment_correlation` | 7-day sentiment-price Pearson correlation                  |
| `mart_dashboard`             | Pre-computed dashboard snapshot                            |

## dbt

```bash
# Run dbt models
cd dbt_cryptopulse
dbt run

# Run dbt tests
dbt test

# Full refresh (usually via Airflow DAG)
dbt run --full-refresh

# Seed reference data
dbt seed
```

## Testing

```bash
# Run all tests
make test

# Run with coverage
make test-cov

# Run dbt tests
make test-dbt

# Run a specific test file
python -m pytest tests/test_ohlcv_aggregation.py -v
```

## Make Commands

```
make up            # Start all services
make down          # Stop all services
make down-v        # Stop and delete all data volumes
make restart       # Restart everything
make logs          # Follow all logs
make logs-streaming# Follow streaming logs
make logs-airflow  # Follow Airflow scheduler logs
make init          # Initialize PostgreSQL + MinIO
make seed          # Backfill 7 days of market data
make test          # Run Python unit tests
make test-cov      # Run tests with coverage
make test-dbt      # Run dbt tests
make lint          # Basic syntax checks
make clean         # Remove __pycache__
make status        # Docker Compose service status
make health        # Health check all services
```

## Resource Requirements

| Container         | Memory Limit | Notes                                |
| ----------------- | ------------ | ------------------------------------ |
| PostgreSQL        | 512 MB       | Shared: Airflow metadata + warehouse |
| Kafka (KRaft)     | 512 MB       | Heap: 256 MB (`KAFKA_HEAP_OPTS`)     |
| Airflow Webserver | 512 MB       | 1 Gunicorn worker                    |
| Airflow Scheduler | 384 MB       | LocalExecutor                        |
| MinIO             | 256 MB       |                                      |
| Streaming         | 256 MB       | Producer + Processor                 |
| Dashboard         | 256 MB       | Streamlit                            |
| API               | 128 MB       | FastAPI/Uvicorn                      |
| Prometheus        | 128 MB       | 7-day retention                      |
| Grafana           | 128 MB       |                                      |
| **Total**         | **~3 GB**    |                                      |

## Troubleshooting

### Kafka fails to start

Kafka KRaft needs ~30 seconds to initialize. Check logs:

```bash
docker compose logs kafka
```

If OOM-killed, ensure Docker has at least 6 GB RAM allocated.

### Airflow DB migration errors

If `airflow-init` fails, the PostgreSQL `airflow` schema may not exist:

```bash
docker compose exec postgres psql -U cryptopulse -c "CREATE SCHEMA IF NOT EXISTS airflow;"
docker compose restart airflow-init
```

### Rate limit errors (CoinGecko 429)

The pipeline uses `/coins/markets` (1 call per run for all coins). If you still hit 429, add a CoinGecko Demo API key to `.env`:

```
COINGECKO_API_KEY=CG-xxxxxxxxxxxxxxxxxxxx
```

### Streaming service unhealthy

Check if Kafka is reachable:

```bash
docker compose exec streaming python -c "from confluent_kafka import Producer; p = Producer({'bootstrap.servers':'kafka:9092'}); print('OK')"
```

### MinIO connection refused

MinIO needs a few seconds after Docker reports healthy. The `init-minio` container includes a retry loop.

### Dashboard shows no data

1. Verify Airflow DAGs are unpaused: http://localhost:8080
2. Trigger the market_data_pipeline DAG manually
3. Or run `make seed` for historical backfill
