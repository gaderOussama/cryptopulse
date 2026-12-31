# CryptoPulse — Complete Development Guide (A to Z)

> **A YouTube-tutorial-style walkthrough** of every concept, every file, every decision.
> Written for someone who has **zero trading knowledge** and wants to understand both the **business logic** and the **engineering** behind this platform.

---

## Table of Contents

1. [What Is This Project? (The Big Picture)](#1-what-is-this-project-the-big-picture)
2. [Crypto & Trading Concepts You Need to Know](#2-crypto--trading-concepts-you-need-to-know)
3. [Architecture Overview — How Everything Connects](#3-architecture-overview--how-everything-connects)
4. [Technology Stack — Why Each Tool Was Chosen](#4-technology-stack--why-each-tool-was-chosen)
5. [Phase 1 — Infrastructure Setup (Docker & Databases)](#5-phase-1--infrastructure-setup-docker--databases)
6. [Phase 2 — Data Ingestion (Getting the Data)](#6-phase-2--data-ingestion-getting-the-data)
7. [Phase 3 — Data Lake (MinIO & Medallion Architecture)](#7-phase-3--data-lake-minio--medallion-architecture)
8. [Phase 4 — Streaming Pipeline (Real-Time Trades)](#8-phase-4--streaming-pipeline-real-time-trades)
9. [Phase 5 — Orchestration (Airflow DAGs)](#9-phase-5--orchestration-airflow-dags)
10. [Phase 6 — Transformations (dbt Models)](#10-phase-6--transformations-dbt-models)
11. [Phase 7 — Serving Layer (API & Dashboard)](#11-phase-7--serving-layer-api--dashboard)
12. [Phase 8 — Monitoring (Grafana & Prometheus)](#12-phase-8--monitoring-grafana--prometheus)
13. [Phase 9 — Testing & Data Quality](#13-phase-9--testing--data-quality)
14. [Phase 10 — Deployment & Going Live](#14-phase-10--deployment--going-live)
15. [File-by-File Code Walkthrough](#15-file-by-file-code-walkthrough)
16. [Data Flow — End-to-End Journey of a Data Point](#16-data-flow--end-to-end-journey-of-a-data-point)
17. [Key Design Decisions & Trade-offs](#17-key-design-decisions--trade-offs)
18. [Glossary](#18-glossary)

---

## 1. What Is This Project? (The Big Picture)

### 1.1 The One-Sentence Summary

CryptoPulse is an **end-to-end data engineering platform** that answers one question:

> **"What is the crypto market doing right now, why is it moving, and what patterns emerge over time?"**

### 1.2 What Does It Actually Do?

Imagine you're watching 10 cryptocurrencies (Bitcoin, Ethereum, Solana, etc.) and you want to:

1. **See their prices in real-time** (updating every second)
2. **Know what the news is saying** about them (positive? negative?)
3. **Detect unusual activity** (sudden volume spikes that might signal a big move)
4. **Classify the market mood** (are we in a bull run? a crash? sideways?)
5. **Discover if news predicts price** (does positive news = price increase?)

CryptoPulse does ALL of this automatically, 24/7, and displays it in a live dashboard.

### 1.3 Who Is This For?

This is a **data engineering portfolio project**. It's not a trading bot — it doesn't buy or sell anything. It demonstrates mastery of:

- Real-time streaming data
- Batch data pipelines
- Data lake architecture
- SQL transformations
- API development
- Dashboard visualization
- Containerized deployment
- Monitoring and observability

### 1.4 The Three Data Paths

```
PATH 1 — BATCH (Hourly)          PATH 2 — BATCH (Every 6h)        PATH 3 — STREAMING (Continuous)
CoinGecko API                     NewsAPI + Google News RSS         Binance WebSocket
   ↓                                 ↓                                 ↓
Prices, Market Cap, Volume        News Articles                     Individual Trades
   ↓                                 ↓                                 ↓
Airflow DAG                       Airflow DAG                       Kafka Producer
   ↓                                 ↓                                 ↓
MinIO (bronze → silver)           VADER Sentiment Scoring           Kafka Topic (raw.trades)
   ↓                                 ↓                                 ↓
PostgreSQL                        MinIO → PostgreSQL                Stream Processor
   ↓                                 ↓                                 ↓
dbt Transformations               dbt Transformations               1-Min Candles → PostgreSQL
   ↓                                 ↓                                 ↓
Dashboard + API                   Dashboard + API                   Anomaly Detection → Alerts
```

---

## 2. Crypto & Trading Concepts You Need to Know

> This section explains every trading term used in the project. You don't need to be a trader — you just need to understand the vocabulary.

### 2.1 What Is a Cryptocurrency?

A cryptocurrency is **digital money** that works without a bank. Bitcoin was the first (created in 2009). Ethereum was the second major one. There are now thousands of them.

Each cryptocurrency has:

- A **price** (how much 1 unit costs in dollars)
- A **market cap** (total value = price × total coins in circulation)
- A **trading volume** (how much of it was bought/sold in the last 24 hours)
- A **symbol** (BTC = Bitcoin, ETH = Ethereum, SOL = Solana, etc.)

### 2.2 Trading Pairs

When you trade crypto, you always trade one thing **for** another. The most common base currency is **USDT** (Tether, a digital dollar).

- `BTCUSDT` = you're trading Bitcoin for USDT (dollars)
- `ETHUSDT` = you're trading Ethereum for USDT

When we say "the BTCUSDT price is 45,000", it means 1 Bitcoin = 45,000 USDT (≈ $45,000).

### 2.3 What Is a "Trade"?

A trade is a single transaction: someone bought and someone sold. Each trade has:

- **Price**: at what price the trade happened
- **Quantity**: how much was traded (e.g., 0.5 BTC)
- **Timestamp**: when it happened (down to the millisecond)
- **Buyer/Seller Maker**: who placed the order first (the "maker") vs who filled it (the "taker")

On Binance (the world's largest crypto exchange), Bitcoin alone has **hundreds of trades per second**.

### 2.4 OHLCV Candles — The Language of Price Charts

Instead of looking at individual trades (too noisy), traders group them into **candles** (also called **bars**). A candle summarizes all trades within a time window:

| Term           | Meaning                                | Example |
| -------------- | -------------------------------------- | ------- |
| **O** (Open)   | Price of the FIRST trade in the window | $45,000 |
| **H** (High)   | HIGHEST price during the window        | $45,500 |
| **L** (Low)    | LOWEST price during the window         | $44,800 |
| **C** (Close)  | Price of the LAST trade in the window  | $45,200 |
| **V** (Volume) | Total amount traded during the window  | 150 BTC |

A **1-minute candle** = all trades in one minute summarized as O, H, L, C, V.
A **1-hour candle** = all trades in one hour.

```
    ┌───┐ ← High ($45,500)       This is a "green" candle
    │   │                        (price went UP: Close > Open)
    │   │
────┤   ├──── ← Close ($45,200)
    │   │
────┤   ├──── ← Open ($45,000)
    │   │
    └───┘ ← Low ($44,800)
```

In this project, we create **1-minute candles** from raw Binance trades in the streaming pipeline.

### 2.5 VWAP (Volume-Weighted Average Price)

VWAP is the "true average price" of a candle, weighted by how much volume traded at each price:

$$VWAP = \frac{\sum (Price_i \times Quantity_i)}{\sum Quantity_i}$$

If most trades happened at $45,000 (high volume) and only a few at $45,500 (low volume), the VWAP would be close to $45,000 — even though the simple average of the two prices would be $45,250.

**Why it matters**: VWAP tells you where "the real action" was. A price far from VWAP might reverse back to it.

### 2.6 Market Cap & Ranking

- **Market Cap** = Price × Circulating Supply
  - Bitcoin: $45,000 × 19.6M coins ≈ $882 billion
  - This is how coins are ranked (#1, #2, etc.)
- **ATH** (All-Time High) = The highest price ever reached
- **Circulating Supply** = How many coins exist and are tradeable

### 2.7 Volume Anomalies

**Volume** = how much of a coin was traded in a time window.

A **volume anomaly** is when the trading volume in a 1-minute window is **dramatically higher** than normal. We detect this using the **3-sigma rule**:

$$\text{Anomaly if: } Volume > \mu + 3\sigma$$

Where $\mu$ is the mean (average) volume and $\sigma$ is the standard deviation over the past 60 minutes.

**Why it matters**: Sudden volume spikes often precede or accompany big price moves. They can signal:

- A whale (large holder) buying or selling
- Breaking news causing panic or euphoria
- Manipulation (pump-and-dump schemes)

### 2.8 Market Regimes

A "regime" is the overall mood/state of the market for a specific coin. We classify 5 regimes:

| Regime            | Condition                         | What It Means                       |
| ----------------- | --------------------------------- | ----------------------------------- |
| **Bull**          | 24h return > 2%, volatility < 5%  | Price going up steadily             |
| **Bear**          | 24h return < -2%, volatility < 5% | Price going down steadily           |
| **Volatile Bull** | Return > 0%, volatility ≥ 5%      | Price going up wildly/chaotically   |
| **Volatile Bear** | Return ≤ 0%, volatility ≥ 5%      | Price going down wildly/chaotically |
| **Sideways**      | \|return\| ≤ 2%, volatility < 3%  | Not much movement at all            |

- **Return** = how much the price changed (in %) over 24 hours
- **Volatility** = standard deviation of hourly returns over 24 hours (how "jumpy" the price is)

### 2.9 Sentiment Analysis

**Sentiment** = is the news/social media positive or negative about a coin?

We use **VADER (Valence Aware Dictionary and sEntiment Reasoner)** — a rule-based model that reads text and outputs a score:

| Score | Meaning                                               |
| ----- | ----------------------------------------------------- |
| +1.0  | Extremely positive ("Bitcoin soaring to new ATH!")    |
| +0.5  | Moderately positive ("Crypto adoption increasing")    |
| 0.0   | Neutral ("Bitcoin traded at $45,000 today")           |
| -0.5  | Moderately negative ("Crypto regulation fears grow")  |
| -1.0  | Extremely negative ("Bitcoin crashes, billions lost") |

We also added **crypto-specific words** to VADER because it was designed for general text:

- "mooning" → +3.0 (very positive in crypto)
- "rug pull" → -3.5 (very negative, it means a scam)
- "hodl" → +1.5 (crypto slang for "hold", showing commitment)
- "rekt" → -3.0 (slang for "wrecked", meaning lost money)

### 2.10 Sentiment-Price Correlation

The big question: **Does news sentiment predict price movement?**

We compute the **Pearson correlation** between sentiment scores and price changes over rolling 7-day windows:

| Correlation  | Meaning                                                    |
| ------------ | ---------------------------------------------------------- |
| +0.8 to +1.0 | Strong positive: when sentiment is positive, price goes up |
| +0.3 to +0.7 | Moderate positive relationship                             |
| -0.3 to +0.3 | No clear relationship                                      |
| -0.7 to -0.3 | Moderate negative (counter-intuitive)                      |
| -1.0 to -0.8 | Strong negative: good news = price drop?!                  |

If $|correlation| > 0.6$, we flag that coin as **"sentiment-driven"** — meaning news has a measurable impact on its price.

We also check **lead/lag**: does sentiment from 6 hours ago predict the price change now? This is called **sentiment lead analysis**.

---

## 3. Architecture Overview — How Everything Connects

### 3.1 The 5 Layers

The project follows a **layered architecture** — each layer has a clear responsibility:

```
┌──────────────────────────────────────────────────────────────┐
│  LAYER 1: DATA SOURCES                                       │
│  CoinGecko (batch) | NewsAPI/Google News (batch) | Binance (stream) │
└──────────────────────┬───────────────────────────────────────┘
                       ↓
┌──────────────────────────────────────────────────────────────┐
│  LAYER 2: INGESTION                                          │
│  Airflow DAGs (batch) | Kafka Producer (streaming)           │
└──────────────────────┬───────────────────────────────────────┘
                       ↓
┌──────────────────────────────────────────────────────────────┐
│  LAYER 3: STORAGE (Lakehouse)                                │
│  MinIO Data Lake (bronze/silver/gold) | PostgreSQL Warehouse │
└──────────────────────┬───────────────────────────────────────┘
                       ↓
┌──────────────────────────────────────────────────────────────┐
│  LAYER 4: TRANSFORMATION                                     │
│  dbt (SQL models) | Stream Processor (OHLCV + anomalies)     │
└──────────────────────┬───────────────────────────────────────┘
                       ↓
┌──────────────────────────────────────────────────────────────┐
│  LAYER 5: SERVING & MONITORING                               │
│  Streamlit Dashboard | FastAPI REST API | Grafana + Prometheus│
└──────────────────────────────────────────────────────────────┘
```

### 3.2 Batch vs. Streaming

| Aspect       | Batch Pipeline                     | Streaming Pipeline             |
| ------------ | ---------------------------------- | ------------------------------ |
| **When**     | On a schedule (hourly, every 6h)   | Continuously, 24/7             |
| **What**     | Market snapshots, news articles    | Individual trades              |
| **How**      | Airflow triggers Python tasks      | Kafka + consumer process       |
| **Latency**  | Minutes to hours                   | Seconds                        |
| **Volume**   | ~100 records per run               | ~100–500 messages/second       |
| **Use case** | Historical analysis, daily reports | Live dashboard, anomaly alerts |

### 3.3 The 11 Docker Containers

Everything runs inside Docker containers. One `docker compose up` starts the entire stack:

| #   | Container             | Role                                           | Port      |
| --- | --------------------- | ---------------------------------------------- | --------- |
| 1   | **PostgreSQL**        | Data warehouse (stores all processed data)     | 5433      |
| 2   | **MinIO**             | Data lake (S3-compatible object storage)       | 9000/9001 |
| 3   | **Kafka**             | Message broker (connects producer → consumer)  | 9092      |
| 4   | **Airflow Webserver** | Orchestration UI                               | 8080      |
| 5   | **Airflow Scheduler** | Triggers DAGs on schedule                      | —         |
| 6   | **Airflow Init**      | Runs once: creates DB tables and admin user    | —         |
| 7   | **Streaming**         | Binance WebSocket → Kafka → OHLCV → PostgreSQL | 8001      |
| 8   | **Dashboard**         | Streamlit web app                              | 8501      |
| 9   | **API**               | FastAPI REST endpoints                         | 8000      |
| 10  | **Prometheus**        | Metrics collection                             | 9090      |
| 11  | **Grafana**           | Monitoring dashboards                          | 3001      |

Plus 2 **init containers** (run once and exit): `init-minio` and `init-postgres`.

---

## 4. Technology Stack — Why Each Tool Was Chosen

### 4.1 Python (Core Language)

The entire project is written in Python 3.11+. Why?

- **Data ecosystem**: pandas, PyArrow, SQLAlchemy, VADER — all Python libraries
- **Airflow**: written in Python, DAGs are Python files
- **Streamlit**: Python-native dashboard framework
- **FastAPI**: Python async web framework
- **Kafka clients**: confluent-kafka has excellent Python bindings

### 4.2 PostgreSQL 16 (Data Warehouse)

PostgreSQL is the **analytical database** — the single source of truth for the dashboard and API.

**Why PostgreSQL and not DuckDB?**

- PostgreSQL supports **concurrent reads** from dashboard + API + dbt simultaneously
- DuckDB is single-process (only one thing can read at a time)
- PostgreSQL has excellent dbt support
- Since the dashboard needs **live queries**, PostgreSQL wins

**Schema**: All analytical tables live in the `warehouse` schema:

- `dim_coins` — coin metadata (a "dimension" table)
- `fact_market_hourly` — hourly price snapshots (a "fact" table)
- `fact_trades_1min` — 1-minute trade candles
- `fact_sentiment` — aggregated sentiment scores
- `fact_volume_anomalies` — detected anomalies

### 4.3 MinIO (Data Lake)

MinIO is **S3-compatible object storage** — it works exactly like Amazon S3, but runs locally in Docker for free.

**Why MinIO and not just the local filesystem?**

- Enforces S3 API discipline (same API as AWS S3)
- Provides a **web UI** for browsing raw data
- Migrating to real AWS S3 later would be trivial (just change the endpoint URL)
- Supports the **medallion architecture** (bronze/silver/gold buckets)

### 4.4 Apache Kafka (Message Broker)

Kafka is the **message highway** between the Binance producer and the stream processor.

```
Binance WebSocket  →  Kafka (raw.trades topic)  →  Stream Processor
```

**Why Kafka and not just write trades directly to PostgreSQL?**

- **Decoupling**: the producer and consumer run independently
- **Buffering**: if the consumer is slow, Kafka holds the messages
- **Replay**: if something goes wrong, we can replay messages
- **Throughput**: Kafka handles 100–500 msg/sec easily
- **Dead Letter Queue**: bad messages go to `dlq.trades` instead of crashing

**KRaft mode**: Kafka traditionally needed a separate service called Zookeeper. Since Kafka 3.x, KRaft mode removes that dependency. One less container!

### 4.5 Apache Airflow (Orchestration)

Airflow is the **scheduler** — it runs tasks at the right time, in the right order, with retries.

Think of it as a smart cron job with a web UI:

- "Every hour, fetch CoinGecko data, then upload to MinIO, then load to PostgreSQL, then run dbt"
- If step 2 fails → retry 3 times → if still fails → send alert

### 4.6 dbt (Data Transformation)

dbt (data build tool) transforms data **inside** PostgreSQL using SQL:

```
Raw tables  →  Staging views  →  Intermediate tables  →  Mart tables
```

**Why dbt and not Python scripts for transformations?**

- SQL is more readable for data transformations
- dbt has **built-in testing** (check for nulls, valid ranges, etc.)
- dbt generates **automatic documentation** and **lineage graphs**
- dbt models are **version-controlled** (just SQL files in Git)

### 4.7 Streamlit (Dashboard)

Streamlit is a Python library that turns Python scripts into web apps. No JavaScript needed.

**Why Streamlit and not Metabase/Superset?**

- Faster to build custom real-time visualizations
- Python-native = direct access to data processing libraries
- Free cloud deployment (Streamlit Community Cloud)
- More flexible than drag-and-drop tools

### 4.8 FastAPI (REST API)

FastAPI provides REST endpoints for programmatic access to the data:

- `GET /api/v1/prices?coin_id=bitcoin&limit=24`
- `GET /api/v1/sentiment?coin_id=ethereum&days=7`
- Auto-generates Swagger documentation at `/docs`

### 4.9 VADER (Sentiment Analysis)

VADER is a **rule-based** sentiment analysis tool (not AI/ML):

- Zero API cost (runs locally)
- Fast (thousands of texts per second)
- Deterministic (same text always gives same score)
- Good enough for social media text

**Why not ChatGPT/LLM for sentiment?**

- Would require API calls (slow, costs money)
- Non-deterministic (different answers each time)
- VADER is perfectly adequate for this use case

---

## 5. Phase 1 — Infrastructure Setup (Docker & Databases)

> "Before we can process any data, we need somewhere to put it."

### 5.1 Docker Compose — The Full Stack in One Command

The file `docker-compose.yml` defines ALL 11+ services. Key points:

**Infrastructure services start first:**

```yaml
postgres: # Starts first (no dependencies)
minio: # Starts first (no dependencies)
kafka: # Starts first (no dependencies)
```

**Init containers run once and exit:**

```yaml
init-postgres: # Creates schemas and tables, then exits
  depends_on:
    postgres: { condition: service_healthy }

init-minio: # Creates bronze/silver/gold buckets, then exits
  depends_on:
    minio: { condition: service_healthy }
```

**Application services wait for infrastructure:**

```yaml
airflow-init: # Runs DB migration + creates admin user, then exits
  depends_on:
    postgres: { condition: service_healthy }

airflow-webserver: # Starts AFTER airflow-init completes
  depends_on:
    airflow-init: { condition: service_completed_successfully }

streaming: # Starts AFTER Kafka and init-postgres complete
  depends_on:
    kafka: { condition: service_healthy }
    init-postgres: { condition: service_completed_successfully }
```

Every service has **health checks** — Docker polls them to know when a service is ready:

```yaml
postgres:
  healthcheck:
    test: ["CMD-SHELL", "pg_isready -U cryptopulse"]
    interval: 5s
    retries: 5
```

### 5.2 PostgreSQL Schema Initialization

**File**: `scripts/init_postgres_schema.py`

This script runs once (via the `init-postgres` container) and creates:

1. **`warehouse` schema** — separates our analytical tables from Airflow's metadata
2. **Dimension table**: `dim_coins` (coin metadata)
3. **Fact tables**:
   - `fact_market_hourly` — hourly price snapshots
   - `fact_trades_1min` — 1-minute trade candles
   - `fact_sentiment` — aggregated sentiment scores
   - `fact_volume_anomalies` — detected anomalies
4. **Indexes** for fast queries (composite indexes on `(coin_id, timestamp)`)

**Why "dimension" and "fact"?** This is **dimensional modeling** (star schema):

- **Dimension tables** = "who/what" (descriptive attributes — coin name, symbol, rank)
- **Fact tables** = "what happened" (measurable events — prices, trades, sentiment scores)

### 5.3 MinIO Bucket Initialization

**File**: `scripts/init_minio_buckets.py`

Creates three buckets:

- `bronze` — raw JSON dumps (immutable, never modified)
- `silver` — cleaned Parquet files (validated, typed, deduplicated)
- `gold` — aggregated Parquet (business-ready summaries)

### 5.4 Dockerfiles

**There are 3 Dockerfiles** (not one), each for a different purpose:

| Dockerfile             | Used By                            | Key Installs                                         |
| ---------------------- | ---------------------------------- | ---------------------------------------------------- |
| `Dockerfile.airflow`   | Airflow webserver, scheduler, init | Apache Airflow, dbt-core, dbt-postgres, project code |
| `Dockerfile.streaming` | Streaming service, init containers | confluent-kafka, websockets, project code            |
| `Dockerfile.dashboard` | Dashboard, API                     | Streamlit, Plotly, FastAPI, project code             |

---

## 6. Phase 2 — Data Ingestion (Getting the Data)

> "The ingestion layer is the front door — it reaches out to external APIs, grabs data, and brings it into our system."

### 6.1 CoinGecko Client — Batch Market Data

**File**: `ingestion/coingecko.py`

**What it does**: Calls the CoinGecko API every hour to get current prices, market caps, and volumes for 10 cryptocurrencies.

**API endpoint**: `GET /api/v3/coins/markets?vs_currency=usd&ids=bitcoin,ethereum,...`

**Key design patterns**:

1. **Async Context Manager** — the client opens/closes HTTP connections properly:

```python
async with CoinGeckoClient() as client:
    data = await client.fetch_markets(coin_ids)
```

2. **Rate Limiting** — CoinGecko allows 30 calls/min. We limit to 25 (leaving headroom):

```python
_rate_limiter = RateLimiter(max_calls=25, period=60.0)

async with _rate_limiter:
    response = await self._client.get("/coins/markets", params=params)
```

3. **Retry with Exponential Backoff** — if the API fails, we wait 30s, then 60s, then 120s:

```python
@retry_async(max_retries=3, base_delay=30.0, max_delay=120.0)
async def fetch_markets(self, ...):
```

4. **Parsing** — `parse_market_data()` converts raw JSON into structured dicts with type safety:

```python
record = {
    "coin_id": coin.get("id", ""),
    "price_usd": _safe_float(coin.get("current_price")),
    # ... _safe_float() returns None instead of crashing on bad data
}
```

### 6.2 NewsAPI Client — Batch News

**File**: `ingestion/newsapi.py`

**What it does**: Fetches crypto-related news articles every 6 hours.

**API endpoint**: `GET /v2/everything?q=bitcoin OR ethereum OR crypto`

**Key feature — Coin Mention Detection**:

```python
COIN_KEYWORDS = {
    "bitcoin": "bitcoin",
    "btc": "bitcoin",
    "ethereum": "ethereum",
    # ... maps keywords to CoinGecko IDs
}
```

When an article title mentions "BTC" or "Bitcoin", we tag it as mentioning the coin "bitcoin". This lets us aggregate sentiment **per coin**.

### 6.3 Google News Client — Free News Source

**File**: `ingestion/google_news.py`

**What it does**: Fetches crypto news from Google News **RSS feeds** (no API key needed!).

**Why two news sources?** NewsAPI has a limit of 100 requests/day on the free tier. Google News RSS is unlimited and provides broader coverage. Combining both gives more data points for sentiment analysis.

**Key difference from NewsAPI**:

- Uses XML/RSS parsing instead of JSON
- Runs 8 different search queries ("bitcoin cryptocurrency", "ethereum crypto", "solana blockchain", etc.)
- Deduplicates articles by URL across queries

### 6.4 Reddit Client — Social Media Sentiment

**File**: `ingestion/reddit.py`

**What it does**: Fetches hot and new posts from r/cryptocurrency, r/bitcoin, r/ethereum using the PRAW (Python Reddit API Wrapper) library.

**Why Reddit?** Reddit is one of the most influential platforms for crypto sentiment. Posts like "HODL!! 🚀🌕" or "This is a scam, get out now" directly reflect community sentiment.

**Key feature — Deduplication**: Posts can appear in both "hot" and "new" feeds, so we track `seen_ids` to avoid counting them twice.

### 6.5 Sentiment Scoring — VADER with Crypto Lexicon

**File**: `ingestion/sentiment.py`

**What it does**: Takes text (article titles, Reddit posts) and outputs a sentiment score between -1 and +1.

**The Crypto Lexicon Enhancement**:

VADER was designed for general social media text. Crypto has its own slang. We added 50+ custom words:

```python
CRYPTO_LEXICON = {
    "moon": 2.0,        # "going to the moon" = very bullish
    "mooning": 3.0,
    "hodl": 1.5,        # "hold on for dear life" = positive commitment
    "rug pull": -3.5,   # scam where devs steal all money
    "rekt": -3.0,       # "wrecked" = lost everything
    "diamond hands": 2.0,  # holding despite crash = brave/positive
    "paper hands": -1.5,   # selling in panic = negative
    "fud": -1.5,        # "fear, uncertainty, doubt"
    "bullish": 2.5,     # expecting price increase
    "bearish": -2.5,    # expecting price decrease
}
```

**Title Weighting**: Article titles are weighted more heavily than content (they carry the primary sentiment signal):

```python
combined_text = f"{title}. {title}. {content}"  # Title appears twice
```

### 6.6 Utility Functions — Rate Limiter, Retry, Logging

**File**: `ingestion/utils.py`

This file contains 3 reusable components used across ALL ingestion clients:

**1. Rate Limiter (Token Bucket Algorithm)**:

```
Imagine a bucket that holds 25 tokens and refills 25 tokens every 60 seconds.
Each API call takes 1 token. If the bucket is empty → wait until tokens refill.
```

**2. Retry Decorator (Exponential Backoff with Jitter)**:

```
Attempt 1: call API → fails
Wait 30s + random jitter (0-3s)
Attempt 2: call API → fails
Wait 60s + random jitter (0-6s)
Attempt 3: call API → fails
Wait 120s + random jitter (0-12s)
Attempt 4: call API → fails → raise error
```

The "jitter" (random extra wait) prevents the **thundering herd problem** — if 10 processes all retry at exactly the same time, they'd overwhelm the API again.

**3. Structured Logging (structlog)**:
Instead of `print("fetched 50 coins")`, we log structured JSON:

```json
{
  "timestamp": "2026-02-09T14:23:01Z",
  "level": "info",
  "event": "coingecko_fetch_complete",
  "component": "coingecko",
  "coins_returned": 50,
  "duration_ms": 1234
}
```

This makes logs **searchable and parseable** by monitoring tools.

---

## 7. Phase 3 — Data Lake (MinIO & Medallion Architecture)

> "The data lake is our 'filing cabinet' — it stores every piece of raw data we ever received, organized and progressively refined."

### 7.1 The Medallion Architecture

```
   BRONZE                    SILVER                    GOLD
   (Raw JSON)                (Cleaned Parquet)         (Business-Ready)
   ┌──────────┐              ┌──────────┐              ┌──────────┐
   │ Raw API  │   clean →    │ Validated│    agg →     │ Aggregated│
   │ response │   dedupe →   │ Typed    │    join →    │ Enriched │
   │ as-is    │   cast →     │ Schema-  │    compute → │ Dashboard │
   │          │              │ enforced │              │ Ready    │
   └──────────┘              └──────────┘              └──────────┘
   Immutable                 Parquet format            Loaded into
   Never modified            PyArrow schemas           PostgreSQL
```

### 7.2 Bronze Layer — Raw Data Preservation

**What**: The exact JSON response from each API, stored as-is.

**Why keep raw data?**

- If our parsing logic has a bug, we can fix it and reprocess from bronze
- Auditing: we can verify exactly what the API returned
- Schema evolution: if we need new fields later, they're already in the raw data

**Partitioning** (Hive-style):

```
bronze/
  coingecko/
    year=2026/
      month=02/
        day=09/
          hour=14/
            coingecko_1707500000.json    ← one file per API call
```

### 7.3 Silver Layer — Cleaned Data

**What**: Validated, typed, deduplicated data in Parquet format.

**Cleaning steps**:

1. **Type casting**: strings → floats, ISO strings → datetime
2. **Schema enforcement**: PyArrow validates every column type
3. **Deduplication**: composite key (coin_id + timestamp) ensures no duplicates
4. **Null handling**: missing prices → skip record; missing market cap → keep as null

**File**: `storage/schemas.py` — defines the exact schema for each data type:

```python
MARKET_DATA_SCHEMA = pa.schema([
    pa.field("coin_id", pa.string(), nullable=False),
    pa.field("price_usd", pa.float64(), nullable=False),
    pa.field("market_cap", pa.float64(), nullable=True),  # Optional
    # ... every field explicitly typed
])
```

**Why Parquet?**

- **Columnar** format (fast for analytical queries: "give me all prices")
- **Compressed** (Snappy compression, ~70% smaller than JSON)
- **Self-describing** (the schema is embedded in the file)

### 7.4 Gold Layer — Business-Ready

**What**: Pre-aggregated data ready for dashboards and reports.

In this project, the gold layer data is primarily served from PostgreSQL (loaded by Airflow and dbt), so the MinIO gold bucket is used for archival/backup of computed aggregations.

### 7.5 MinIO Client — Upload/Download Helpers

**File**: `storage/minio_client.py`

This file provides clean helper functions:

```python
# Upload raw JSON to bronze
upload_bronze_json(client, source="coingecko", data=raw_json)

# Upload validated Parquet to silver
upload_silver_parquet(client, source="market_data", table=pyarrow_table)
```

Each function automatically generates the correct partitioned path:

```
coingecko/year=2026/month=02/day=09/hour=14/coingecko_1707500000.json
```

---

## 8. Phase 4 — Streaming Pipeline (Real-Time Trades)

> "The streaming pipeline is the heartbeat of CryptoPulse — it processes live trades from Binance 24/7, transforming a firehose of individual trades into meaningful 1-minute candles."

### 8.1 The Streaming Architecture

```
Binance Exchange          Kafka                Stream Processor       PostgreSQL
┌──────────┐         ┌──────────┐         ┌──────────────────┐    ┌──────────┐
│ WebSocket │  JSON   │raw.trades│  JSON   │ WindowBuffer per │    │fact_     │
│ Server    │────────→│ topic    │────────→│ pair (BTCUSDT,   │───→│trades_   │
│           │ ~300/s  │          │         │ ETHUSDT, ...)    │    │1min      │
│ 10 pairs  │         │10 parts │         │                  │    │          │
└──────────┘         └──────────┘         │ Every 60s:       │    │fact_     │
                       ↑                   │ Flush window     │───→│volume_   │
                       │                   │ Check anomaly    │    │anomalies │
                     dlq.trades            └──────────────────┘    └──────────┘
                     (bad msgs)
```

### 8.2 Binance WebSocket Producer

**File**: `streaming/binance_producer.py`

**What it does**: Connects to Binance WebSocket, receives real-time trades, and pushes them to Kafka.

**Combined Stream**: Instead of opening 10 separate WebSocket connections (one per pair), we use ONE combined stream:

```python
ws_url = "wss://stream.binance.com:9443/stream?streams=btcusdt@trade/ethusdt@trade/..."
```

**Kafka Producer Configuration**:

```python
config = {
    "enable.idempotence": True,   # Prevents duplicate messages
    "acks": "all",                # All Kafka replicas must confirm
    "compression.type": "lz4",   # 60% smaller messages
    "linger.ms": 50,             # Batch messages for 50ms before sending
    "batch.num.messages": 500,   # Up to 500 messages per batch
}
```

- **`enable.idempotence`**: Even if a network hiccup causes a retry, Kafka guarantees the message is stored only once
- **`linger.ms`**: Instead of sending 1 message at a time, wait 50ms and send a batch — much more efficient
- **`compression.type`**: LZ4 compression reduces disk usage and network bandwidth

**Automatic Reconnection**: If the WebSocket disconnects:

```
Disconnect → wait 1s → reconnect
Disconnect → wait 2s → reconnect  (2x backoff)
Disconnect → wait 4s → reconnect
... up to max 30s
```

**Graceful Shutdown**: On SIGTERM (Docker stopping the container):

1. Stop receiving new trades
2. Flush all pending Kafka messages
3. Clean up connections

### 8.3 Stream Processor — OHLCV Aggregation

**File**: `streaming/stream_processor.py`

This is the most complex component. Let's break it down:

**The WindowBuffer Data Structure**:

```python
@dataclass
class WindowBuffer:
    pair: str              # e.g., "BTCUSDT"
    window_start_ms: int   # Epoch ms, floored to minute boundary
    open_price: float      # First trade's price
    high_price: float      # Highest price seen
    low_price: float       # Lowest price seen
    close_price: float     # Most recent trade's price
    volume_sum: float      # Total quantity traded
    vwap_numerator: float  # sum(price × quantity) for VWAP calculation
    trade_count: int       # Number of trades in the window
```

Each trading pair gets its own `WindowBuffer`. When a trade arrives:

1. Floor the trade's timestamp to the nearest minute boundary
2. If this is a new minute → flush the old window → create a new one
3. Update the window: `high = max(high, price)`, `low = min(low, price)`, etc.

**Window Flushing** (every 60 seconds per pair):

```
Completed window → INSERT INTO warehouse.fact_trades_1min (with UPSERT)
                 → Check for volume anomaly
                 → Log to structlog
```

**Idempotent Upserts**: The SQL uses `ON CONFLICT DO UPDATE` — if the same candle is flushed twice (e.g., after a restart), it overwrites instead of duplicating:

```sql
INSERT INTO warehouse.fact_trades_1min (pair, window_start, ...)
ON CONFLICT (pair, window_start) DO UPDATE SET ...
```

**Dead Letter Queue (DLQ)**: If a Kafka message can't be parsed as JSON, it goes to the `dlq.trades` topic instead of crashing the processor.

**Health Check Server**: The processor runs a tiny HTTP server on port 8001:

- `GET /health` → returns 200 if trades were processed in the last 2 minutes
- `GET /metrics` → returns Prometheus-format metrics (trades processed, windows flushed)

Docker uses this to know if the container is healthy.

### 8.4 Anomaly Detector — Volume Spike Detection

**File**: `streaming/anomaly_detector.py`

**How it works**:

1. Maintain a **rolling 60-element deque** (last 60 minutes of volumes) per pair
2. For each new 1-minute candle, compute mean ($\mu$) and standard deviation ($\sigma$) from the deque
3. If $volume > \mu + 3\sigma$ → **anomaly detected!**

**Why 3 sigma?** In a normal distribution, 99.7% of values fall within 3 standard deviations of the mean. So a 3-sigma event is extremely unusual.

```python
def is_anomaly(self, volume: float, threshold: float = 3.0) -> bool:
    if self.count < 10:        # Need at least 10 data points
        return False
    return volume > self.mean + threshold * self.stddev
```

**News Correlation**: When an anomaly is detected, we look for the **nearest news event** within ±30 minutes:

```sql
SELECT coin_id || ': ' || dominant_source || ' (sentiment=' || avg_sentiment || ')'
FROM warehouse.fact_sentiment
WHERE window_start BETWEEN :window_start - INTERVAL '30 minutes'
                     AND :window_start + INTERVAL '30 minutes'
ORDER BY ABS(EXTRACT(EPOCH FROM window_start - :window_start))
LIMIT 1
```

This answers: "Was there news around the time of this volume spike?"

---

## 9. Phase 5 — Orchestration (Airflow DAGs)

> "Airflow is the conductor of the orchestra — it ensures every pipeline runs at the right time, in the right order, and recovers from failures."

### 9.1 What Is a DAG?

DAG = **Directed Acyclic Graph**. It's a set of tasks with dependencies:

```
Task A ──→ Task C ──→ Task E
Task B ──→ Task D ──↗
```

- "Directed": arrows go in one direction (A before C, never C before A)
- "Acyclic": no loops (you can't have A → B → C → A)

### 9.2 DAG 1: Market Data Pipeline (Hourly)

**File**: `airflow/dags/market_data_pipeline.py`

**Schedule**: `0 * * * *` (every hour, on the hour)

**Task flow**:

```
fetch_coingecko_markets
    ├──→ upload_bronze        (save raw JSON to MinIO)
    ├──→ clean_to_silver      (validate + save Parquet to MinIO)
    └──→ load_to_postgres     (upsert into fact_market_hourly + dim_coins)
              └──→ run_dbt_staging  (transform data with dbt models)
```

**Key design decisions**:

- **Parallel uploads**: bronze and silver uploads run at the same time (they don't depend on each other)
- **Idempotent loads**: uses `ON CONFLICT DO UPDATE` — safe to re-run
- **SLA**: alerts if DAG exceeds 15 minutes
- **Retry**: 3 retries, 5-minute delay, exponential backoff

The `@task()` decorator is Airflow's **TaskFlow API** — each function becomes a self-contained task that can be monitored, retried, and logged independently.

### 9.3 DAG 2: Sentiment Pipeline (Every 6 Hours)

**File**: `airflow/dags/sentiment_pipeline.py`

**Schedule**: `0 */6 * * *` (at 00:00, 06:00, 12:00, 18:00 UTC)

**Task flow**:

```
fetch_newsapi        →  score_news_sentiment     →  upload_news_bronze
fetch_google_news    →  score_google_sentiment    →  upload_google_bronze
                                                   →  clean_to_silver
                                                   →  load_to_postgres  →  dbt_sentiment_marts
```

**Aggregation logic**: Sentiment is aggregated **per coin** using weighted averages:

- NewsAPI articles: weight = 2.0 (higher quality, curated)
- Google News: weight = 1.5 (broader coverage but noisier)

```python
avg_sentiment = weighted_sum / weight_total
```

### 9.4 DAG 3: dbt Daily Refresh (02:00 UTC)

**File**: `airflow/dags/dbt_daily_refresh.py`

**Schedule**: `0 2 * * *` (daily at 2:00 AM UTC — a quiet time for crypto markets)

**Task flow**:

```
dbt_seed  →  dbt_run_full  →  dbt_test
```

1. **`dbt seed`**: loads static CSV data (coin_metadata.csv)
2. **`dbt run --full-refresh`**: rebuilds ALL dbt models from scratch (not incremental)
3. **`dbt test`**: runs all data quality tests (prices > 0, sentiment in [-1,1], no future timestamps)

---

## 10. Phase 6 — Transformations (dbt Models)

> "dbt is where raw data becomes analytical insight. It uses SQL to progressively refine data through 3 layers."

### 10.1 The 3 Model Layers

```
┌─────────────────┐     ┌──────────────────┐     ┌────────────────────┐
│  STAGING (Views) │     │  INTERMEDIATE     │     │  MARTS (Tables)     │
│                  │     │  (Incremental)    │     │                     │
│ stg_market_data  │────→│ int_hourly_ohlcv  │────→│ mart_market_regime  │
│ stg_trades       │     │ int_sentiment_agg │     │ mart_sentiment_corr │
│ stg_sentiment    │     │                   │     │ mart_dashboard      │
└─────────────────┘     └──────────────────┘     └────────────────────┘
  (type casting,          (joins, aggregation,      (business logic,
   renaming,               deduplication)            final output)
   filtering)
```

### 10.2 Staging Models — Clean and Rename

**`stg_market_data.sql`**: Simple view that renames columns and filters bad data:

```sql
SELECT
    coin_id,
    timestamp AS snapshot_ts,        -- Rename for clarity
    price_usd,
    total_volume AS volume_24h,       -- More descriptive name
    ...
FROM warehouse.fact_market_hourly
WHERE price_usd IS NOT NULL AND price_usd > 0   -- Filter invalid data
```

**`stg_trades.sql`**: Filters out partial candles (candles that were flushed mid-window during shutdown):

```sql
WHERE trade_count > 0 AND open_price > 0 AND volume >= 0
```

**`stg_sentiment.sql`**: Validates sentiment range and adds computed column:

```sql
SELECT *, (article_count + google_news_count) AS total_source_count
WHERE avg_sentiment BETWEEN -1 AND 1
```

These are all **views** (not physical tables) — they don't store data, they just define a clean "lens" over the raw tables.

### 10.3 Intermediate Models — Aggregate and Enrich

**`int_hourly_ohlcv.sql`**: Aggregates 1-minute candles into 1-hour candles:

This is the same OHLCV concept from section 2.4, but at the hourly level:

- **Open** = first minute's open price
- **High** = maximum of all minutes' high prices
- **Low** = minimum of all minutes' low prices
- **Close** = last minute's close price
- **Volume** = sum of all minutes' volumes

Uses `ROW_NUMBER()` window functions to identify the first and last minute of each hour.

This model is **incremental** — it only processes new data since the last run:

```sql
{% if is_incremental() %}
    AND window_start > (SELECT MAX(hour_start) FROM {{ this }})
{% endif %}
```

**`int_sentiment_agg.sql`**: Groups sentiment into 6-hour windows and computes weighted averages.

### 10.4 Mart Models — Business Intelligence

**`mart_market_regime.sql`**: Classifies each coin-hour into a market regime.

The logic:

1. Compute **hourly return** using `LAG()` window function:
   ```sql
   (price_now - price_1h_ago) / price_1h_ago * 100
   ```
2. Compute **24h rolling return** (price now vs 24 hours ago)
3. Compute **24h volatility** (standard deviation of hourly returns):
   ```sql
   STDDEV(return_1h_pct) OVER (ROWS BETWEEN 23 PRECEDING AND CURRENT ROW)
   ```
4. Classify into regime using CASE WHEN:
   ```sql
   CASE
       WHEN return_24h > 2 AND volatility < 5 THEN 'Bull'
       WHEN return_24h < -2 AND volatility < 5 THEN 'Bear'
       ...
   END AS regime
   ```

**`mart_sentiment_correlation.sql`**: Computes Pearson correlation between sentiment and price.

Uses PostgreSQL's built-in `CORR()` aggregate function:

```sql
CORR(sentiment_score, price_change_6h) AS correlation_7d
```

Also computes **lead/lag analysis**: does sentiment from 6h ago predict current price change?

```sql
LAG(sentiment, 1) OVER (...) AS sentiment_lag_6h   -- 1 window = 6 hours
LAG(sentiment, 2) OVER (...) AS sentiment_lag_12h
LAG(sentiment, 4) OVER (...) AS sentiment_lag_24h
```

**`mart_dashboard.sql`**: Pre-computed view for the dashboard combining:

- Latest price per coin
- 1-hour price change
- Latest sentiment score
- Current market regime
- Volume anomaly count in the last hour

This single table powers all the dashboard KPIs.

### 10.5 dbt Tests — Data Quality Gates

**Custom SQL tests** (in `dbt_cryptopulse/tests/`):

1. **`assert_price_positive.sql`**: All prices must be > 0
2. **`assert_sentiment_range.sql`**: All sentiment scores must be between -1 and 1
3. **`assert_no_future_timestamps.sql`**: No record has a timestamp more than 5 minutes in the future (allows for minor clock skew)

**Schema tests** (in `schema.yml`):

- `not_null` on all primary key columns
- `unique` on `dim_coins.coin_id`

### 10.6 dbt Schema Definition

**File**: `dbt_cryptopulse/models/staging/schema.yml`

This YAML file declares:

- **Sources**: tells dbt where the raw tables live (`warehouse` schema)
- **Column tests**: automated data quality checks
- **Descriptions**: documentation for each table and column

```yaml
sources:
  - name: warehouse
    schema: warehouse
    tables:
      - name: fact_market_hourly
        columns:
          - name: price_usd
            tests: [not_null]
```

---

## 11. Phase 7 — Serving Layer (API & Dashboard)

> "The serving layer is the reason the project exists — it puts data in front of users."

### 11.1 FastAPI — REST API

**File**: `api/main.py` (entry point), `api/routers/` (route handlers), `api/schemas.py` (data models)

**Endpoints**:

| Method | Path                                          | Returns                                     |
| ------ | --------------------------------------------- | ------------------------------------------- |
| `GET`  | `/health`                                     | `{"status": "healthy", "version": "1.0.0"}` |
| `GET`  | `/api/v1/prices?coin_id=bitcoin&limit=24`     | Hourly price history                        |
| `GET`  | `/api/v1/prices/live?pair=BTCUSDT&minutes=60` | 1-minute trade candles                      |
| `GET`  | `/api/v1/sentiment?coin_id=bitcoin&days=7`    | Sentiment time series                       |
| `GET`  | `/api/v1/sentiment/correlations`              | Sentiment-price correlation leaderboard     |
| `GET`  | `/api/v1/alerts?pair=BTCUSDT&limit=20`        | Volume anomaly alerts                       |

**Key technical details**:

- **Uses `asyncpg`** (not SQLAlchemy) for async database queries — FastAPI is async, so the DB client should be too
- **Connection pooling**: maintains 2–5 database connections for reuse
- **Pydantic response models**: every response is validated against a schema:
  ```python
  class PriceRecord(BaseModel):
      coin_id: str
      timestamp: datetime
      price_usd: float
      market_cap: Optional[float] = None
  ```
- **CORS middleware**: allows the dashboard (running on :8501) to call the API (running on :8000)
- **Auto-documentation**: Swagger UI at `/docs`, ReDoc at `/redoc`

### 11.2 Streamlit Dashboard — 4 Pages

**File**: `dashboard/app.py` (entry point), `dashboard/pages/` (4 pages)

**Page 1 — Live Market Overview** (`pages/1_live_market.py`):

- Auto-refreshes every 10 seconds
- Price ticker showing top 10 coins (current price, 24h change)
- Interactive candlestick chart (Plotly) for selected trading pair
- Volume anomaly markers (red triangles on the chart)
- Market regime badge ("Bull 🟢", "Bear 🔴", etc.)

**Page 2 — Sentiment Analysis** (`pages/2_sentiment.py`):

- Sentiment **heatmap** (coins × time windows, color = sentiment)
- Price vs. Sentiment **overlay chart** (dual Y-axis)
- Correlation **leaderboard** (most sentiment-driven coins)
- Refreshes every 30 seconds

**Page 3 — Historical Analytics** (`pages/3_historical.py`):

- **Multi-coin comparison**: normalized price chart (all coins start at 100%)
- **Market regime timeline**: stacked bar showing regime changes
- **Data quality metrics**: freshness, record counts, null rates

**Page 4 — Pipeline Health** (`pages/4_pipeline_health.py`):

- Embeds the **Grafana** monitoring dashboard via iframe
- Links to Airflow, MinIO, and API documentation

### 11.3 Dashboard Components

**`components/charts.py`** — Plotly chart builders:

- `candlestick_chart()`: OHLCV chart with volume subplot and anomaly markers
- `sentiment_heatmap()`: pivot table → color-coded heatmap
- `price_sentiment_overlay()`: dual-axis chart showing price and sentiment together
- `multi_coin_comparison()`: normalized price comparison across coins
- `regime_timeline()`: stacked bar chart of market regimes over time

**`components/data_loader.py`** — Database queries with caching:

- Uses `@st.cache_data(ttl=10)` to avoid hammering the database
- Each function is a simple `SELECT` query via SQLAlchemy

**`components/metrics.py`** — KPI display widgets:

- `price_ticker()`: shows coin name, price, 24h change with color coding
- `regime_badge()`: returns emoji + text for each regime
- `data_freshness_card()`: shows when each data source was last updated

---

## 12. Phase 8 — Monitoring (Grafana & Prometheus)

> "You don't know what you don't measure."

### 12.1 Prometheus — Metrics Collection

**File**: `monitoring/prometheus/prometheus.yml`

Prometheus **scrapes** metrics from our services every 15 seconds:

```yaml
scrape_configs:
  - job_name: "streaming"
    static_configs:
      - targets: ["streaming:8001"] # /metrics endpoint
  - job_name: "api"
    static_configs:
      - targets: ["api:8000"] # /metrics endpoint
```

The streaming processor exposes:

- `trades_processed_total` — counter of all trades processed
- `windows_flushed_total` — counter of OHLCV windows flushed

### 12.2 Grafana — Visual Monitoring

**File**: `monitoring/grafana/provisioning/`

Grafana provides dashboards showing:

- **Trades per second**: is the streaming pipeline keeping up?
- **Windows per minute**: how many OHLCV candles are being produced?
- **Data freshness**: when was the last data point for each source?

The dashboards are **auto-provisioned** — when Grafana starts, it automatically loads the dashboard JSON and connects to Prometheus.

---

## 13. Phase 9 — Testing & Data Quality

> "Tests don't just find bugs — they document what the system is supposed to do."

### 13.1 pytest Test Suite

**File**: `tests/` directory

| Test File                   | What It Tests                                    | Type        |
| --------------------------- | ------------------------------------------------ | ----------- |
| `test_coingecko.py`         | CoinGecko API parsing, error handling            | Unit        |
| `test_sentiment.py`         | VADER scoring, crypto lexicon, edge cases        | Unit        |
| `test_ohlcv_aggregation.py` | 1-minute candle computation from raw trades      | Unit        |
| `test_anomaly_detection.py` | Volume spike detection (3-sigma rule)            | Unit        |
| `test_schema_validation.py` | PyArrow schema enforcement (rejects bad types)   | Unit        |
| `test_data_quality.py`      | Null checks, valid ranges, referential integrity | Integration |
| `test_transformations.py`   | dbt model output validation                      | Integration |

### 13.2 Test Fixtures

**File**: `tests/conftest.py`

Provides reusable test data:

- **Mock API responses**: realistic CoinGecko/NewsAPI JSON
- **Sample trade data**: list of trades for OHLCV testing
- **Test database**: in-memory SQLite for fast tests

### 13.3 Key Test Examples

**Testing OHLCV Aggregation**:

```python
def test_ohlcv_from_trades():
    trades = [
        {"price": 45000, "quantity": 0.1},  # Open
        {"price": 45500, "quantity": 0.5},  # High
        {"price": 44800, "quantity": 0.2},  # Low
        {"price": 45200, "quantity": 0.3},  # Close
    ]
    candle = aggregate_trades(trades)
    assert candle.open_price == 45000
    assert candle.high_price == 45500
    assert candle.low_price == 44800
    assert candle.close_price == 45200
    assert candle.volume == 1.1  # 0.1 + 0.5 + 0.2 + 0.3
```

**Testing Anomaly Detection**:

```python
def test_volume_spike_detected():
    detector = AnomalyDetector()
    # Add 60 normal volumes
    for _ in range(60):
        detector.check(pair="BTCUSDT", volume=100.0)
    # Add spike volume (10x normal) = should be anomaly
    assert detector.check(pair="BTCUSDT", volume=1000.0) == True
```

### 13.4 dbt Tests

Run via `dbt test` command:

- **Schema tests**: `not_null`, `unique` on primary keys
- **Custom tests**:
  - All prices > 0
  - All sentiment scores in [-1, +1]
  - No future timestamps (with 5-minute tolerance)

---

## 14. Phase 10 — Deployment & Going Live

### 14.1 Local Development

```bash
# 1. Clone the repository
git clone <repository-url> && cd cryptopulse

# 2. Copy and configure environment variables
cp .env.example .env
# Edit .env: add NEWSAPI_KEY, REDDIT_CLIENT_ID, etc.

# 3. Generate Airflow Fernet key (encryption key for passwords)
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"

# 4. Start everything
docker compose up -d --build

# 5. Seed historical data (7 days of backfill)
make seed
```

### 14.2 API Keys Required

| Service           | Required?              | Free Tier        | Sign Up               |
| ----------------- | ---------------------- | ---------------- | --------------------- |
| CoinGecko         | No (works without key) | 30 calls/min     | coingecko.com         |
| NewsAPI           | Yes                    | 100 requests/day | newsapi.org/register  |
| Reddit (PRAW)     | Yes                    | 60 requests/min  | reddit.com/prefs/apps |
| Binance WebSocket | No                     | Unlimited        | No key needed         |
| Google News RSS   | No                     | Unlimited        | No key needed         |

### 14.3 Makefile Shortcuts

**File**: `Makefile`

| Command     | What It Does                   |
| ----------- | ------------------------------ |
| `make up`   | `docker compose up -d --build` |
| `make down` | `docker compose down -v`       |
| `make seed` | Run historical data backfill   |
| `make test` | Run pytest                     |
| `make logs` | Follow all container logs      |

### 14.4 Service URLs After Deployment

| Service          | URL                          | Login                    |
| ---------------- | ---------------------------- | ------------------------ |
| Dashboard        | http://localhost:8501        | None                     |
| API Docs         | http://localhost:8000/docs   | None                     |
| Airflow          | http://localhost:8080        | admin / admin            |
| MinIO            | http://localhost:9001        | minioadmin / (from .env) |
| Grafana          | http://localhost:3001        | admin / admin            |
| Prometheus       | http://localhost:9090        | None                     |
| Streaming Health | http://localhost:8001/health | None                     |

---

## 15. File-by-File Code Walkthrough

### 15.1 Project Root Files

| File                   | Purpose                    | Key Content                                           |
| ---------------------- | -------------------------- | ----------------------------------------------------- |
| `docker-compose.yml`   | Defines all 11+ containers | Services, ports, dependencies, health checks, volumes |
| `Dockerfile.airflow`   | Airflow image              | Python deps + Airflow + dbt + project code            |
| `Dockerfile.streaming` | Streaming image            | Python deps + confluent-kafka + websockets            |
| `Dockerfile.dashboard` | Dashboard/API image        | Python deps + Streamlit + Plotly + FastAPI            |
| `requirements.txt`     | Python dependencies        | ~30 packages, all pinned versions                     |
| `Makefile`             | CLI shortcuts              | `make up`, `make down`, `make test`, `make seed`      |
| `.env.example`         | Environment template       | API keys, passwords, configuration                    |

### 15.2 `ingestion/` — Data Collection Layer

| File             | Lines | Responsibility                                             |
| ---------------- | ----- | ---------------------------------------------------------- |
| `coingecko.py`   | ~220  | Async CoinGecko API client + parser                        |
| `newsapi.py`     | ~170  | Async NewsAPI client + parser + coin mention detection     |
| `google_news.py` | ~250  | Google News RSS client + parser                            |
| `reddit.py`      | ~120  | PRAW-based Reddit client                                   |
| `sentiment.py`   | ~170  | VADER scorer with crypto lexicon (50+ custom words)        |
| `utils.py`       | ~200  | Rate limiter, retry decorator, structured logging, configs |

### 15.3 `storage/` — Data Storage Layer

| File                 | Lines | Responsibility                                               |
| -------------------- | ----- | ------------------------------------------------------------ |
| `postgres_client.py` | ~160  | SQLAlchemy ORM models (5 tables) + connection pool factory   |
| `minio_client.py`    | ~200  | MinIO upload/download helpers for JSON and Parquet           |
| `schemas.py`         | ~120  | PyArrow schema definitions (4 schemas) + validation function |

### 15.4 `streaming/` — Real-Time Processing

| File                  | Lines | Responsibility                                                    |
| --------------------- | ----- | ----------------------------------------------------------------- |
| `binance_producer.py` | ~200  | WebSocket → Kafka producer with reconnection                      |
| `stream_processor.py` | ~320  | Kafka consumer → WindowBuffer → PostgreSQL writer + health server |
| `anomaly_detector.py` | ~200  | Rolling statistics + 3-sigma anomaly detection + news correlation |

### 15.5 `airflow/dags/` — Pipeline Orchestration

| File                      | Lines | Responsibility                                             |
| ------------------------- | ----- | ---------------------------------------------------------- |
| `market_data_pipeline.py` | ~170  | Hourly: CoinGecko → MinIO → PostgreSQL → dbt               |
| `sentiment_pipeline.py`   | ~230  | 6-hourly: NewsAPI + Google News → VADER → PostgreSQL → dbt |
| `dbt_daily_refresh.py`    | ~70   | Daily: dbt seed → run --full-refresh → test                |

### 15.6 `dbt_cryptopulse/models/` — SQL Transformations

| File                             | Type         | Materialization | What It Computes                          |
| -------------------------------- | ------------ | --------------- | ----------------------------------------- |
| `stg_market_data.sql`            | Staging      | View            | Clean market data with renames            |
| `stg_trades.sql`                 | Staging      | View            | Filtered trade candles (no partials)      |
| `stg_sentiment.sql`              | Staging      | View            | Validated sentiment + total source count  |
| `int_hourly_ohlcv.sql`           | Intermediate | Incremental     | 1-minute candles → 1-hour candles         |
| `int_sentiment_agg.sql`          | Intermediate | Incremental     | 6-hour weighted sentiment averages        |
| `mart_market_regime.sql`         | Mart         | Table           | Regime classification per coin per hour   |
| `mart_sentiment_correlation.sql` | Mart         | Table           | 7-day sentiment-price Pearson correlation |
| `mart_dashboard.sql`             | Mart         | Table           | Pre-computed dashboard snapshot           |

### 15.7 `api/` — REST API

| File                   | Lines | Responsibility                                       |
| ---------------------- | ----- | ---------------------------------------------------- |
| `main.py`              | ~45   | FastAPI app, CORS, health check, router includes     |
| `schemas.py`           | ~65   | Pydantic response models (5 models)                  |
| `routers/prices.py`    | ~75   | `/prices` and `/prices/live` endpoints               |
| `routers/sentiment.py` | ~75   | `/sentiment` and `/sentiment/correlations` endpoints |
| `routers/alerts.py`    | ~65   | `/alerts` endpoint for volume anomalies              |

### 15.8 `dashboard/` — Streamlit Web App

| File                         | Lines | Responsibility                                        |
| ---------------------------- | ----- | ----------------------------------------------------- |
| `app.py`                     | ~35   | Main page with project description                    |
| `pages/1_live_market.py`     | ~95   | Real-time candlestick + price ticker + anomalies      |
| `pages/2_sentiment.py`       | ~90   | Heatmap + sentiment-price overlay + correlation table |
| `pages/3_historical.py`      | ~70   | Multi-coin comparison + regime timeline               |
| `pages/4_pipeline_health.py` | ~40   | Embedded Grafana iframe                               |
| `components/charts.py`       | ~200  | Plotly chart builder functions                        |
| `components/data_loader.py`  | ~150  | Cached PostgreSQL query functions                     |
| `components/metrics.py`      | ~80   | KPI cards and display widgets                         |

### 15.9 `tests/` — Test Suite

| File                        | Lines | Tests                                                     |
| --------------------------- | ----- | --------------------------------------------------------- |
| `conftest.py`               | ~80   | pytest fixtures (mock data, fake API responses)           |
| `test_coingecko.py`         | ~100  | Parse market data, handle missing fields, error cases     |
| `test_sentiment.py`         | ~80   | VADER scoring, crypto words, empty strings, batch scoring |
| `test_ohlcv_aggregation.py` | ~90   | Trade → candle aggregation, edge cases                    |
| `test_anomaly_detection.py` | ~80   | Spike detection, insufficient data, normal volume         |
| `test_schema_validation.py` | ~70   | PyArrow schema enforcement, rejection of bad types        |
| `test_data_quality.py`      | ~60   | Null checks, range validation                             |
| `test_transformations.py`   | ~50   | dbt output validation                                     |

---

## 16. Data Flow — End-to-End Journey of a Data Point

### 16.1 Journey of a Bitcoin Price (Batch Path)

```
1. CoinGecko API returns: {"current_price": 45123.45, "id": "bitcoin", ...}
                    ↓
2. coingecko.py parses → {"coin_id": "bitcoin", "price_usd": 45123.45, ...}
                    ↓
3. Airflow task uploads raw JSON to MinIO:
   bronze/coingecko/year=2026/month=02/day=09/hour=14/coingecko_1707500000.json
                    ↓
4. Airflow task validates with PyArrow schema, writes to:
   silver/market_data/year=2026/month=02/day=09/hour=14/market_data_1707500000.parquet
                    ↓
5. Airflow task runs SQL:
   INSERT INTO warehouse.fact_market_hourly (coin_id, timestamp, price_usd, ...)
   ON CONFLICT (coin_id, timestamp) DO UPDATE SET ...
                    ↓
6. dbt model stg_market_data reads fact_market_hourly (view):
   SELECT coin_id, timestamp AS snapshot_ts, price_usd, ... WHERE price_usd > 0
                    ↓
7. dbt model mart_market_regime classifies:
   24h return = +3.2%, volatility = 2.1% → regime = "Bull"
                    ↓
8. dbt model mart_dashboard joins everything:
   bitcoin | $45,123 | +3.2% (24h) | sentiment: 0.42 | Bull | 0 anomalies
                    ↓
9. Dashboard queries mart_dashboard and displays the KPI card:
   ┌───────────────────────────────┐
   │ ₿ Bitcoin         $45,123.45 │
   │ 24h: +3.2% 📈    Bull 🟢     │
   │ Sentiment: 0.42 (Positive)   │
   └───────────────────────────────┘
```

### 16.2 Journey of a Binance Trade (Streaming Path)

```
1. Binance WebSocket sends: {"s":"BTCUSDT", "p":"45123.45", "q":"0.001", "T":1707500000123}
                    ↓
2. binance_producer.py receives via WebSocket and produces to Kafka:
   Topic: raw.trades, Key: BTCUSDT, Value: {"s":"BTCUSDT","p":"45123.45",...}
                    ↓
3. stream_processor.py consumes from Kafka and updates WindowBuffer:
   BTCUSDT window 14:23:00:
     open=45100, high=45200, low=45050, close=45123.45, volume=12.5, trades=847
                    ↓
4. At 14:24:00 (new minute), stream_processor flushes the 14:23:00 window:
   INSERT INTO warehouse.fact_trades_1min (pair, window_start, open_price, ...)
   ON CONFLICT (pair, window_start) DO UPDATE SET ...
                    ↓
5. anomaly_detector checks: volume=12.5, mean=8.2, stddev=1.1
   12.5 > 8.2 + 3×1.1 = 11.5 → ANOMALY DETECTED!
                    ↓
6. anomaly_detector finds nearest news:
   "bitcoin: Reuters (sentiment=0.82)" within 30 min
                    ↓
7. INSERT INTO warehouse.fact_volume_anomalies (pair, volume, mean, deviation_pct, ...)
                    ↓
8. Dashboard shows on the candlestick chart:
   🔺 Red triangle marker at 14:23 with tooltip: "Volume spike: +52.4%"
```

### 16.3 Journey of a News Article (Sentiment Path)

```
1. NewsAPI returns: {"title": "Bitcoin surges past $45K as institutional adoption grows", ...}
                    ↓
2. newsapi.py parses and detects coin mentions:
   coin_mentions = ["bitcoin"] (found "Bitcoin" in title)
                    ↓
3. sentiment.py scores: "Bitcoin surges past $45K as institutional adoption grows"
   VADER output: compound=0.7906, pos=0.442, neg=0.0, neu=0.558
   (Words: "surges" → +2.5, "adoption" → +2.0, "grows" → +1.0)
                    ↓
4. Airflow task uploads scored article to bronze:
   bronze/newsapi/year=2026/.../newsapi_1707500000.json
                    ↓
5. Airflow task aggregates per coin:
   bitcoin: 15 articles, weighted avg sentiment = 0.42
                    ↓
6. INSERT INTO warehouse.fact_sentiment (coin_id, window_start, avg_sentiment, article_count)
                    ↓
7. dbt model mart_sentiment_correlation computes:
   CORR(sentiment, price_change) = 0.67 → is_sentiment_driven = TRUE
                    ↓
8. Dashboard shows on the correlation leaderboard:
   | Coin    | Correlation | Sentiment-Driven |
   | Bitcoin | 0.67        | ✅ Yes            |
```

---

## 17. Key Design Decisions & Trade-offs

### 17.1 Architectural Decisions

| Decision                 | Alternatives Considered     | Why This Choice                                     |
| ------------------------ | --------------------------- | --------------------------------------------------- |
| PostgreSQL for warehouse | DuckDB, ClickHouse          | Concurrent reads from dashboard + API + dbt         |
| MinIO for data lake      | Local filesystem, SQLite    | S3 API discipline, web UI, easy AWS migration       |
| Kafka KRaft mode         | Kafka + Zookeeper           | One less container, simpler operations              |
| dbt for transforms       | Python scripts, Spark       | SQL-first, testable, documented, lineage graphs     |
| Streamlit for dashboard  | Metabase, Superset, Grafana | Python-native, real-time, free cloud hosting        |
| VADER for sentiment      | GPT/LLM, TextBlob           | Zero cost, fast, deterministic, good enough         |
| Medallion architecture   | Single table writes         | Clear lineage, easy debugging, reprocessing support |

### 17.2 What Works Well

- **Idempotent everything**: Every write operation uses `ON CONFLICT DO UPDATE`. Safe to re-run any pipeline.
- **Decoupled streaming**: Producer and consumer run independently via Kafka. If one crashes, the other continues.
- **Structured logging**: Every log entry is machine-parseable JSON with correlation IDs.
- **Health checks**: Every container reports its health. Docker restarts unhealthy containers.

### 17.3 Known Limitations

- **VADER accuracy**: Rule-based sentiment is ~70-80% accurate. LLMs would be better but cost money.
- **CoinGecko free tier**: 30 calls/min limit constrains us to hourly snapshots (not per-minute).
- **No exactly-once for batch**: If Airflow fails mid-pipeline, some data might be written to MinIO but not PostgreSQL. The idempotent upserts handle this gracefully, but it's not atomic.
- **Single Kafka broker**: Production would use 3+ brokers for fault tolerance. We use 1 for simplicity.

---

## 18. Glossary

| Term                 | Definition                                                                                     |
| -------------------- | ---------------------------------------------------------------------------------------------- |
| **API**              | Application Programming Interface — a way for programs to talk to each other                   |
| **ATH**              | All-Time High — the highest price ever reached                                                 |
| **Batch processing** | Processing data in chunks on a schedule (hourly, daily)                                        |
| **Broker**           | A message queue server (like Kafka) that sits between producers and consumers                  |
| **CORS**             | Cross-Origin Resource Sharing — allows web pages to call APIs on different domains             |
| **DAG**              | Directed Acyclic Graph — a workflow of tasks with dependencies                                 |
| **dbt**              | Data Build Tool — transforms data using SQL inside a database                                  |
| **DLQ**              | Dead Letter Queue — where bad messages go instead of crashing the system                       |
| **Docker**           | A tool that packages applications into containers (isolated environments)                      |
| **FERNET key**       | Encryption key used by Airflow to secure passwords                                             |
| **Idempotent**       | An operation that produces the same result no matter how many times you run it                 |
| **Kafka**            | A distributed message broker for high-throughput streaming                                     |
| **KRaft**            | Kafka Raft — Kafka's built-in consensus protocol (replaces Zookeeper)                          |
| **Lakehouse**        | Architecture combining data lake (cheap storage) with data warehouse (fast queries)            |
| **Market Cap**       | Total value of a cryptocurrency = price × circulating supply                                   |
| **Medallion**        | Bronze/Silver/Gold architecture for progressive data refinement                                |
| **MinIO**            | S3-compatible object storage that runs locally                                                 |
| **OHLCV**            | Open, High, Low, Close, Volume — standard price candle format                                  |
| **Parquet**          | Columnar file format optimized for analytical queries                                          |
| **PostgreSQL**       | Open-source relational database used as the data warehouse                                     |
| **Prometheus**       | Metrics collection system that scrapes endpoints on a schedule                                 |
| **PRAW**             | Python Reddit API Wrapper                                                                      |
| **REST**             | Representational State Transfer — a style of web API design                                    |
| **Sigma ($\sigma$)** | Standard deviation — a measure of how spread out values are                                    |
| **Streaming**        | Processing data continuously as it arrives (real-time)                                         |
| **UPSERT**           | INSERT or UPDATE if a conflict exists (combine CREATE and UPDATE)                              |
| **VADER**            | Valence Aware Dictionary and sEntiment Reasoner — rule-based sentiment tool                    |
| **VWAP**             | Volume-Weighted Average Price                                                                  |
| **WebSocket**        | Persistent bidirectional connection for real-time data (unlike HTTP which is request-response) |
| **Window function**  | SQL function that operates over a "window" of rows (LAG, STDDEV, ROW_NUMBER)                   |

---

## Summary — What Makes This Project "Production-Grade"

| Quality             | How It's Achieved                                                   |
| ------------------- | ------------------------------------------------------------------- |
| **Reliability**     | Retry logic, idempotent writes, dead letter queues, health checks   |
| **Observability**   | Structured logging, Prometheus metrics, Grafana dashboards          |
| **Scalability**     | Kafka decoupling, connection pooling, incremental dbt models        |
| **Data Quality**    | PyArrow schema validation, dbt tests, null checks, range validation |
| **Reproducibility** | Docker Compose (single command), .env file, Makefile shortcuts      |
| **Maintainability** | Layered architecture, separation of concerns, typed Python code     |

---

> **This guide was generated from the actual source code of the CryptoPulse project. Every code snippet, SQL query, and architectural detail reflects the real implementation.**
