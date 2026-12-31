"""
CryptoPulse Dashboard — Main Entry Point

Multi-page Streamlit application for real-time cryptocurrency
market intelligence visualization.
"""

import streamlit as st

st.set_page_config(
    page_title="CryptoPulse",
    page_icon="",
    layout="wide",
    initial_sidebar_state="expanded",
)

st.title("CryptoPulse")
st.subheader("Real-Time Cryptocurrency Market Intelligence")

st.markdown("""
**CryptoPulse** correlates live trade streams from Binance with market snapshots
from CoinGecko and sentiment analysis from NewsAPI/Reddit, producing a live
dashboard that updates in real time and refreshes aggregated insights every hour.

---

### Pages

- **Live Market** -- Real-time price ticker, candlestick charts, volume anomalies
- **Sentiment** -- Sentiment heatmap, news feed, sentiment-price correlation
- **Historical** -- Multi-coin comparison, regime timeline, data quality
- **Pipeline Health** -- Airflow metrics, Kafka lag, system monitoring

---

*Navigate using the sidebar to explore each page.*
""")

# Display basic system info in sidebar
st.sidebar.success("Dashboard is running")
st.sidebar.info(
    "Data refreshes automatically. "
    "Market data: hourly. Trades: real-time. Sentiment: every 6 hours."
)
