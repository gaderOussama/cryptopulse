"""
Page 1: Live Market Overview

- Real-time price ticker (top 10 coins, auto-refresh)
- 1-minute candlestick chart for selected pair
- Volume anomaly alerts
- Market regime badge
"""

import streamlit as st
from streamlit_autorefresh import st_autorefresh
import os

st.set_page_config(page_title="Live Market - CryptoPulse", layout="wide")
st.title("Live Market Overview")

# Auto-refresh
refresh_ms = int(os.environ.get("DASHBOARD_REFRESH_INTERVAL_MS", "10000"))
st_autorefresh(interval=refresh_ms, key="live_market_refresh")

# Import data loaders (cached with TTL)
from components.data_loader import (
    get_dashboard_snapshot,
    get_candlestick_data,
    get_volume_anomalies,
)
from components.charts import candlestick_chart
from components.metrics import price_ticker, regime_badge


@st.cache_data(ttl=10)
def load_snapshot():
    return get_dashboard_snapshot()


@st.cache_data(ttl=10)
def load_candles(pair, minutes):
    return get_candlestick_data(pair, minutes)


@st.cache_data(ttl=10)
def load_anomalies(pair):
    return get_volume_anomalies(pair)


# --- Price Ticker ---
st.subheader("Price Ticker")
snapshot_df = load_snapshot()
price_ticker(snapshot_df, top_n=10)

# --- Pair Selector ---
st.divider()
pairs = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT",
         "ADAUSDT", "DOGEUSDT", "AVAXUSDT", "DOTUSDT", "LINKUSDT"]
selected_pair = st.selectbox("Select Trading Pair", pairs, index=0)

# --- Candlestick Chart ---
col1, col2 = st.columns([3, 1])

with col1:
    candle_df = load_candles(selected_pair, 60)
    anomaly_df = load_anomalies(selected_pair)

    if not candle_df.empty:
        fig = candlestick_chart(
            candle_df,
            anomalies=anomaly_df if not anomaly_df.empty else None,
            title=f"{selected_pair} - 1-Minute Chart",
        )
        st.plotly_chart(fig, use_container_width=True)
    else:
        st.info(f"No trade data yet for {selected_pair}. Streaming may not be active.")

with col2:
    st.subheader("Market Regime")
    if not snapshot_df.empty:
        # Find the regime for the selected pair's coin
        pair_to_coin = {
            "BTCUSDT": "bitcoin", "ETHUSDT": "ethereum", "SOLUSDT": "solana",
            "BNBUSDT": "binancecoin", "XRPUSDT": "ripple", "ADAUSDT": "cardano",
            "DOGEUSDT": "dogecoin", "AVAXUSDT": "avalanche-2",
            "DOTUSDT": "polkadot", "LINKUSDT": "chainlink",
        }
        coin_id = pair_to_coin.get(selected_pair, "")
        coin_row = snapshot_df[snapshot_df["coin_id"] == coin_id]
        if not coin_row.empty:
            regime = coin_row.iloc[0].get("regime", "Unknown")
            st.markdown(f"### {regime_badge(regime)}")
            anomaly_count = coin_row.iloc[0].get("anomaly_count_1h", 0)
            if anomaly_count > 0:
                st.warning(f"{anomaly_count} volume anomalies in the last hour")
        else:
            st.info("No regime data")

    # Recent anomalies table
    st.subheader("Recent Anomalies")
    if not anomaly_df.empty:
        st.dataframe(
            anomaly_df[["detected_at", "deviation_pct", "nearest_news_event"]].head(5),
            use_container_width=True,
            hide_index=True,
        )
    else:
        st.info("No anomalies detected")
