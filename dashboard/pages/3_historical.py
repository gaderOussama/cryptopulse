"""
Page 3: Historical Analytics

- Multi-coin normalized price comparison
- Volume distribution histograms
- Market regime timeline
- Data quality metrics
"""

import streamlit as st

st.set_page_config(page_title="Historical - CryptoPulse", layout="wide")
st.title("Historical Analytics")

from components.data_loader import (
    get_price_history,
    get_market_regime_history,
    get_data_quality_metrics,
)
from components.charts import multi_coin_comparison, regime_timeline
from components.metrics import data_freshness_card


@st.cache_data(ttl=60)
def load_prices(coin_ids, days):
    return get_price_history(coin_ids, days)


@st.cache_data(ttl=60)
def load_regime(days):
    return get_market_regime_history(days)


@st.cache_data(ttl=30)
def load_quality():
    return get_data_quality_metrics()


# --- Coin Selection ---
all_coins = ["bitcoin", "ethereum", "solana", "binancecoin", "ripple",
             "cardano", "dogecoin", "avalanche-2", "polkadot", "chainlink"]

selected_coins = st.multiselect(
    "Select coins to compare",
    all_coins,
    default=["bitcoin", "ethereum", "solana"],
)

days = st.slider("History (days)", 1, 30, 7)

# --- Price Comparison ---
st.subheader("Normalized Price Comparison")
if selected_coins:
    price_df = load_prices(selected_coins, days)
    if not price_df.empty:
        fig = multi_coin_comparison(price_df)
        st.plotly_chart(fig, use_container_width=True)
    else:
        st.info("No historical price data available yet")
else:
    st.info("Select at least one coin to compare")

# --- Market Regime Timeline ---
st.divider()
st.subheader("Market Regime Timeline")
regime_df = load_regime(days)
if not regime_df.empty:
    fig = regime_timeline(regime_df)
    st.plotly_chart(fig, use_container_width=True)
else:
    st.info("No regime data available. Run dbt models first.")

# --- Data Quality Metrics ---
st.divider()
st.subheader("Data Quality & Freshness")
try:
    metrics = load_quality()
    data_freshness_card(metrics)
except Exception as e:
    st.error(f"Could not load data quality metrics: {e}")
