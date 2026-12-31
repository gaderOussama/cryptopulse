"""
Page 2: Sentiment Analysis

- Sentiment heatmap (coins x time windows)
- News feed with sentiment color coding
- Sentiment vs Price overlay chart
- Correlation leaderboard
"""

import streamlit as st
from streamlit_autorefresh import st_autorefresh
import os

st.set_page_config(page_title="Sentiment - CryptoPulse", layout="wide")
st.title("Sentiment Analysis")

refresh_ms = int(os.environ.get("DASHBOARD_REFRESH_INTERVAL_MS", "30000"))
st_autorefresh(interval=refresh_ms, key="sentiment_refresh")

from components.data_loader import (
    get_sentiment_data,
    get_sentiment_correlations,
    get_price_history,
)
from components.charts import sentiment_heatmap, price_sentiment_overlay


@st.cache_data(ttl=30)
def load_sentiment(coin_id=None, days=7):
    return get_sentiment_data(coin_id, days)


@st.cache_data(ttl=60)
def load_correlations():
    return get_sentiment_correlations()


@st.cache_data(ttl=30)
def load_prices(coin_ids, days=7):
    return get_price_history(coin_ids, days)


# --- Sentiment Heatmap ---
st.subheader("Sentiment Heatmap")
all_sentiment = load_sentiment(days=7)
if not all_sentiment.empty:
    fig = sentiment_heatmap(all_sentiment)
    st.plotly_chart(fig, use_container_width=True)
else:
    st.info("No sentiment data available. Waiting for sentiment pipeline...")

# --- Coin Selector for Detail View ---
st.divider()
coins = ["bitcoin", "ethereum", "solana", "binancecoin", "ripple",
         "cardano", "dogecoin", "avalanche-2", "polkadot", "chainlink"]
selected_coin = st.selectbox("Select Coin for Detail", coins, index=0)

col1, col2 = st.columns(2)

with col1:
    # Sentiment vs Price Overlay
    st.subheader(f"Price vs Sentiment: {selected_coin.title()}")
    coin_sentiment = load_sentiment(selected_coin, 7)
    coin_prices = load_prices([selected_coin], 7)

    if not coin_prices.empty or not coin_sentiment.empty:
        fig = price_sentiment_overlay(coin_prices, coin_sentiment, selected_coin)
        st.plotly_chart(fig, use_container_width=True)
    else:
        st.info("Insufficient data for overlay chart")

with col2:
    # Recent sentiment entries
    st.subheader("Recent Sentiment Scores")
    if not coin_sentiment.empty:
        display_df = coin_sentiment[["window_start", "avg_sentiment", "article_count", "google_news_count"]].tail(10)
        st.dataframe(display_df, use_container_width=True, hide_index=True)
    else:
        st.info("No sentiment data for this coin")

# --- Correlation Leaderboard ---
st.divider()
st.subheader("Sentiment-Price Correlation Leaderboard")
st.caption("Coins ranked by absolute correlation between sentiment and price movement (7-day rolling)")

corr_df = load_correlations()
if not corr_df.empty:
    st.dataframe(
        corr_df[["symbol", "name", "correlation_7d", "is_sentiment_driven",
                 "sentiment_lead_6h", "sentiment_lead_12h", "sentiment_lead_24h"]],
        use_container_width=True,
        hide_index=True,
    )
else:
    st.info("Correlation data not yet computed. Run dbt sentiment marts first.")
