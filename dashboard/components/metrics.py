"""
KPI card and metric display components for Streamlit.
"""

from __future__ import annotations

import streamlit as st
import pandas as pd


def price_ticker(df: pd.DataFrame, top_n: int = 10) -> None:
    """
    Display a horizontal price ticker for top N coins.

    Shows: symbol, price, 1h change, 24h change, regime badge.
    """
    if df.empty:
        st.info("No market data available yet. Waiting for data...")
        return

    top_coins = df.head(top_n)
    cols = st.columns(min(5, len(top_coins)))

    for i, (_, row) in enumerate(top_coins.iterrows()):
        col = cols[i % len(cols)]
        with col:
            symbol = row.get("symbol", "???")
            price = row.get("current_price")
            change_1h = row.get("price_change_1h")
            change_24h = row.get("price_change_24h")

            price_str = f"${price:,.2f}" if price and price < 1000 else f"${price:,.0f}" if price else "N/A"

            delta_1h = f"{change_1h:+.2f}%" if change_1h is not None else None

            st.metric(
                label=symbol,
                value=price_str,
                delta=delta_1h,
            )


def regime_badge(regime: str | None) -> str:
    """Return a colored badge string for the market regime."""
    colors = {
        "Bull": "green",
        "Bear": "red",
        "Volatile Bull": "orange",
        "Volatile Bear": "red",
        "Sideways": "gray",
    }
    if regime is None:
        return ":gray[Unknown]"
    color = colors.get(regime, "gray")
    return f":{color}[{regime}]"


def data_freshness_card(metrics: dict) -> None:
    """Display data freshness metrics in a grid."""
    col1, col2, col3 = st.columns(3)

    with col1:
        latest = metrics.get("market_latest")
        total = metrics.get("market_total_rows", 0)
        st.metric("Market Data", f"{total:,} rows")
        if latest:
            st.caption(f"Latest: {latest}")

    with col2:
        latest = metrics.get("trades_latest")
        total = metrics.get("trades_total_rows", 0)
        st.metric("Trade Candles", f"{total:,} rows")
        if latest:
            st.caption(f"Latest: {latest}")

    with col3:
        latest = metrics.get("sentiment_latest")
        total = metrics.get("sentiment_total_rows", 0)
        st.metric("Sentiment", f"{total:,} rows")
        if latest:
            st.caption(f"Latest: {latest}")
