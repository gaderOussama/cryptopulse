"""
Plotly chart builder components for the Streamlit dashboard.
"""

from __future__ import annotations

from typing import Any

import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots


def candlestick_chart(
    df: pd.DataFrame,
    anomalies: pd.DataFrame | None = None,
    title: str = "1-Minute Candlestick Chart",
) -> go.Figure:
    """
    Build a candlestick chart with optional volume anomaly markers.

    Args:
        df: DataFrame with columns: window_start, open_price, high_price,
            low_price, close_price, volume.
        anomalies: DataFrame with columns: window_start, volume, deviation_pct.
        title: Chart title.
    """
    fig = make_subplots(
        rows=2, cols=1,
        shared_xaxes=True,
        vertical_spacing=0.03,
        row_heights=[0.7, 0.3],
        subplot_titles=[title, "Volume"],
    )

    # Candlestick
    fig.add_trace(
        go.Candlestick(
            x=df["window_start"],
            open=df["open_price"],
            high=df["high_price"],
            low=df["low_price"],
            close=df["close_price"],
            name="OHLCV",
            increasing_line_color="#26a69a",
            decreasing_line_color="#ef5350",
        ),
        row=1, col=1,
    )

    # Volume bars
    colors = [
        "#26a69a" if row["close_price"] >= row["open_price"] else "#ef5350"
        for _, row in df.iterrows()
    ]
    fig.add_trace(
        go.Bar(
            x=df["window_start"],
            y=df["volume"],
            marker_color=colors,
            name="Volume",
            opacity=0.7,
        ),
        row=2, col=1,
    )

    # Volume anomaly markers
    if anomalies is not None and not anomalies.empty:
        fig.add_trace(
            go.Scatter(
                x=anomalies["window_start"],
                y=anomalies["volume"],
                mode="markers",
                marker=dict(
                    symbol="triangle-up",
                    size=12,
                    color="red",
                    line=dict(width=1, color="darkred"),
                ),
                name="Volume Anomaly",
                text=[
                    f"Deviation: {d:.1f}%"
                    for d in anomalies.get("deviation_pct", [0] * len(anomalies))
                ],
                hovertemplate="%{text}<extra></extra>",
            ),
            row=2, col=1,
        )

    fig.update_layout(
        height=600,
        xaxis_rangeslider_visible=False,
        template="plotly_dark",
        margin=dict(l=50, r=50, t=50, b=30),
        showlegend=False,
    )

    return fig


def sentiment_heatmap(df: pd.DataFrame) -> go.Figure:
    """
    Build a sentiment heatmap (coins x time windows).

    Args:
        df: DataFrame with columns: coin_id, window_start, avg_sentiment.
    """
    if df.empty:
        fig = go.Figure()
        fig.add_annotation(text="No sentiment data available", showarrow=False)
        return fig

    pivot = df.pivot_table(
        values="avg_sentiment",
        index="coin_id",
        columns="window_start",
        aggfunc="mean",
    )

    fig = go.Figure(
        data=go.Heatmap(
            z=pivot.values,
            x=pivot.columns,
            y=pivot.index,
            colorscale=[[0, "#ef5350"], [0.5, "#ffeb3b"], [1, "#26a69a"]],
            zmin=-1,
            zmax=1,
            colorbar_title="Sentiment",
        )
    )

    fig.update_layout(
        title="Sentiment Heatmap",
        height=400,
        template="plotly_dark",
        xaxis_title="Time",
        yaxis_title="Coin",
    )

    return fig


def price_sentiment_overlay(
    price_df: pd.DataFrame,
    sentiment_df: pd.DataFrame,
    coin_id: str,
) -> go.Figure:
    """
    Dual Y-axis chart: price vs sentiment over time.
    """
    fig = make_subplots(specs=[[{"secondary_y": True}]])

    if not price_df.empty:
        fig.add_trace(
            go.Scatter(
                x=price_df["timestamp"],
                y=price_df["price_usd"],
                name="Price (USD)",
                line=dict(color="#2196f3", width=2),
            ),
            secondary_y=False,
        )

    if not sentiment_df.empty:
        fig.add_trace(
            go.Scatter(
                x=sentiment_df["window_start"],
                y=sentiment_df["avg_sentiment"],
                name="Sentiment",
                line=dict(color="#ff9800", width=2, dash="dot"),
                fill="tozeroy",
                fillcolor="rgba(255, 152, 0, 0.1)",
            ),
            secondary_y=True,
        )

    fig.update_layout(
        title=f"Price vs Sentiment: {coin_id.title()}",
        height=400,
        template="plotly_dark",
    )
    fig.update_yaxes(title_text="Price (USD)", secondary_y=False)
    fig.update_yaxes(title_text="Sentiment Score", range=[-1, 1], secondary_y=True)

    return fig


def multi_coin_comparison(df: pd.DataFrame) -> go.Figure:
    """
    Normalized price comparison chart for multiple coins.
    """
    fig = go.Figure()

    if df.empty:
        fig.add_annotation(text="No price data available", showarrow=False)
        return fig

    for coin_id in df["coin_id"].unique():
        coin_df = df[df["coin_id"] == coin_id].sort_values("timestamp")
        if coin_df.empty:
            continue

        # Normalize to first value = 100
        first_price = coin_df["price_usd"].iloc[0]
        if first_price == 0:
            continue
        normalized = coin_df["price_usd"] / first_price * 100

        fig.add_trace(
            go.Scatter(
                x=coin_df["timestamp"],
                y=normalized,
                name=coin_id.title(),
                mode="lines",
            )
        )

    fig.update_layout(
        title="Normalized Price Comparison (Base = 100)",
        yaxis_title="Normalized Price",
        height=500,
        template="plotly_dark",
    )

    return fig


def regime_timeline(df: pd.DataFrame) -> go.Figure:
    """
    Stacked bar chart showing market regime over time.
    """
    if df.empty:
        fig = go.Figure()
        fig.add_annotation(text="No regime data available", showarrow=False)
        return fig

    regime_colors = {
        "Bull": "#26a69a",
        "Bear": "#ef5350",
        "Volatile Bull": "#66bb6a",
        "Volatile Bear": "#ff7043",
        "Sideways": "#78909c",
    }

    fig = go.Figure()

    for regime, color in regime_colors.items():
        regime_df = df[df["regime"] == regime]
        if regime_df.empty:
            continue
        counts = regime_df.groupby(
            regime_df["timestamp"].dt.date
        ).size().reset_index(name="count")
        fig.add_trace(
            go.Bar(
                x=counts["timestamp"],
                y=counts["count"],
                name=regime,
                marker_color=color,
            )
        )

    fig.update_layout(
        barmode="stack",
        title="Market Regime Timeline",
        yaxis_title="Coin-Hours",
        height=400,
        template="plotly_dark",
    )

    return fig
