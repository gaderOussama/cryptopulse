"""
Pydantic response models for the FastAPI endpoints.
"""

from __future__ import annotations

from datetime import datetime
from typing import Optional

from pydantic import BaseModel, ConfigDict


class PriceRecord(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    coin_id: str
    timestamp: datetime
    price_usd: float
    market_cap: Optional[float] = None
    total_volume: Optional[float] = None
    price_change_24h_pct: Optional[float] = None


class TradeCandle(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    pair: str
    window_start: datetime
    open_price: float
    high_price: float
    low_price: float
    close_price: float
    volume: float
    vwap: Optional[float] = None
    trade_count: int


class SentimentRecord(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    coin_id: str
    window_start: datetime
    avg_sentiment: float
    article_count: int
    google_news_count: int
    dominant_source: Optional[str] = None


class AlertRecord(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    pair: str
    detected_at: datetime
    window_start: datetime
    volume: float
    mean_volume: float
    deviation_pct: float
    nearest_news_event: Optional[str] = None


class HealthResponse(BaseModel):
    status: str
    version: str = "1.0.0"
