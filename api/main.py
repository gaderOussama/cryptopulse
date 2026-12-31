"""
CryptoPulse API — FastAPI Entry Point

Provides REST endpoints for prices, sentiment, and alerts.
Auto-documented via Swagger at /docs.
"""

from __future__ import annotations

import os

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from api.routers import prices, sentiment, alerts
from api.schemas import HealthResponse

app = FastAPI(
    title="CryptoPulse API",
    description="Real-Time Cryptocurrency Market Intelligence API",
    version="1.0.0",
    docs_url="/docs",
    redoc_url="/redoc",
)

# CORS middleware for dashboard access
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Include routers
app.include_router(prices.router, prefix="/api/v1", tags=["Prices"])
app.include_router(sentiment.router, prefix="/api/v1", tags=["Sentiment"])
app.include_router(alerts.router, prefix="/api/v1", tags=["Alerts"])


@app.get("/health", response_model=HealthResponse)
async def health_check() -> HealthResponse:
    return HealthResponse(status="healthy")


@app.get("/metrics")
async def metrics() -> str:
    """Prometheus-compatible metrics endpoint."""
    # Basic metrics; in production, use prometheus_client library
    return (
        "# HELP api_up API is up\n"
        "# TYPE api_up gauge\n"
        "api_up 1\n"
    )
