#!/usr/bin/env python3
"""
FastAPI application for serving analytics from MongoDB.
Provides REST endpoints for DAU, top pages, and health checks.
"""
import logging
import os
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from typing import Optional, List

from fastapi import FastAPI, Query, HTTPException, status
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
from pymongo import MongoClient
from pymongo.errors import PyMongoError

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

# FastAPI app
app = FastAPI(
    title="Project2 Analytics API",
    version="1.0.0",
    description="Serves analytics aggregates from MongoDB"
)


# Response models
class HealthResponse(BaseModel):
    """Health check response."""
    status: str
    timestamp: str


class DAURecord(BaseModel):
    """Daily Active Users record."""
    event_date: str
    daily_active_users: int


class DAUResponse(BaseModel):
    """DAU query response."""
    days: int
    count: int
    data: List[DAURecord]
    timestamp: str


class PageRecord(BaseModel):
    """Top page record."""
    page: str
    events_last_7d: int
    unique_users_7d: Optional[int] = None
    days_active: Optional[int] = None


class TopPagesResponse(BaseModel):
    """Top pages query response."""
    window_days: int
    limit: int
    count: int
    data: List[PageRecord]
    timestamp: str


class AnalyticsSummary(BaseModel):
    """Full analytics summary."""
    total_dau: int
    total_events: int
    top_pages: List[PageRecord]
    last_sync: str
    timestamp: str


class ErrorResponse(BaseModel):
    """Error response."""
    error: str
    detail: str
    timestamp: str


@contextmanager
def get_mongo_client():
    """
    Context manager for MongoDB connections.
    Ensures proper connection cleanup.
    """
    mongo_uri = os.getenv(
        "MONGO_URI",
        "mongodb://admin:admin123@mongodb:27017/analytics?authSource=admin"
    )
    mongo_db_name = os.getenv("MONGO_DATABASE", "analytics")
    
    client = None
    try:
        client = MongoClient(mongo_uri, serverSelectionTimeoutMS=5000)
        # Test connection
        client.admin.command("ping")
        yield client, client[mongo_db_name]
    except PyMongoError as e:
        logger.error(f"MongoDB connection error: {e}")
        raise
    finally:
        if client:
            client.close()


@app.exception_handler(Exception)
async def general_exception_handler(request, exc):
    """Global exception handler."""
    logger.error(f"Unhandled exception: {exc}", exc_info=True)
    return JSONResponse(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        content={
            "error": "Internal Server Error",
            "detail": str(exc),
            "timestamp": datetime.now(timezone.utc).isoformat()
        }
    )


@app.get("/health", response_model=HealthResponse)
def health() -> HealthResponse:
    """Health check endpoint."""
    return HealthResponse(
        status="ok",
        timestamp=datetime.now(timezone.utc).isoformat()
    )


@app.get("/mongo-health")
def mongo_health() -> dict:
    """Check MongoDB connectivity."""
    try:
        with get_mongo_client() as (client, db):
            client.admin.command("ping")
            return {
                "status": "ok",
                "database": db.name,
                "timestamp": datetime.now(timezone.utc).isoformat()
            }
    except PyMongoError as e:
        logger.error(f"MongoDB health check failed: {e}")
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"MongoDB unavailable: {e}"
        )


@app.get("/dau", response_model=DAUResponse)
def get_dau(days: int = Query(default=7, ge=1, le=365)) -> DAUResponse:
    """
    Get Daily Active Users for the last N days.
    
    Args:
        days: Number of days to retrieve (default 7, max 365)
        
    Returns:
        DAUResponse with daily active users for each day
    """
    try:
        with get_mongo_client() as (client, db):
            collection = db.daily_active_users
            
            # Get the last N days of data
            records = list(collection.find().sort("event_date", -1).limit(days))
            
            dau_records = [
                DAURecord(
                    event_date=rec.get("event_date", ""),
                    daily_active_users=rec.get("daily_active_users", 0)
                )
                for rec in records
            ]
            
            return DAUResponse(
                days=days,
                count=len(dau_records),
                data=dau_records,
                timestamp=datetime.now(timezone.utc).isoformat()
            )
    except PyMongoError as e:
        logger.error(f"DAU query failed: {e}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to retrieve DAU data: {e}"
        )


@app.get("/top-pages", response_model=TopPagesResponse)
def get_top_pages(
    limit: int = Query(default=10, ge=1, le=100),
    window_days: int = Query(default=7, ge=1, le=365)
) -> TopPagesResponse:
    """
    Get top pages by event count in the last N days.
    
    Args:
        limit: Number of top pages to return (default 10, max 100)
        window_days: Time window in days (default 7)
        
    Returns:
        TopPagesResponse with top pages
    """
    try:
        with get_mongo_client() as (client, db):
            collection = db.top_pages_last_7d
            
            # Get top pages, limit to requested amount
            records = list(collection.find().limit(limit))
            
            page_records = [
                PageRecord(
                    page=rec.get("page", ""),
                    events_last_7d=rec.get("events_last_7d", 0),
                    unique_users_7d=rec.get("unique_users_7d"),
                    days_active=rec.get("days_active")
                )
                for rec in records
            ]
            
            return TopPagesResponse(
                window_days=window_days,
                limit=limit,
                count=len(page_records),
                data=page_records,
                timestamp=datetime.now(timezone.utc).isoformat()
            )
    except PyMongoError as e:
        logger.error(f"Top pages query failed: {e}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to retrieve top pages: {e}"
        )


@app.get("/analytics-summary")
def get_analytics_summary() -> AnalyticsSummary:
    """
    Get full analytics summary (DAU aggregate + top pages).
    
    Returns:
        AnalyticsSummary with aggregates and top pages
    """
    try:
        with get_mongo_client() as (client, db):
            # Get DAU total
            dau_records = list(db.daily_active_users.find())
            total_dau = sum(rec.get("daily_active_users", 0) for rec in dau_records)
            
            # Get event totals
            events_records = list(db.events_by_page_daily.find())
            total_events = sum(rec.get("events_count", 0) for rec in events_records)
            
            # Get top pages
            top_pages_records = list(db.top_pages_last_7d.find().limit(10))
            top_pages = [
                PageRecord(
                    page=rec.get("page", ""),
                    events_last_7d=rec.get("events_last_7d", 0),
                    unique_users_7d=rec.get("unique_users_7d"),
                    days_active=rec.get("days_active")
                )
                for rec in top_pages_records
            ]
            
            # Get last sync timestamp from any collection
            last_sync = "unknown"
            if dau_records:
                last_sync = dau_records[0].get("synced_at", "unknown")
            
            return AnalyticsSummary(
                total_dau=total_dau,
                total_events=total_events,
                top_pages=top_pages,
                last_sync=last_sync,
                timestamp=datetime.now(timezone.utc).isoformat()
            )
    except PyMongoError as e:
        logger.error(f"Analytics summary query failed: {e}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to retrieve analytics summary: {e}"
        )


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
