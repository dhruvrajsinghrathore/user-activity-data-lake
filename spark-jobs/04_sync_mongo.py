#!/usr/bin/env python3
"""
Sync Gold Delta tables to MongoDB for API serving.
Implements upsert logic for incremental updates.
"""
import logging
import os
import sys
from datetime import datetime, date, timezone
from typing import List, Dict, Any

from pymongo import MongoClient, UpdateOne, InsertOne
from pymongo.errors import PyMongoError

from common import get_spark, gold_dau_path, gold_events_by_page_path, gold_top_pages_path, logger


class MongoSyncError(Exception):
    """Raised when MongoDB sync fails."""
    pass


def get_mongo_client(mongo_uri: str):
    """
    Create MongoDB client with connection pooling.
    
    Args:
        mongo_uri: MongoDB connection URI
        
    Returns:
        MongoClient instance
        
    Raises:
        MongoSyncError: If connection fails
    """
    try:
        client = MongoClient(
            mongo_uri,
            serverSelectionTimeoutMS=10000,
            connectTimeoutMS=10000,
        )
        # Test connection
        client.admin.command("ping")
        logger.info("✓ Connected to MongoDB")
        return client
    except PyMongoError as e:
        raise MongoSyncError(f"MongoDB connection failed: {e}")


def to_mongo_docs(rows, static_fields: Dict[str, Any] = None) -> List[Dict]:
    """
    Convert Spark rows to MongoDB documents.
    
    Args:
        rows: List of Spark Row objects
        static_fields: Additional fields to add to each doc
        
    Returns:
        List of MongoDB-compatible dictionaries
    """
    static_fields = static_fields or {}
    docs = []
    
    for row in rows:
        doc = row.asDict(recursive=True)
        doc.update(static_fields)

        # Normalize date/datetime objects to ISO strings (MongoDB's BSON
        # accepts datetime.datetime but not datetime.date). This avoids
        # "cannot encode object: datetime.date" errors.
        for k, v in list(doc.items()):
            if isinstance(v, datetime):
                doc[k] = v.astimezone(timezone.utc).isoformat()
            elif isinstance(v, date) and not isinstance(v, datetime):
                doc[k] = v.isoformat()

        doc["synced_at"] = datetime.now(timezone.utc).isoformat()
        docs.append(doc)
    
    return docs


def sync_dau_to_mongo(spark, mongo_db):
    """
    Sync Daily Active Users to MongoDB with upsert logic.
    
    Upsert by event_date to handle reruns gracefully.
    """
    logger.info("Syncing Daily Active Users...")
    
    try:
        dau_df = spark.read.format("delta").load(gold_dau_path())
        dau_rows = dau_df.collect()
        
        if not dau_rows:
            logger.warning("No DAU data to sync")
            return
        
        dau_docs = to_mongo_docs(dau_rows)
        
        # Upsert operations
        ops = [
            UpdateOne(
                {"event_date": doc.get("event_date")},
                {"$set": doc},
                upsert=True
            )
            for doc in dau_docs
        ]
        
        collection = mongo_db.daily_active_users
        result = collection.bulk_write(ops, ordered=False)
        
        logger.info(
            f"✓ DAU synced: {result.upserted_count} new, "
            f"{result.modified_count} updated"
        )
        
    except Exception as e:
        raise MongoSyncError(f"DAU sync failed: {e}")


def sync_events_by_page_to_mongo(spark, mongo_db):
    """Sync Events by Page to MongoDB (full refresh)."""
    logger.info("Syncing Events by Page...")
    
    try:
        events_df = spark.read.format("delta").load(gold_events_by_page_path())
        events_rows = events_df.collect()
        
        if not events_rows:
            logger.warning("No events by page data to sync")
            return
        
        events_docs = to_mongo_docs(events_rows)
        
        collection = mongo_db.events_by_page_daily
        collection.delete_many({})  # Clear for fresh load
        
        if events_docs:
            result = collection.insert_many(events_docs)
            logger.info(f"✓ Events by page synced: {len(result.inserted_ids)} rows")
        
    except Exception as e:
        raise MongoSyncError(f"Events by page sync failed: {e}")


def sync_top_pages_to_mongo(spark, mongo_db):
    """Sync Top Pages to MongoDB (full refresh)."""
    logger.info("Syncing Top Pages (last 7d)...")
    
    try:
        pages_df = spark.read.format("delta").load(gold_top_pages_path())
        pages_rows = pages_df.collect()
        
        if not pages_rows:
            logger.warning("No top pages data to sync")
            return
        
        pages_docs = to_mongo_docs(pages_rows)
        
        collection = mongo_db.top_pages_last_7d
        collection.delete_many({})  # Clear for fresh load
        
        if pages_docs:
            result = collection.insert_many(pages_docs)
            logger.info(f"✓ Top pages synced: {len(result.inserted_ids)} pages")
        
    except Exception as e:
        raise MongoSyncError(f"Top pages sync failed: {e}")


def main() -> None:
    """Main MongoDB sync job."""
    spark = get_spark("project2-sync-mongo")
    
    try:
        logger.info("=== SYNC GOLD TABLES TO MONGODB ===")
        
        # Connect to MongoDB (use env so K8s/kind can inject host.docker.internal)
        mongo_uri = os.environ.get(
            "MONGO_URI",
            "mongodb://admin:admin123@mongodb:27017/analytics?authSource=admin",
        )
        mongo_db_name = os.environ.get("MONGO_DATABASE", "analytics")
        
        client = get_mongo_client(mongo_uri)
        db = client[mongo_db_name]
        
        logger.info(f"Connected to MongoDB database: {mongo_db_name}")
        
        # Sync all Gold tables
        sync_dau_to_mongo(spark, db)
        sync_events_by_page_to_mongo(spark, db)
        sync_top_pages_to_mongo(spark, db)
        
        logger.info("✓ All Gold tables synced to MongoDB successfully!")
        
        client.close()
        logger.info("MongoDB connection closed")
        
    except MongoSyncError as e:
        logger.error(f"MongoDB sync error: {e}")
        sys.exit(1)
    except Exception as e:
        logger.error(f"Unexpected error in MongoDB sync: {e}", exc_info=True)
        sys.exit(1)
    finally:
        spark.stop()
        logger.info("Spark session closed")


if __name__ == "__main__":
    main()