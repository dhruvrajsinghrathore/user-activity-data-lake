#!/usr/bin/env python3
"""
Gold Layer: Business aggregations for analytics.
- daily_active_users: Distinct users per day
- events_by_page_daily: Events grouped by page per day
- top_pages_last_7d: Top pages in recent 7-day window
"""
import logging
import sys

from pyspark.sql import functions as F

from common import (
    get_spark, silver_path, gold_base_path,
    gold_dau_path, gold_events_by_page_path, gold_top_pages_path,
    log_stats, logger
)


def compute_dau(spark, silver_df):
    """Compute Daily Active Users."""
    logger.info("Computing Daily Active Users...")
    
    dau = silver_df.groupBy("event_date") \
        .agg(F.countDistinct("user_id").alias("daily_active_users")) \
        .orderBy("event_date")
    
    count = dau.count()
    logger.info(f"✓ DAU computed: {count} days")
    return dau


def compute_events_by_page_daily(spark, silver_df):
    """Compute events aggregated by page per day."""
    logger.info("Computing Events by Page (daily)...")
    
    events_by_page = silver_df.groupBy("event_date", "page") \
        .agg(
            F.count("*").alias("event_count"),
            F.countDistinct("user_id").alias("unique_users")
        ) \
        .orderBy(F.col("event_date").desc(), F.col("event_count").desc())
    
    count = events_by_page.count()
    logger.info(f"✓ Events by page computed: {count} rows")
    return events_by_page


def compute_top_pages_7d(spark, silver_df):
    """Compute top pages in last 7 days."""
    logger.info("Computing Top Pages (last 7 days)...")
    
    # Get max date
    max_date = silver_df.agg(F.max("event_date").alias("max_date")) \
        .collect()[0]["max_date"]
    
    if max_date is None:
        logger.warning("No data available for top pages computation")
        return None
    
    logger.info(f"Computing top pages from {max_date} back 7 days")
    
    # Filter last 7 days and aggregate
    top_pages = silver_df \
        .filter(F.col("event_date") >= F.date_sub(F.lit(max_date), 6)) \
        .groupBy("page") \
        .agg(
            F.count("*").alias("events_last_7d"),
            F.countDistinct("user_id").alias("unique_users_7d"),
            F.countDistinct("event_date").alias("days_active")
        ) \
        .orderBy(F.col("events_last_7d").desc())
    
    count = top_pages.count()
    logger.info(f"✓ Top pages computed: {count} pages")
    return top_pages


def main() -> None:
    """Main Gold aggregation job."""
    spark = get_spark("project2-gold")
    
    try:
        logger.info("=== GOLD LAYER AGGREGATION ===")
        
        # Read Silver
        silver_location = silver_path()
        logger.info(f"Reading from Silver: {silver_location}")
        
        silver_df = spark.read.format("delta").load(silver_location)
        silver_count = silver_df.count()
        
        if silver_count == 0:
            logger.warning("Silver table is empty!")
            return
        
        logger.info(f"Silver table has {silver_count} rows")
        
        # Compute aggregations
        dau_df = compute_dau(spark, silver_df)
        events_by_page_df = compute_events_by_page_daily(spark, silver_df)
        top_pages_df = compute_top_pages_7d(spark, silver_df)
        
        # Write DAU
        dau_location = gold_dau_path()
        logger.info(f"Writing DAU to: {dau_location}")
        dau_df.write.format("delta").mode("overwrite").save(dau_location)
        log_stats(spark, dau_location, "Gold-DAU")
        
        # Write Events by Page
        events_location = gold_events_by_page_path()
        logger.info(f"Writing Events by Page to: {events_location}")
        events_by_page_df.write.format("delta").mode("overwrite").save(events_location)
        log_stats(spark, events_location, "Gold-Events by Page")
        
        # Write Top Pages
        if top_pages_df is not None:
            top_pages_location = gold_top_pages_path()
            logger.info(f"Writing Top Pages to: {top_pages_location}")
            top_pages_df.write.format("delta").mode("overwrite").save(top_pages_location)
            log_stats(spark, top_pages_location, "Gold-Top Pages")
        
        logger.info("✓ All Gold tables created successfully!")
        
    except Exception as e:
        logger.error(f"Gold aggregation failed: {e}", exc_info=True)
        sys.exit(1)
    finally:
        spark.stop()
        logger.info("Spark session closed")


if __name__ == "__main__":
    main()