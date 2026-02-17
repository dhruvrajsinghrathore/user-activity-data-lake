#!/usr/bin/env python3
"""
Silver Layer: Data quality, deduplication, type conversion, partitioning.
"""
import logging
import sys

from pyspark.sql import functions as F
from pyspark.sql.window import Window

from common import get_spark, bronze_path, silver_path, log_stats, logger


def clean_and_dedupe(spark, bronze_df):
    """
    Clean and deduplicate Bronze data.
    
    Steps:
    1. Parse timestamps
    2. Extract date for partitioning
    3. Deduplicate by (user_id, event_id or composite key)
    4. Filter null critical fields
    """
    logger.info("Starting Silver transformation...")
    
    # Convert timestamp string to datetime (ISO format: 2026-02-15T12:34:56+00:00)
    df = bronze_df.withColumn(
        "event_ts", 
        F.to_timestamp("timestamp")  # Let Spark auto-detect ISO format
    ).withColumn(
        "event_ts_unix",
        F.unix_timestamp("event_ts")
    )
    
    # Extract date for partitioning
    df = df.withColumn("event_date", F.to_date("event_ts"))
    
    # Add ingestion timestamp
    df = df.withColumn("silver_processed_at", F.current_timestamp())
    
    # Create composite dedupe key (prioritize event_id, fallback to composite)
    df = df.withColumn(
        "dedupe_key",
        F.coalesce(
            F.col("event_id"),
            F.concat_ws("|", "user_id", "event_type", "page", F.col("timestamp"))
        )
    )
    
    before_count = df.count()
    logger.info(f"Total records before dedup: {before_count}")
    
    if before_count == 0:
        logger.warning("No records in Bronze!")
        return df
    
    # Deduplicate: keep latest event per dedupe_key
    window_spec = Window.partitionBy("dedupe_key").orderBy(F.col("event_ts").desc_nulls_last())
    
    silver = (
        df.withColumn("rn", F.row_number().over(window_spec))
        .filter(F.col("rn") == 1)
        .drop("rn", "dedupe_key")
    )
    
    # Quality filters: remove records with missing critical fields
    silver = silver \
        .filter(F.col("event_ts").isNotNull()) \
        .filter(F.col("user_id").isNotNull()) \
        .filter(F.col("event_type").isNotNull()) \
        .filter(F.col("page").isNotNull()) \
        .filter(F.col("event_date").isNotNull())
    
    after_count = silver.count()
    logger.info(f"Records after deduplication: {after_count}")
    
    if before_count > 0:
        dedup_ratio = (1 - after_count/before_count)*100
        logger.info(f"Dedupe ratio: {dedup_ratio:.2f}%")
    
    return silver


def main() -> None:
    """Main Silver transformation job."""
    spark = get_spark("project2-silver")
    
    try:
        logger.info("=== SILVER LAYER TRANSFORMATION ===")
        
        # Read Bronze
        bronze_path_str = bronze_path()
        logger.info(f"Reading from Bronze: {bronze_path_str}")
        
        bronze_df = spark.read.format("delta").load(bronze_path_str)
        bronze_count = bronze_df.count()
        
        if bronze_count == 0:
            logger.warning("Bronze table is empty!")
            return
        
        logger.info(f"Bronze table has {bronze_count} rows")
        logger.info(f"Bronze schema: {', '.join(bronze_df.columns)}")
        
        # Transform to Silver
        silver_df = clean_and_dedupe(spark, bronze_df)
        
        if silver_df.count() == 0:
            logger.error("Silver DataFrame is empty after transformation!")
            sys.exit(1)
        
        # Write to Silver
        silver_location = silver_path()
        logger.info(f"Writing to Silver: {silver_location}")
        
        silver_df.write \
            .format("delta") \
            .mode("overwrite") \
            .partitionBy("event_date") \
            .option("overwriteSchema", "true") \
            .save(silver_location)
        
        logger.info("✓ Silver layer created successfully")
        
        # Verify
        log_stats(spark, silver_location, "Silver")
        
    except Exception as e:
        logger.error(f"Silver transformation failed: {e}", exc_info=True)
        sys.exit(1)
    finally:
        spark.stop()
        logger.info("Spark session closed")


if __name__ == "__main__":
    main()
