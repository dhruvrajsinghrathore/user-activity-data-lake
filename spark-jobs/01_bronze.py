#!/usr/bin/env python3
"""
Bronze Layer: Ingest raw events from MinIO to Delta Lake.
Minimal transformation: read, validate schema, write as Delta.
"""
import logging
import sys
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, LongType

from common import get_spark, raw_events_path, bronze_path, log_stats, logger


# Expected schema for raw events
RAW_EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), nullable=True),
    StructField("user_id", StringType(), nullable=False),
    StructField("session_id", StringType(), nullable=True),
    StructField("event_type", StringType(), nullable=False),
    StructField("page", StringType(), nullable=False),
    StructField("timestamp", StringType(), nullable=False),
    StructField("country", StringType(), nullable=True),
])


def validate_bronze_df(df, expected_cols):
    """Validate Bronze DataFrame has expected columns."""
    actual_cols = set(df.columns)
    expected_set = set(expected_cols)
    
    if not expected_set.issubset(actual_cols):
        missing = expected_set - actual_cols
        raise ValueError(f"Missing required columns: {missing}")
    
    logger.info(f"Schema validation passed. Columns: {', '.join(df.columns)}")
    return df


def main() -> None:
    """Main Bronze ingestion job."""
    spark = get_spark("project2-bronze")
    
    try:
        logger.info("=== BRONZE LAYER INGESTION ===")
        input_path = raw_events_path()
        logger.info(f"Reading from: {input_path}")
        
        # Read raw events with schema
        df = spark.read \
            .schema(RAW_EVENT_SCHEMA) \
            .option("multiLine", "false") \
            .json(input_path)
        
        input_count = df.count()
        logger.info(f"Loaded {input_count} raw events")
        
        if input_count == 0:
            logger.warning("No events found in raw input!")
            return
        
        # Validate schema
        validate_bronze_df(df, ["user_id", "event_type", "page", "timestamp"])
        
        # Add ingestion metadata
        from pyspark.sql.functions import current_timestamp
        df = df.withColumn("_ingested_at", current_timestamp())
        
        # Write to Bronze as Delta
        bronze_location = bronze_path()
        logger.info(f"Writing to Bronze: {bronze_location}")
        
        df.write \
            .format("delta") \
            .mode("append") \
            .option("mergeSchema", "true") \
            .save(bronze_location)
        
        logger.info(f"✓ Successfully ingested {input_count} events to Bronze")
        
        # Verify write
        log_stats(spark, bronze_location, "Bronze")
        
    except FileNotFoundError as e:
        logger.error(f"Input file not found: {e}")
        sys.exit(1)
    except ValueError as e:
        logger.error(f"Schema validation failed: {e}")
        sys.exit(1)
    except Exception as e:
        logger.error(f"Bronze ingestion failed: {e}", exc_info=True)
        sys.exit(1)
    finally:
        spark.stop()
        logger.info("Spark session closed")


if __name__ == "__main__":
    main()