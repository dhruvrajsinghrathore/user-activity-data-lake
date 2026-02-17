"""
Common utilities for Spark jobs: session creation, path helpers, logging.
"""
import logging
import os
import sys
from typing import Optional

from pyspark.sql import SparkSession


# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)


class ConfigError(Exception):
    """Raised when required configuration is missing."""
    pass


def env(name: str, default: Optional[str] = None) -> str:
    """
    Get environment variable with optional default.
    
    Args:
        name: Environment variable name
        default: Default value if not set
        
    Returns:
        Environment variable value
        
    Raises:
        ConfigError: If variable not found and no default provided
    """
    value = os.getenv(name, default)
    if value is None:
        raise ConfigError(f"Missing required environment variable: {name}")
    return value


def get_spark(app_name: str) -> SparkSession:
    """
    Create Spark session with Delta Lake and S3 (MinIO) support.
    
    Args:
        app_name: Name of the Spark application
        
    Returns:
        Configured SparkSession
        
    Raises:
        ConfigError: If required S3/Spark config is missing
    """
    try:
        endpoint = env("S3_ENDPOINT", "http://minio:9000")
        access_key = env("AWS_ACCESS_KEY_ID", "minioadmin")
        secret_key = env("AWS_SECRET_ACCESS_KEY", "minioadmin")
        timezone = env("EVENT_TIMEZONE", "UTC")
        
        logger.info(f"Creating Spark session: {app_name}")
        logger.info(f"S3 endpoint: {endpoint}")
        
        builder = (
            SparkSession.builder
            .appName(app_name)
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .config("spark.hadoop.fs.s3a.access.key", access_key)
            .config("spark.hadoop.fs.s3a.secret.key", secret_key)
            .config("spark.hadoop.fs.s3a.endpoint", endpoint)
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
            .config("spark.sql.session.timeZone", timezone)
            .config("spark.sql.adaptive.enabled", "true")
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        )
        
        master = os.getenv("SPARK_MASTER")
        if master:
            logger.info(f"Using master: {master}")
            builder = builder.master(master)
        
        spark = builder.getOrCreate()
        logger.info("Spark session created successfully")
        return spark
        
    except Exception as e:
        logger.error(f"Failed to create Spark session: {e}")
        raise


def bronze_path() -> str:
    """Get Bronze layer Delta table path."""
    lake_bucket = env("S3_LAKE_BUCKET", "lake")
    return f"s3a://{lake_bucket}/bronze/events"


def silver_path() -> str:
    """Get Silver layer Delta table path."""
    lake_bucket = env("S3_LAKE_BUCKET", "lake")
    return f"s3a://{lake_bucket}/silver/events"


def gold_base_path() -> str:
    """Get Gold layer base path."""
    lake_bucket = env("S3_LAKE_BUCKET", "lake")
    return f"s3a://{lake_bucket}/gold"


def raw_events_path() -> str:
    """Get raw events input path."""
    raw_bucket = env("S3_RAW_BUCKET", "raw")
    return f"s3a://{raw_bucket}/events/*.json"


def gold_dau_path() -> str:
    """Get Daily Active Users Gold table path."""
    return f"{gold_base_path()}/daily_active_users"


def gold_events_by_page_path() -> str:
    """Get Events by Page Gold table path."""
    return f"{gold_base_path()}/events_by_page_daily"


def gold_top_pages_path() -> str:
    """Get Top Pages (7d) Gold table path."""
    return f"{gold_base_path()}/top_pages_last_7d"


def log_stats(spark, table_path: str, layer_name: str) -> None:
    """
    Log statistics about a Delta table.
    
    Args:
        spark: SparkSession
        table_path: Path to Delta table
        layer_name: Name of the layer (for logging)
    """
    try:
        df = spark.read.format("delta").load(table_path)
        row_count = df.count()
        logger.info(f"{layer_name} table: {row_count} rows, columns: {', '.join(df.columns)}")
    except Exception as e:
        logger.warning(f"Could not log stats for {layer_name}: {e}")