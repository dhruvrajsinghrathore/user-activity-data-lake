#!/bin/bash

set -euo pipefail

# Color codes for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

log_info() {
    echo -e "${GREEN}[INFO]${NC} $1"
}

log_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

log_warn() {
    echo -e "${YELLOW}[WARN]${NC} $1"
}

log_debug() {
    echo -e "${BLUE}[DEBUG]${NC} $1"
}

if [[ ! -f .env ]]; then
    log_error ".env not found. Create one from .env.example"
    exit 1
fi

source .env

log_info "=== Project 2 - Analytics Pipeline ==="
log_info "Starting infrastructure services..."

docker compose up -d minio mongodb minio-init spark-client

log_info "Waiting for services to be healthy (30 seconds)..."
for i in {1..6}; do
    sleep 5
    echo "  ✓ Waited $((i*5)) seconds"
done

log_debug "Checking MinIO initialization logs..."
docker compose logs minio-init | tail -5

log_info "Verifying all containers are running..."
docker compose ps

log_info "Starting medallion pipeline..."

# Spark packages needed for S3A and Delta
SPARK_PACKAGES="io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4"

run_job() {
    local job_file="$1"
    local job_name=$(basename "$job_file" .py)
    
    log_info "Running job: $job_name..."
    
    if docker compose exec -T spark-client spark-submit \
        --packages "${SPARK_PACKAGES}" \
        --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
        --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
        --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
        --conf spark.hadoop.fs.s3a.access.key=minioadmin \
        --conf spark.hadoop.fs.s3a.secret.key=minioadmin \
        --conf spark.hadoop.fs.s3a.path.style.access=true \
        /workspace/spark-jobs/"${job_file}"; then
        log_info "✓ Job completed: $job_name"
    else
        log_error "✗ Job failed: $job_name"
        log_error "View logs with: docker compose logs spark-client"
        exit 1
    fi
}

log_info "Bronze Layer: Raw ingestion..."
run_job "01_bronze.py"

log_info "Silver Layer: Data cleaning & deduplication..."
run_job "02_silver.py"

log_info "Gold Layer: Business aggregations..."
run_job "03_gold.py"

log_info "✓ Pipeline complete: bronze -> silver -> gold"
log_info ""
log_info "Next steps:"
log_info "  1. Run: ./scripts/run_mongo_sync_local.sh"
log_info "  2. Check logs: docker compose logs spark-client"
log_info "  3. View MinIO: http://localhost:9001"
