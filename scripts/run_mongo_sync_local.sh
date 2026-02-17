#!/bin/bash
set -euo pipefail

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m'

log_info() { echo -e "${GREEN}[INFO]${NC} $1"; }
log_error() { echo -e "${RED}[ERROR]${NC} $1"; }

if [[ ! -f .env ]]; then
    log_error ".env not found"
    exit 1
fi

source .env

# Spark packages needed for Delta and S3
SPARK_PACKAGES="io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4"

log_info "=== Syncing Gold Tables to MongoDB ==="

docker compose up -d spark-client mongodb

log_info "Waiting for services to be ready (10 seconds)..."
sleep 10

if docker compose exec -T spark-client spark-submit \
    --packages "${SPARK_PACKAGES}" \
    --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
    --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
    --conf spark.hadoop.fs.s3a.endpoint=${S3_ENDPOINT:-http://minio:9000} \
    --conf spark.hadoop.fs.s3a.access.key=${AWS_ACCESS_KEY_ID:-minioadmin} \
    --conf spark.hadoop.fs.s3a.secret.key=${AWS_SECRET_ACCESS_KEY:-minioadmin} \
    --conf spark.hadoop.fs.s3a.path.style.access=true \
    /workspace/spark-jobs/04_sync_mongo.py; then
    log_info "✓ Gold tables synced to MongoDB"
    log_info "View data: docker exec -it project2-mongodb mongosh analytics --eval 'db.daily_active_users.find().limit(3).pretty()'"
else
    log_error "✗ MongoDB sync failed"
    log_error "View logs: docker compose logs spark-client"
    exit 1
fi
