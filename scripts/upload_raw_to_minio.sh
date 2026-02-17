#!/usr/bin/env bash
set -euo pipefail

# Color codes
GREEN='\033[0;32m'
RED='\033[0;31m'
NC='\033[0m'

log_info() {
    echo -e "${GREEN}[INFO]${NC} $1"
}

log_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

# Load environment variables
if [[ -f .env ]]; then
  source .env
fi

AWS_ACCESS_KEY_ID="${AWS_ACCESS_KEY_ID:-minioadmin}"
AWS_SECRET_ACCESS_KEY="${AWS_SECRET_ACCESS_KEY:-minioadmin}"
S3_RAW_BUCKET="${S3_RAW_BUCKET:-raw}"

# Validate data exists
if [[ ! -d data/raw ]]; then
  log_error "data/raw directory does not exist"
  exit 1
fi

# Check if data/raw has files
FILE_COUNT=$(find data/raw -type f -name "*.json" | wc -l)
if [[ $FILE_COUNT -eq 0 ]]; then
  log_error "No JSON files found in data/raw"
  exit 1
fi

log_info "Found $FILE_COUNT JSON files to upload"

# Use project2_default network (created by docker-compose)
NETWORK_NAME="project2_default"

# Check if network exists
if ! docker network inspect "$NETWORK_NAME" > /dev/null 2>&1; then
  log_error "Docker network '$NETWORK_NAME' not found. Run 'docker compose up -d' first"
  exit 1
fi

log_info "Uploading files to MinIO..."

# Run upload in temporary container
docker run --rm \
  --network "$NETWORK_NAME" \
  -v "$(pwd)/data/raw:/data/raw:ro" \
  --entrypoint sh \
  minio/mc:RELEASE.2025-01-17T23-25-50Z \
  -c "
    set -e
    echo 'Setting up MinIO alias...'
    mc alias set local http://minio:9000 ${AWS_ACCESS_KEY_ID} ${AWS_SECRET_ACCESS_KEY}
    
    echo 'Creating buckets if they don'\''t exist...'
    mc mb --ignore-existing local/${S3_RAW_BUCKET}
    
    echo 'Uploading files...'
    mc cp --recursive /data/raw/ local/${S3_RAW_BUCKET}/events/
    
    echo 'Verifying upload...'
    mc ls local/${S3_RAW_BUCKET}/events/
  "

log_info "✓ Successfully uploaded raw files to s3a://${S3_RAW_BUCKET}/events/"