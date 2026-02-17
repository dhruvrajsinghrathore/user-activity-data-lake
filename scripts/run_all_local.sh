#!/usr/bin/env bash
set -euo pipefail

python3 scripts/generate_events.py --days 14 --events-per-day 2000 --output-dir data/raw

docker compose up -d minio mongodb minio-init spark-client

./scripts/upload_raw_to_minio.sh
./scripts/run_pipeline_local.sh
./scripts/run_mongo_sync_local.sh

echo "Project2 local run complete"
