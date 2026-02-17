# Project2: User Activity Analytics Lake

End-to-end data engineering pipeline: Spark, Delta Lake (medallion), MinIO, and MongoDB, with optional Airflow scheduling and Kubernetes batch execution.

## Architecture

- **Raw events** land in MinIO (`s3a://raw/events/`) as JSON.
- **Spark** builds medallion layers in Delta Lake on MinIO:
  - **Bronze** — raw ingestion
  - **Silver** — cleaned, typed, deduplicated events
  - **Gold** — analytics aggregates: `daily_active_users`, `events_by_page_daily`, `top_pages_last_7d`
- **MongoDB sync** — Gold tables are synced to MongoDB for low-latency reads (upsert by key).
- **FastAPI** (optional) — REST API over MongoDB for DAU, top pages, and analytics summary.
- **Orchestration** — Run manually via scripts, on a schedule with **Airflow**, or as a one-off **Kubernetes Job** (e.g. kind).

## Repository layout

| Path | Description |
|------|-------------|
| `spark-jobs/` | Spark + Delta pipeline and MongoDB sync (`01_bronze.py` → `04_sync_mongo.py`) |
| `common.py` | Shared Spark session and paths for S3/Delta |
| `api/` | Optional FastAPI app over MongoDB |
| `airflow/dags/` | DAG that runs the pipeline via `docker exec` into spark-client |
| `scripts/` | Data generation, upload, local pipeline, mongo sync, and K8s run |
| `docker/` | Dockerfiles (Spark, Airflow) |
| `k8s/base/` | Namespace, secrets, Job, CronJob manifests |
| `data/raw/` | Local synthetic raw event files |
| `mongo-init/` | MongoDB init scripts |

## Prerequisites

- **Docker** and **Docker Compose**
- **Python 3.10+** (for local API and scripts)
- For **Kubernetes**: [kind](https://kind.sigs.k8s.io/docs/user/quick-start/#installation) and **kubectl** (e.g. `brew install kind kubectl`). Docker Desktop (Mac/Windows) for `host.docker.internal` when MinIO/Mongo run on the host.

---

## Local quickstart

### 1. Environment

```bash
cp .env.example .env
```

### 2. Generate sample events

```bash
python3 scripts/generate_events.py --days 14 --events-per-day 2000 --output-dir data/raw
```

### 3. Start infrastructure

```bash
docker compose up -d minio mongodb minio-init
```

### 4. Upload raw data to MinIO

```bash
./scripts/upload_raw_to_minio.sh
```

### 5. Run the pipeline

```bash
./scripts/run_pipeline_local.sh
```

### 6. Sync Gold tables to MongoDB

```bash
./scripts/run_mongo_sync_local.sh
```

### 7. Run the API (optional)

```bash
python3 -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt
uvicorn api.main:app --reload --port 8080
```

**Example endpoints:**

- `GET http://localhost:8080/health`
- `GET http://localhost:8080/mongo-health`
- `GET http://localhost:8080/dau?days=14`
- `GET http://localhost:8080/top-pages?days=7&limit=20`
- `GET http://localhost:8080/analytics-summary`

---

## Run with Airflow (local)

The pipeline can be scheduled and run from Airflow. Airflow shares the same stack (MinIO, MongoDB, spark-client) and runs each step via `docker exec` into the spark-client container.

1. **Start the full stack (including Airflow):**

   ```bash
   docker compose up -d
   ```

   This starts MinIO, MongoDB, minio-init, spark-client, Airflow Postgres, webserver, and scheduler. Wait about 1–2 minutes.

2. **Open Airflow UI:** http://localhost:8080  
   Login: `admin` / `admin`

3. **Trigger the DAG:** Find `project2_analytics_pipeline` and click **Trigger DAG**. It runs bronze → silver → gold → mongo_sync.

4. Ensure raw data is in MinIO (steps 2–4 in Local quickstart) before triggering, or the pipeline will process whatever is already in `raw/events/`.

The DAG is scheduled daily at 02:00 UTC (`schedule_interval` in `airflow/dags/project2_pipeline_dag.py`).

---

## Kubernetes (local kind)

Run the pipeline as a one-off Job on a **kind** cluster. MinIO and MongoDB stay on the host; the Job reaches them via `host.docker.internal`.

1. **Start MinIO and MongoDB on the host:**

   ```bash
   docker compose up -d minio mongodb minio-init
   ./scripts/upload_raw_to_minio.sh   # optional: load raw data
   ```

2. **Run the pipeline on Kubernetes:**

   ```bash
   ./scripts/run_k8s_local.sh
   ```

   The script builds the Spark image, creates a kind cluster named `project2` if needed, loads the image, applies the namespace, `secret.local.yaml`, and the Job manifest, then waits for the Job to complete.

3. **Stream logs (optional):**

   ```bash
   kubectl logs -f job/project2-pipeline-job -n analytics
   ```

**Manual steps (without the script):**

```bash
docker build -f docker/spark.Dockerfile -t project2-spark:latest .
kind create cluster --name project2   # if needed
kind load docker-image project2-spark:latest --name project2
kubectl apply -f k8s/base/namespace.yaml
kubectl apply -f k8s/base/secret.local.yaml
kubectl apply -f k8s/base/spark-job.yaml
```

For a **recurring run**, use the CronJob: `kubectl apply -f k8s/base/spark-cronjob.yaml`. With MinIO/Mongo on the host, keep using `secret.local.yaml`; for in-cluster MinIO/Mongo, use `k8s/base/secret.yaml` and deploy those services in the cluster.

---

## Optional: Databricks trigger

If the pipeline runs in Databricks, use `scripts/trigger_databricks_job.py` from a Kubernetes CronJob (e.g. `k8s/base/databricks-trigger-cronjob.yaml`) and keep orchestration in this repo.

---

## Summary

User-activity analytics lake on **Spark** and **Delta Lake** with a medallion architecture, **MongoDB** sync for low-latency APIs, and optional **Airflow** or **Kubernetes** orchestration.
