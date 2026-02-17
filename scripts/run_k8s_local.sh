#!/usr/bin/env bash
# Run Project2 pipeline as a Kubernetes Job on a local kind cluster.
# Prerequisites: kind, kubectl. MinIO and MongoDB must be running on the host (e.g. docker compose up -d minio mongodb minio-init).
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
K8S_DIR="$PROJECT_ROOT/k8s/base"
CLUSTER_NAME="${KIND_CLUSTER_NAME:-project2}"

if ! command -v kind &>/dev/null; then
  echo "Error: 'kind' is not installed."
  echo "Install it with: brew install kind"
  echo "Or see: https://kind.sigs.k8s.io/docs/user/quick-start/#installation"
  exit 1
fi
if ! command -v kubectl &>/dev/null; then
  echo "Error: 'kubectl' is not installed."
  echo "Install it with: brew install kubectl"
  exit 1
fi

echo "[1/5] Building Spark image..."
docker build -f "$PROJECT_ROOT/docker/spark.Dockerfile" -t project2-spark:latest "$PROJECT_ROOT"

echo "[2/5] Ensuring kind cluster '$CLUSTER_NAME' exists..."
if ! kind get kubeconfig --name "$CLUSTER_NAME" &>/dev/null; then
  kind create cluster --name "$CLUSTER_NAME"
fi

echo "[3/5] Loading image into kind..."
kind load docker-image project2-spark:latest --name "$CLUSTER_NAME"

echo "[4/5] Applying manifests (namespace, secret for local host, job)..."
kubectl apply -f "$K8S_DIR/namespace.yaml"
kubectl apply -f "$K8S_DIR/secret.local.yaml"
kubectl apply -f "$K8S_DIR/spark-job.yaml"

echo "[5/5] Waiting for Job to complete (may take several minutes)..."
kubectl wait --for=condition=complete --timeout=600s job/project2-pipeline-job -n analytics || true

echo "--- Job status ---"
kubectl get jobs -n analytics
echo "--- Pods ---"
kubectl get pods -n analytics
echo "--- To stream logs: kubectl logs -f job/project2-pipeline-job -n analytics ---"
