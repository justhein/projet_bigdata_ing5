#!/usr/bin/env bash
# Step 4 (optional) - Re-run steps 01 + 02 as a Kubernetes Job in the Onyxia namespace.
# Requires a VSCode/Jupyter Onyxia service launched with Kubernetes role "admin".
set -euo pipefail
cd "$(dirname "$0")/.."

echo "DATE: $(date '+%Y-%m-%d %H:%M:%S %Z')   NAMESPACE: $(kubectl config view --minify -o jsonpath='{..namespace}' 2>/dev/null || cat /var/run/secrets/kubernetes.io/serviceaccount/namespace)"

# Code -> ConfigMaps (idempotent)
kubectl create configmap eq-pipeline-src --from-file=src/common.py --from-file=src/01_pipeline.py \
  --from-file=src/02_verify.py --from-file=src/requirements.txt --dry-run=client -o yaml | kubectl apply -f -
kubectl create configmap eq-pipeline-sql --from-file=src/sql/ --dry-run=client -o yaml | kubectl apply -f -

# S3 credentials of the current Onyxia session -> Secret (idempotent, never committed)
kubectl create secret generic eq-s3-credentials \
  --from-literal=AWS_ACCESS_KEY_ID="$AWS_ACCESS_KEY_ID" \
  --from-literal=AWS_SECRET_ACCESS_KEY="$AWS_SECRET_ACCESS_KEY" \
  --from-literal=AWS_SESSION_TOKEN="${AWS_SESSION_TOKEN:-}" \
  --from-literal=AWS_S3_ENDPOINT="${AWS_S3_ENDPOINT:-s3.seaweedfs.adm.adaltas.cloud}" \
  --from-literal=AWS_DEFAULT_REGION="${AWS_DEFAULT_REGION:-us-east-1}" \
  --dry-run=client -o yaml | kubectl apply -f -

# Restart = delete the previous Job then re-apply
kubectl delete job eq-pipeline --ignore-not-found
kubectl apply -f k8s/job-pipeline.yaml
kubectl wait --for=condition=ready pod -l job-name=eq-pipeline --timeout=180s || true
kubectl logs -f job/eq-pipeline
kubectl wait --for=condition=complete job/eq-pipeline --timeout=600s
kubectl get job,pods -l app=bigdata-project -o wide
