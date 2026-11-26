#!/usr/bin/env sh
set -eu

S3_ENDPOINT="${S3_ENDPOINT:-http://seaweedfs-s3:8333}"
S3_BUCKET="${S3_BUCKET:-geosurge-warehouse}"
export AWS_DEFAULT_REGION="${AWS_REGION:-us-east-1}"

echo "[seaweedfs-init] Waiting for SeaweedFS S3 gateway at ${S3_ENDPOINT}..."
attempt=0
while [ "${attempt}" -lt 30 ]; do
  if aws --endpoint-url "${S3_ENDPOINT}" s3api list-buckets >/dev/null 2>&1; then
    echo "[seaweedfs-init] SeaweedFS S3 gateway is reachable."
    break
  fi
  attempt=$((attempt + 1))
  if [ "${attempt}" -eq 30 ]; then
    echo "[seaweedfs-init] ERROR: SeaweedFS S3 gateway did not become ready." >&2
    exit 1
  fi
  sleep 2
done

if aws --endpoint-url "${S3_ENDPOINT}" s3api head-bucket --bucket "${S3_BUCKET}" >/dev/null 2>&1; then
  echo "[seaweedfs-init] Bucket '${S3_BUCKET}' already exists."
else
  echo "[seaweedfs-init] Creating bucket '${S3_BUCKET}'..."
  aws --endpoint-url "${S3_ENDPOINT}" s3api create-bucket --bucket "${S3_BUCKET}"
fi

echo "[seaweedfs-init] Buckets available:"
aws --endpoint-url "${S3_ENDPOINT}" s3 ls
