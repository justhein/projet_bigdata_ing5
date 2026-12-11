#!/usr/bin/env bash
# Step 0 - Download the raw extract from the USGS FDSN API and store it on Onyxia S3 (raw zone).
set -euo pipefail
cd "$(dirname "$0")/.."

BUCKET="${S3_BUCKET:-user-j-real-ece}"
PREFIX="${S3_PREFIX:-bigdata_project}"
URL="https://earthquake.usgs.gov/fdsnws/event/1/query?format=csv&starttime=2023-01-01&endtime=2025-01-01&minmagnitude=4.5&orderby=time-asc"
RAW=${WORK_DIR:-work}/raw/usgs_earthquakes_2023-2024_M4.5.csv
META=${WORK_DIR:-work}/raw/usgs_earthquakes_2023-2024_M4.5.metadata.json
NS=$(cat /var/run/secrets/kubernetes.io/serviceaccount/namespace 2>/dev/null || echo "${KUBERNETES_NAMESPACE:-n/a}")

echo "=============================================================================="
echo "STEP        : 00_ingest_raw (USGS API -> S3 raw zone)"
echo "DATE        : $(date '+%Y-%m-%d %H:%M:%S %Z') (UTC $(date -u '+%H:%M:%S'))"
echo "NAMESPACE   : $NS   HOST: $(hostname)"
echo "TARGET      : s3://$BUCKET/$PREFIX/raw/"
echo "=============================================================================="

mkdir -p "$(dirname "$RAW")"
curl -sSf --retry 3 -o "$RAW" "$URL"
SIZE=$(wc -c < "$RAW" | tr -d ' ')
ROWS=$(($(wc -l < "$RAW") - 1))
SHA=$( (sha256sum "$RAW" 2>/dev/null || shasum -a 256 "$RAW") | cut -d' ' -f1)
cat > "$META" <<EOF
{"source": "USGS Earthquake Hazards Program - ComCat (FDSN event web service)",
 "url": "$URL",
 "license": "Public domain (U.S. Government work)",
 "downloaded_at_utc": "$(date -u '+%Y-%m-%dT%H:%M:%SZ')",
 "size_bytes": $SIZE, "rows": $ROWS, "sha256": "$SHA"}
EOF
cat "$META"

if (( SIZE < 1000000 || SIZE > 5000000 )); then
  echo "ERROR: raw size $SIZE B is outside the 1-5 MB constraint" >&2; exit 1
fi

if command -v mc >/dev/null && mc alias list s3 >/dev/null 2>&1; then
  mc cp "$RAW" "$META" "s3/$BUCKET/$PREFIX/raw/"
  mc cp src/reference/region_aliases.csv "s3/$BUCKET/$PREFIX/raw/reference/"
  mc ls --recursive "s3/$BUCKET/$PREFIX/raw/"
else
  echo "(mc not configured, falling back to boto3)"
  python src/common.py upload "$RAW" "$PREFIX/raw/$(basename "$RAW")"
  python src/common.py upload "$META" "$PREFIX/raw/$(basename "$META")"
  python src/common.py upload src/reference/region_aliases.csv "$PREFIX/raw/reference/region_aliases.csv"
  python src/common.py ls "$PREFIX/raw/"
fi
