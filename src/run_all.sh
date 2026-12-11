#!/usr/bin/env bash
# Runs the whole pipeline (or selected steps) and stores the execution log on S3.
#   bash src/run_all.sh            -> steps 00 01 02 03
#   bash src/run_all.sh 01 02      -> restart from the pipeline + verification only
set -uo pipefail
cd "$(dirname "$0")/.."
STEPS=("${@:-00 01 02 03}")
STEPS=(${STEPS[*]})
PREFIX="${S3_PREFIX:-bigdata_project}"
LOG="${WORK_DIR:-work}/logs/run_$(date -u +%Y%m%dT%H%M%SZ).log"
mkdir -p "$(dirname "$LOG")"

{
  for s in "${STEPS[@]}"; do
    case "$s" in
      00) bash src/00_ingest_raw.sh ;;
      01) python src/01_pipeline.py ;;
      02) python src/02_verify.py ;;
      03) python src/03_benchmark.py ;;
      *) echo "unknown step $s"; false ;;
    esac || { echo "STEP $s FAILED"; exit 1; }
  done
} 2>&1 | tee "$LOG"
status=${PIPESTATUS[0]}

python src/common.py upload "$LOG" "$PREFIX/processed/logs/$(basename "$LOG")"
echo "run_all.sh finished with status $status (log: $LOG)"
exit "$status"
