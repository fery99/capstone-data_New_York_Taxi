#!/usr/bin/env bash
#
# Full automation: extract -> transform -> load -> data quality check.
# Every stage is timestamped and appended to logs/pipeline.log so the elapsed
# time of each step is visible. Works on Git Bash (Windows), Linux and inside
# the Docker container.
#
# Usage:   bash scripts/run_pipeline.sh
# Config:  DATA_URL, ZONE_LOOKUP_URL, MAX_WORKERS, SAMPLE_ROWS (env vars)

set -euo pipefail

# --- Resolve project root (so the script works from anywhere) ----------------
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]:-$0}")" && pwd)"
PROJECT_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
cd "${PROJECT_ROOT}"

# --- Settings ----------------------------------------------------------------
PYTHON="${PYTHON:-python}"
LOG_DIR="logs"
LOG_FILE="${LOG_DIR}/pipeline.log"
export DATA_URL="${DATA_URL:-https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2026-01.parquet}"
export ZONE_LOOKUP_URL="${ZONE_LOOKUP_URL:-https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv}"

mkdir -p "${LOG_DIR}" data/raw data/transformed data/mart data/mart_cleaned

# --- Helpers -----------------------------------------------------------------
log() {
    echo "$(date '+%Y-%m-%d %H:%M:%S') - $1" | tee -a "${LOG_FILE}"
}

STAGE="init"
trap 'rc=$?; log "Pipeline FAILED at stage: ${STAGE} (exit ${rc})"; exit ${rc}' ERR

run_stage() {
    STAGE="$1"; shift
    "${PYTHON}" -m app.main "$@"
}

# --- Pipeline ----------------------------------------------------------------
log "Starting pipeline (DATA_URL=${DATA_URL})"

run_stage "extract"   extract
log "Extract completed"

run_stage "transform" transform
log "Transform completed"

run_stage "load"      load
log "Load completed"

run_stage "quality"   quality
log "Report completed"
log "Data quality check completed"

log "Pipeline completed successfully"
