#!/bin/bash
set -euo pipefail

BASE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BACKUP_DIR="$BASE_DIR/backups/run-$(date +%Y%m%d-%H%M%S)"

mkdir -p "$BACKUP_DIR"

cp -a "$BASE_DIR/.venv/lib/python3.14/site-packages/cognee/.cognee_system/databases" "$BACKUP_DIR/db-lib"
cp -a "$BASE_DIR/.venv/lib64/python3.14/site-packages/cognee/.cognee_system/databases" "$BACKUP_DIR/db-lib64"

cp -a "$BASE_DIR/ingest_manifest.json" "$BASE_DIR/ingest_failure_cache.json" "$BASE_DIR/ingest_cache" "$BACKUP_DIR/" 2>/dev/null || true

printf "Backup created at: %s\n" "$BACKUP_DIR"
