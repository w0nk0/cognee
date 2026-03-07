#!/bin/bash
# Graceful stop helper for Cognee llama-server processes

set -euo pipefail

PKILL_ARGS=("-f" "llama-server")

echo "Stopping llama-server instances..."
if pkill "${PKILL_ARGS[@]}"; then
  echo "llama-server processes terminated."
else
  echo "No llama-server processes found or they already stopped." >&2
fi

echo "Ensuring any leftover log writers exit..."
pkill -f "tee logs/llm_server" >/dev/null 2>&1 || true
pkill -f "tee logs/embedding_server" >/dev/null 2>&1 || true

echo "Done."
