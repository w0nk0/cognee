#!/bin/bash
# Start llama-server instances for Cognee
# =======================================

LLAMA_SERVER_BIN="${LLAMA_SERVER_BIN:-$(command -v llama-server || true)}"
if [ -z "$LLAMA_SERVER_BIN" ] && [ -x "$HOME/.local/bin/llama-server" ]; then
  LLAMA_SERVER_BIN="$HOME/.local/bin/llama-server"
fi
if [ -z "$LLAMA_SERVER_BIN" ]; then
  echo "Error: llama-server binary not found in PATH or ~/.local/bin"
  exit 1
fi

echo "Starting LLM server (Qwen3-14B) on port 8080..."
"$LLAMA_SERVER_BIN" \
  -m /run/media/nico/3b4ae643-998d-4d9e-bf16-23a788984639/AI_models/LLMs/lmstudio-community/Qwen3-14B-GGUF/Qwen3-14B-Q3_K_L.gguf \
  --port 8080 \
  --host 127.0.0.1 \
  -c 16384 \
  --ubatch-size 2048 \
  --batch-size 12288 \
  -ngl 99 \
  -np 1 \
  --jinja \
  --chat-template chatml \
  --cont-batching \
  2>&1 | tee logs/llm_server.log &
LLM_PID=$!

echo "Starting Embedding server (nomic-embed-text) on port 8090..."
"$LLAMA_SERVER_BIN" \
  -m ~/LMStudio/models/nomic-embed-text/nomic-embed-text-v1.5.Q4_K_M.gguf \
  --port 8090 \
  --host 127.0.0.1 \
  -c 4096 \
  -ngl 99 \
  -np 1 \
  --embedding \
  --ubatch-size 4096 \
  --batch-size 4096 \
  2>&1 | tee logs/embedding_server.log &
EMBED_PID=$!

echo ""
echo "=========================================="
echo "Servers started!"
echo "=========================================="
echo "LLM Server:      http://localhost:8080 (PID: $LLM_PID)"
echo "Embedding Server: http://localhost:8090 (PID: $EMBED_PID)"
echo ""
echo "Logs: logs/llm_server.log, logs/embedding_server.log"
echo ""
echo "Press Ctrl+C to stop both servers"
echo "=========================================="

trap "echo 'Stopping servers...'; kill $LLM_PID $EMBED_PID 2>/dev/null; exit 0" SIGINT SIGTERM

wait
