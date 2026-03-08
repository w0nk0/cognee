#!/bin/bash
# Start 2x llama-server instances with 24k context each
# Optimized for GPU with 16GB VRAM

LLAMA_SERVER_BIN="${LLAMA_SERVER_BIN:-$(command -v llama-server || true)}"
if [ -z "$LLAMA_SERVER_BIN" ] && [ -x "$HOME/.local/bin/llama-server" ]; then
  LLAMA_SERVER_BIN="$HOME/.local/bin/llama-server"
fi
if [ -z "$LLAMA_SERVER_BIN" ]; then
  echo "Error: llama-server binary not found in PATH or ~/.local/bin"
  exit 1
fi

export TELEMETRY_DISABLED="true"

MODEL=/var/models/lmstudio-community/Qwen3-4B-Instruct-2507-GGUF/Qwen3-4B-Instruct-2507-Q4_K_M.gguf
EMBED_MODEL=~/LMStudio/models/nomic-embed-text/nomic-embed-text-v1.5.Q4_K_M.gguf

pkill -f "llama-server" 2>/dev/null
rm -rf logs 2>/dev/null
mkdir -p logs
sleep 1

echo "Starting LLM server 1 on port 8080 (16k context)..."
"$LLAMA_SERVER_BIN" \
    -m $MODEL \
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
    -n 1 \
    2>&1 | tee logs/llm_server_0.log &

echo "Starting LLM server 2 on port 8082 (16k context)..."
"$LLAMA_SERVER_BIN" \
    -m $MODEL \
    --port 8082 \
    --host 127.0.0.1 \
    -c 16384 \
    --ubatch-size 2048 \
    --batch-size 12288 \
    -ngl 99 \
    -np 1 \
    --jinja \
    --chat-template chatml \
    --cont-batching \
    -n 1 \
    2>&1 | tee logs/llm_server_1.log &

echo "Starting embedding server on port 8090..."
"$LLAMA_SERVER_BIN" \
    -m $EMBED_MODEL \
    --port 8090 \
    --host 127.0.0.1 \
    -c 4096 \
    -ngl 99 \
    -np 1 \
    --embedding \
    --ubatch-size 4096 \
    --batch-size 4096 \
    2>&1 | tee logs/embedding_server.log &

sleep 10

echo ""
echo "=========================================="
echo "Started LLM servers"
echo "  Port 8080: primary LLM"
echo "  Port 8082: secondary LLM"
echo "  Embeddings: 8090"
echo ""
echo "To check status:"
echo "  python check_system.py"
echo "=========================================="
