#!/bin/bash
# Apply the local LLM fix patch to Cognee
# Run this after installing cognee via pip/uv

set -e

# Find the cognee installation path
COGNEE_PATH=$(python3 -c "import cognee; import os; print(os.path.dirname(cognee.__file__))" 2>/dev/null)

if [ -z "$COGNEE_PATH" ]; then
    echo "Error: Could not find cognee installation. Is it installed?"
    exit 1
fi

ADAPTER_PATH="$COGNEE_PATH/infrastructure/llm/structured_output_framework/litellm_instructor/llm/generic_llm_api/adapter.py"

if [ ! -f "$ADAPTER_PATH" ]; then
    echo "Error: Could not find adapter.py at $ADAPTER_PATH"
    exit 1
fi

# Check if already patched
if grep -q "litellm.drop_params = True" "$ADAPTER_PATH"; then
    echo "Already patched! Skipping."
    exit 0
fi

# Apply the patch
echo "Patching $ADAPTER_PATH..."

# Create backup
cp "$ADAPTER_PATH" "${ADAPTER_PATH}.bak"

# Add the drop_params line after the imports
sed -i '/from instructor.exceptions import InstructorRetryException/a\
\
# Enable drop_params for OpenAI-compatible local endpoints\
# This allows response_format to be passed through even for unknown model names.\
# Without this, LiteLLM rejects response_format for models not in its registry.\
# Required for local LLMs via llama.cpp, Ollama, vLLM, etc.\
litellm.drop_params = True\
' "$ADAPTER_PATH"

echo "Patch applied successfully!"
echo "Backup saved to: ${ADAPTER_PATH}.bak"
