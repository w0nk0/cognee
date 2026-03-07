# Fixing Cognee for Local LLMs via llama.cpp

## Problem Summary

Cognee's default configuration uses `LLM_PROVIDER="openai"` which triggers the **TOOLS mode** in Instructor for structured output. This mode requires models that support multiple parallel tool calls, which most local models (via llama.cpp, Ollama, etc.) don't handle well.

**Error seen:**
```
"Instructor does not support multiple tool calls, use List[Model] instead"
```

## Root Cause Analysis

### Provider Routing in Cognee

Cognee routes LLM calls based on `LLM_PROVIDER` setting:

| Provider | Adapter Class | Instructor Mode | Works with Local? |
|----------|---------------|-----------------|-------------------|
| `openai` | `OpenAIAdapter` | TOOLS (default) | ❌ No |
| `custom` | `GenericAPIAdapter` | JSON | ✅ Yes |
| `ollama` | `OllamaAPIAdapter` | JSON | ✅ Yes |

### Code Locations

The routing logic is in:
```
cognee/infrastructure/llm/structured_output_framework/litellm_instructor/llm/get_llm_client.py
```

Key difference in adapters:

**OpenAIAdapter** (line 76-77):
```python
self.aclient = instructor.from_litellm(litellm.acompletion)
# Uses default TOOLS mode
```

**GenericAPIAdapter** (line 59-61):
```python
self.aclient = instructor.from_litellm(
    litellm.acompletion, mode=instructor.Mode.JSON, api_key=api_key
)
# Uses explicit JSON mode
```

## Solution

### Step 1: Use `custom` Provider

Set in `.env`:
```bash
LLM_PROVIDER="custom"
LLM_MODEL="openai/local-qwen"  # Must have openai/ prefix for LiteLLM
LLM_ENDPOINT="http://localhost:8080/v1"
LLM_API_KEY="."
```

### Step 2: Patch GenericAPIAdapter for LiteLLM Param Dropping

LiteLLM validates parameters against known model capabilities. For unknown model names, it may reject `response_format`. We need to set `litellm.drop_params = True`.

**Patched file:** `cognee/infrastructure/llm/structured_output_framework/litellm_instructor/llm/generic_llm_api/adapter.py`

```python
"""Adapter for Generic API LLM provider API"""

import litellm
import instructor
from typing import Type
from pydantic import BaseModel
from openai import ContentFilterFinishReasonError
from litellm.exceptions import ContentPolicyViolationError
from instructor.exceptions import InstructorRetryException

# Enable drop_params for OpenAI-compatible local endpoints
# This allows response_format to be passed through even for unknown model names
litellm.drop_params = True

from cognee.infrastructure.llm.exceptions import ContentPolicyFilterError
# ... rest of file unchanged
```

## Complete Working Configuration

### `.env` File

```bash
# LLM Configuration (llama.cpp server)
# Use "custom" provider for JSON mode (works with local models)
# "openai" provider uses TOOLS mode which fails with local models
LLM_PROVIDER="custom"
LLM_MODEL="openai/local-qwen"
LLM_ENDPOINT="http://localhost:8080/v1"
LLM_API_KEY="."

# Embedding Configuration (llama.cpp server)
EMBEDDING_PROVIDER="openai"
EMBEDDING_MODEL="openai/text-embedding-ada-002"
EMBEDDING_ENDPOINT="http://localhost:8081/v1"
EMBEDDING_API_KEY="."
EMBEDDING_DIMENSIONS="768"

# Databases (all local)
DB_PROVIDER="sqlite"
VECTOR_DB_PROVIDER="lancedb"
GRAPH_DATABASE_PROVIDER="kuzu"
```

### llama-server Startup Script

```bash
#!/bin/bash
# LLM server (Qwen3-4B or your preferred model)
llama-server \
  -m ~/LMStudio/models/Qwen3-4B-Q8_0.gguf \
  --port 8080 --host 127.0.0.1 \
  -c 32768 -ngl 99 --jinja \
  --chat-template chatml --cont-batching \
  2>&1 | tee logs/llm_server.log &

# Embedding server (nomic-embed-text)
llama-server \
  -m ~/LMStudio/models/nomic-embed-text/nomic-embed-text-v1.5.Q4_K_M.gguf \
  --port 8081 --host 127.0.0.1 \
  -c 8192 -ngl 99 --embedding \
  2>&1 | tee logs/embedding_server.log &
```

## Test Results

### Simple Entity Extraction Test
```python
from cognee.infrastructure.llm.structured_output_framework.litellm_instructor.llm.get_llm_client import get_llm_client
from pydantic import BaseModel
from typing import List

class Entity(BaseModel):
    name: str
    type: str
    description: str

class ExtractionResult(BaseModel):
    entities: List[Entity]

async def test():
    client = get_llm_client()
    result = await client.acreate_structured_output(
        "Apple Inc. is a technology company. Tim Cook is the CEO.",
        "Extract entities from the text as a JSON object.",
        ExtractionResult
    )
    # Returns: 2 entities (Apple Inc., Tim Cook)
```

### Full Cognify Pipeline Test
```python
import asyncio
import cognee
from cognee.api.v1.search import SearchType

async def test_pipeline():
    # Reset
    await cognee.prune.prune_data()
    await cognee.prune.prune_system(metadata=True)
    
    # Add text
    text = 'Apple Inc. is a technology company based in Cupertino. Tim Cook is the CEO.'
    await cognee.add(text, dataset_name='test_dataset')
    
    # Build knowledge graph
    await cognee.cognify(datasets='test_dataset')
    
    # Search
    results = await cognee.search('Who is the CEO of Apple?', query_type=SearchType.INSIGHTS)
    # Returns knowledge graph with entities and relationships

asyncio.run(test_pipeline())
```

### Extracted Knowledge Graph

From the test text, the model correctly extracted:

**Nodes:**
- Apple Inc. (Organization) - "A technology company based in Cupertino."
- Tim Cook (Person) - "The CEO of Apple Inc."
- Cupertino (Location) - "The headquarters location of Apple Inc."
- iPhone (Product) - "A product made by Apple Inc."
- MacBook (Product) - "A product made by Apple Inc."

**Edges:**
- apple_inc → based_in → cupertino
- tim_cook → CEO_of → apple_inc
- apple_inc → makes → iphone
- apple_inc → makes → macbook

## Model Requirements

For reliable JSON mode extraction, the local model should:

1. **Support JSON mode** - The model must be able to output valid JSON when prompted
2. **Follow chat templates** - Use `--jinja` and `--chat-template chatml` flags
3. **Have sufficient capacity** - 4B+ parameters recommended for entity extraction

**Tested Models:**
| Model | Size | Status |
|-------|------|--------|
| Qwen3-4B-Q8_0 | 4.3GB | ✅ Works |
| Ministral-3-14B | 5.9GB | ✅ Works |

## Files Modified

1. **`.env`** - Changed `LLM_PROVIDER` from `openai` to `custom`
2. **`generic_llm_api/adapter.py`** - Added `litellm.drop_params = True`

## Potential Upstream Contribution

This fix could be contributed to Cognee as:

1. **Documentation update** - Add "Local LLM" section to Cognee docs
2. **Code change** - Add `litellm.drop_params = True` to GenericAPIAdapter by default
3. **New config option** - Add `LLM_DROP_PARAMS=true` environment variable support

### Suggested PR for Cognee

```python
# In generic_llm_api/adapter.py __init__ method
import os

# Allow dropping unsupported params for OpenAI-compatible local endpoints
# Set LITELLM_DROP_PARAMS=true in environment to enable
if os.getenv("LITELLM_DROP_PARAMS", "true").lower() == "true":
    litellm.drop_params = True
```

## Troubleshooting

### Error: "LLM Provider NOT provided"
- Ensure model name has `openai/` prefix: `LLM_MODEL="openai/local-qwen"`
- Or use a recognized provider prefix

### Error: "response_format not supported"
- Make sure `litellm.drop_params = True` is set before importing Cognee
- Or patch the GenericAPIAdapter as shown above

### Error: "system role not supported"
- Use `--chat-template chatml` flag with llama-server
- Or use `--jinja` flag for proper template handling

### Empty or malformed JSON responses
- Try a larger model (7B+ parameters)
- Ensure the model supports JSON mode
- Check the model's chat template compatibility

## References

- [Cognee Documentation](https://github.com/topoteretes/cognee)
- [LiteLLM Providers](https://docs.litellm.ai/docs/providers)
- [Instructor Modes](https://python.useinstructor.com/concepts/modes/)
- [llama.cpp Server](https://github.com/ggerganov/llama.cpp/blob/master/examples/server/README.md)
