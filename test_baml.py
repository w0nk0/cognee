#!/usr/bin/env python3
"""Test BAML structured output with local llama-server."""

import asyncio
import os
import sys

os.chdir(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ".venv/lib/python3.14/site-packages")

from dotenv import load_dotenv

load_dotenv()

from baml_py import ClientRegistry
from cognee.infrastructure.llm.config import get_llm_config


async def test_baml_local():
    config = get_llm_config()
    print(f"Structured output framework: {config.structured_output_framework}")
    print(f"BAML provider: {config.baml_llm_provider}")
    print(f"BAML model: {config.baml_llm_model}")
    print(f"BAML endpoint: {config.baml_llm_endpoint}")

    print("\nTesting BAML extraction with local model...")

    from cognee.infrastructure.llm.LLMGateway import LLMGateway
    from pydantic import BaseModel
    from typing import List

    class Entity(BaseModel):
        name: str
        type: str
        description: str

    class EntityList(BaseModel):
        entities: List[Entity]

    test_text = "Marie Curie was a Polish physicist and chemist who conducted pioneering research on radioactivity. She was born in Warsaw in 1867."
    system_prompt = "Extract entities (people, places, concepts) from the text. Return as JSON with 'entities' array containing 'name', 'type', and 'description' fields."

    try:
        result = await LLMGateway.acreate_structured_output(
            text_input=test_text, system_prompt=system_prompt, response_model=EntityList
        )
        print(f"\n✅ SUCCESS! Extracted {len(result.entities)} entities:")
        for e in result.entities:
            print(f"  - {e.name} ({e.type}): {e.description}")
        return True
    except Exception as e:
        print(f"\n❌ FAILED: {e}")
        import traceback

        traceback.print_exc()
        return False


if __name__ == "__main__":
    success = asyncio.run(test_baml_local())
    sys.exit(0 if success else 1)
