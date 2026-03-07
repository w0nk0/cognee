#!/usr/bin/env python3
"""Test LLM structured output with raw response inspection."""

import asyncio
import os
import sys
import json

from dotenv import load_dotenv
load_dotenv()

async def test_raw_response():
    """Test raw LLM response before Instructor parsing."""
    import httpx
    
    endpoint = os.getenv("LLM_ENDPOINT", "http://localhost:8080/v1")
    
    # Direct API call to see raw response
    async with httpx.AsyncClient(timeout=60.0) as client:
        response = await client.post(
            f"{endpoint}/chat/completions",
            json={
                "model": "gpt-4",
                "messages": [
                    {"role": "system", "content": "Extract entities from text. Return JSON with format: {\"entities\": [{\"name\": \"...\", \"entity_type\": \"person|org|product\"}]}"},
                    {"role": "user", "content": "John Smith works at Google. Mary is his manager."}
                ],
                "temperature": 0.1,
            }
        )
        
        print("=" * 60)
        print("RAW LLM RESPONSE")
        print("=" * 60)
        data = response.json()
        print(json.dumps(data, indent=2))
        
        if "choices" in data and len(data["choices"]) > 0:
            content = data["choices"][0].get("message", {}).get("content", "")
            print("\n" + "=" * 60)
            print("EXTRACTED CONTENT")
            print("=" * 60)
            print(content)
            print("\n" + "=" * 60)
            print("CONTENT ANALYSIS")
            print("=" * 60)
            print(f"Length: {len(content)} chars")
            print(f"Contains 'John': {'John' in content}")
            print(f"Contains 'Google': {'Google' in content}")
            print(f"Contains 'Mary': {'Mary' in content}")
            print(f"Contains 'entities': {'entities' in content}")
            
            # Try to parse as JSON
            try:
                parsed = json.loads(content)
                print(f"\n✅ Valid JSON: {parsed}")
            except:
                print(f"\n❌ Not valid JSON - content needs JSON formatting")

async def test_cognee_gateway():
    """Test Cognee's structured output."""
    from cognee.infrastructure.llm.LLMGateway import LLMGateway
    from pydantic import BaseModel
    from typing import List
    
    class TestEntity(BaseModel):
        name: str
        entity_type: str
    
    class TestResult(BaseModel):
        entities: List[TestEntity]
    
    print("\n" + "=" * 60)
    print("COGNEE LLMGateway TEST")
    print("=" * 60)
    
    try:
        result = await LLMGateway.acreate_structured_output(
            text_input="John Smith works at Google. Mary is his manager.",
            system_prompt="Extract entities. Return JSON: {\"entities\": [{\"name\": \"...\", \"entity_type\": \"person|org\"}]}",
            response_model=TestResult,
        )
        print(f"Result: {result}")
        print(f"Entities count: {len(result.entities)}")
        for e in result.entities:
            print(f"  - {e.name}: {e.entity_type}")
        return len(result.entities) > 0
    except Exception as e:
        print(f"Error: {type(e).__name__}: {e}")
        return False

async def main():
    await test_raw_response()
    success = await test_cognee_gateway()
    
    if success:
        print("\n✅ Entities were extracted!")
    else:
        print("\n⚠️  No entities extracted - model may not follow JSON format")

if __name__ == "__main__":
    asyncio.run(main())
