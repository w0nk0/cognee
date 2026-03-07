#!/usr/bin/env python3
"""Test full Cognee cognify() pipeline with BAML and local models."""

import asyncio
import os
import sys
import shutil

os.chdir(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ".venv/lib/python3.14/site-packages")

from dotenv import load_dotenv

load_dotenv()


async def test_cognify():
    print("=== Testing Cognee cognify() with BAML + local model ===\n")

    import cognee

    # Clean up previous test data
    cognee_data_dir = os.path.expanduser("~/.cognee_system/databases")
    if os.path.exists(cognee_data_dir):
        print(f"Cleaning up previous data: {cognee_data_dir}")
        shutil.rmtree(cognee_data_dir, ignore_errors=True)

    # Test with a simple text
    test_text = """
    Marie Curie was a Polish physicist and chemist who conducted pioneering research on radioactivity.
    She was born in Warsaw in 1867 and later moved to Paris to study at the Sorbonne.
    Together with her husband Pierre Curie, she discovered the elements polonium and radium.
    She won the Nobel Prize in Physics in 1903 and the Nobel Prize in Chemistry in 1911.
    """

    dataset_name = "test_baml_local"

    print(f"Adding test data to dataset '{dataset_name}'...")
    await cognee.add(test_text, dataset_name=dataset_name)
    print("Data added.\n")

    print("Running cognify() to build knowledge graph...")
    print("This may take a minute...\n")

    try:
        result = await cognee.cognify(dataset_name)
        print(f"\n✅ cognify() SUCCESS!")
        print(f"Result: {result}")
        return True
    except Exception as e:
        print(f"\n❌ cognify() FAILED: {e}")
        import traceback

        traceback.print_exc()
        return False


if __name__ == "__main__":
    success = asyncio.run(test_cognify())
    sys.exit(0 if success else 1)
