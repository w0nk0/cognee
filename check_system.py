#!/usr/bin/env python3
"""
System Configuration Check
Run this before ingestion to verify everything is working.
"""

import os

# Disable telemetry to avoid connection errors
os.environ["TELEMETRY_DISABLED"] = "true"
"""
System Configuration Check
Run this before ingestion to verify everything is working.
"""

import sys
import subprocess
from pathlib import Path


def check_virtualenv():
    try:
        import cognee
        import litellm

        return True
    except ImportError as e:
        print(f"✗ Virtualenv not activated: {e}")
        return False


def check_llm_servers():
    try:
        import requests

        # Check active LLM ports (single instance)
        for port in [8080]:
            url = f"http://localhost:{port}/health"
            try:
                response = requests.get(url, timeout=2)
                if response.status_code == 200:
                    print(f"✓ LLM server on port {port}: {response.text}")
                else:
                    print(f"✗ LLM server on port {port}: Status {response.status_code}")
                    return False
            except Exception as e:
                print(f"✗ LLM server on port {port}: {e}")
                return False

        # Check embedding server
        try:
            url = "http://localhost:8090/health"
            response = requests.get(url, timeout=2)
            if response.status_code == 200:
                print(f"✓ Embedding server on port 8090: {response.text}")
            else:
                print(f"✗ Embedding server on port 8090: Status {response.status_code}")
                return False
        except Exception as e:
            print(f"✗ Embedding server on port 8090: {e}")
            return False

        return True

    except ImportError:
        print("✗ requests module not installed")
        return False


def check_env_file():
    env_path = Path.home() / "cognee-obsidimax" / ".env"
    if not env_path.exists():
        print(f"✗ .env file not found at {env_path}")
        return False

    content = env_path.read_text()

    checks = [
        ("STRUCTURED_OUTPUT_FRAMEWORK", "baml"),
        ("LLM_PROVIDER", "custom"),
        ("LLM_MODEL", "openai/local-qwen"),
        ("LLM_ENDPOINT", "http://localhost:8080/v1"),
        ("BAML_LLM_PROVIDER", "openai-generic"),
        ("BAML_LLM_ENDPOINT", "http://localhost:8080/v1"),
        ("EMBEDDING_ENDPOINT", "http://localhost:8090/v1"),
        ("DB_PROVIDER", "sqlite"),
        ("VECTOR_DB_PROVIDER", "lancedb"),
        ("GRAPH_DATABASE_PROVIDER", "kuzu"),
    ]

    all_ok = True

    for key, expected in checks:
        if key not in content:
            print(f"✗ .env is missing {key}")
            all_ok = False
        elif expected not in content:
            print(f"⚠️  {key} is not '{expected}'")

    return all_ok


def check_db_paths():
    # Check that database paths are writable
    data_dir = Path.home() / "cognee-obsidimax" / "data"
    data_dir.mkdir(exist_ok=True)

    tmp_file = data_dir / "test_write.tmp"
    try:
        tmp_file.write_text("test")
        tmp_file.unlink()
        print("✓ Data directory writable")
        return True
    except Exception as e:
        print(f"✗ Data directory not writable: {e}")
        return False


def check_vault_access():
    vault = Path.home() / "ObsidiMax"
    if not vault.exists():
        print(f"✗ ObsidiMax vault not found at {vault}")
        return False

    # Check if we can list files
    try:
        count = len(list(vault.rglob("*.md")))
        print(f"✓ Vault accessible: {count} .md files found")
        return True
    except Exception as e:
        print(f"✗ Cannot access vault: {e}")
        return False


def check_gpu():
    try:
        result = subprocess.run(
            ["nvidia-smi"], capture_output=True, text=True, timeout=5
        )
        if "NVIDIA" in result.stdout:
            print("✓ NVIDIA GPU detected")
            return True
        else:
            print("⚠️  No NVIDIA GPU detected (using CPU)")
            return True
    except FileNotFoundError:
        print("⚠️  nvidia-smi not available")
        return True
    except Exception as e:
        print(f"⚠️  GPU check failed: {e}")
        return True


def main():
    print("=== System Configuration Check ===")
    print()

    checks = [
        ("Virtualenv", check_virtualenv),
        ("LLM Servers", check_llm_servers),
        (".env File", check_env_file),
        ("DB Path", check_db_paths),
        ("Vault Access", check_vault_access),
        ("GPU", check_gpu),
    ]

    all_ok = True

    for name, func in checks:
        print(f"Checking {name}...")
        ok = func()
        all_ok = all_ok and ok
        print()

    if all_ok:
        print("✅ All checks passed!")
        print("Run './start_parallel_servers.sh' if not already running,")
        print("then 'python ingest_dashboard.py'")
        print("Ingestion supports pause/resume: Press [q] to quit, [p] to pause")
    else:
        print("❌ Some checks failed")
        sys.exit(1)


if __name__ == "__main__":
    main()
