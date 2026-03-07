#!/usr/bin/env python3
"""Shared runtime configuration for local scripts."""

import os
from pathlib import Path
from urllib.parse import urlparse

PROJECT_ROOT = Path(__file__).resolve().parent


def load_project_env() -> Path:
    """Load .env from project root without overriding existing env vars."""
    env_path = PROJECT_ROOT / ".env"
    if not env_path.exists():
        return env_path

    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        os.environ.setdefault(key, value)

    return env_path


def _endpoint_to_models_url(endpoint: str) -> str:
    endpoint = endpoint.rstrip("/")
    if endpoint.endswith("/v1"):
        return f"{endpoint}/models"
    return f"{endpoint}/v1/models"


def get_runtime_settings() -> dict:
    """Return canonical runtime settings with sane defaults."""
    load_project_env()

    llm_endpoint = os.getenv("LLM_ENDPOINT", "http://localhost:8080/v1")
    embedding_endpoint = os.getenv("EMBEDDING_ENDPOINT", "http://localhost:8090/v1")
    dataset_name = os.getenv("COGNEE_DATASET", "obsidimax")

    vault_default = str(Path.home() / "ObsidiMax")
    vault_path = Path(os.getenv("OBSIDIAN_VAULT_PATH", vault_default))

    llm_host = urlparse(llm_endpoint).netloc or llm_endpoint
    embedding_host = urlparse(embedding_endpoint).netloc or embedding_endpoint

    return {
        "project_root": PROJECT_ROOT,
        "dataset_name": dataset_name,
        "vault_path": vault_path,
        "llm_endpoint": llm_endpoint,
        "embedding_endpoint": embedding_endpoint,
        "llm_models_url": _endpoint_to_models_url(llm_endpoint),
        "embedding_models_url": _endpoint_to_models_url(embedding_endpoint),
        "llm_host": llm_host,
        "embedding_host": embedding_host,
    }
