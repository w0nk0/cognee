#!/usr/bin/env python3
"""Reapply resilient summarize_text patch inside Cognee site-packages.

This patch makes chunk-level summary failures non-fatal by using
asyncio.gather(..., return_exceptions=True) and substituting an empty
fallback summary for failed chunks.
"""

from __future__ import annotations

import sys
from pathlib import Path


PATCH_IMPORT = "from dataclasses import dataclass\nfrom cognee.shared.logging_utils import get_logger\n"
PATCH_HELPERS = (
    "\n\nlogger = get_logger(__name__)\n\n"
    "@dataclass\n"
    "class _FallbackSummary:\n"
    '    """Fallback container for generated summaries."""\n\n'
    '    summary: str = ""\n'
)

OLD_GATHER_BLOCK = (
    "    chunk_summaries = await asyncio.gather(\n"
    "        *[LLMGateway.extract_summary(chunk.text, summarization_model) for chunk in data_chunks]\n"
    "    )\n"
)

NEW_GATHER_BLOCK = (
    "    raw_chunk_summaries = await asyncio.gather(\n"
    "        *[LLMGateway.extract_summary(chunk.text, summarization_model) for chunk in data_chunks],\n"
    "        return_exceptions=True,\n"
    "    )\n\n"
    "    chunk_summaries = []\n"
    "    for index, summary_result in enumerate(raw_chunk_summaries):\n"
    "        if isinstance(summary_result, Exception):\n"
    "            logger.warning(\n"
    '                "Skipping chunk summary due to LLM/validation error at index %s: %s",\n'
    "                index,\n"
    "                summary_result,\n"
    "            )\n"
    "            chunk_summaries.append(_FallbackSummary())\n"
    "        else:\n"
    "            chunk_summaries.append(summary_result)\n"
)


def patch_file(target: Path) -> str:
    if not target.exists():
        return "missing"

    text = target.read_text(encoding="utf-8")
    original = text

    if "return_exceptions=True" in text and "_FallbackSummary" in text:
        return "already-patched"

    if "from cognee.shared.logging_utils import get_logger\n" not in text:
        text = text.replace("import asyncio\n", f"import asyncio\n{PATCH_IMPORT}")

    text = text.replace(
        "logger = logging.getLogger(__name__)", "logger = get_logger(__name__)"
    )

    if "_FallbackSummary" not in text:
        anchor = "from cognee.tasks.summarization.models import TextSummary\n"
        if anchor in text:
            text = text.replace(anchor, f"{anchor}{PATCH_HELPERS}\n")

    if OLD_GATHER_BLOCK in text:
        text = text.replace(OLD_GATHER_BLOCK, NEW_GATHER_BLOCK)
    elif "return_exceptions=True" not in text:
        return "unrecognized"

    if text != original:
        target.write_text(text, encoding="utf-8")
        return "patched"
    return "already-patched"


def main() -> int:
    repo_root = Path(__file__).resolve().parents[1]
    candidates = [
        repo_root
        / ".venv"
        / "lib"
        / "python3.14"
        / "site-packages"
        / "cognee"
        / "tasks"
        / "summarization"
        / "summarize_text.py",
        repo_root
        / ".venv"
        / "lib64"
        / "python3.14"
        / "site-packages"
        / "cognee"
        / "tasks"
        / "summarization"
        / "summarize_text.py",
    ]

    results = {}
    for path in candidates:
        results[str(path)] = patch_file(path)

    for path, status in results.items():
        print(f"{status:16} {path}")

    if any(status == "unrecognized" for status in results.values()):
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
