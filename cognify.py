#!/usr/bin/env python3
"""
Run Cognee cognify to build the knowledge graph with web dashboard.
Run this after ingest_smart.py

Press Ctrl+C to interrupt - the process will save progress and can be resumed.
"""

# CRITICAL: Remove Kuzu lock BEFORE any imports that might touch the database
import sys
from pathlib import Path

BASE_DIR = Path(__file__).parent
sys.path.insert(0, str(BASE_DIR))

# Aggressively remove lock before any database imports
from database_manager import force_remove_kuzu_lock, register_lock_cleanup

_lock_result = force_remove_kuzu_lock()
if _lock_result["removed"]:
    print(f"[Startup] {_lock_result['message']}")

# Register cleanup handlers
register_lock_cleanup()

import asyncio
import json
import os
import signal
import threading
import time
import traceback
from typing import Any
from datetime import datetime
from pydantic import BaseModel

from runtime_env import get_runtime_settings, load_project_env
from database_manager import ensure_kuzu_unlocked

for lib_dir in (BASE_DIR / ".venv" / "lib", BASE_DIR / ".venv" / "lib64"):
    if not lib_dir.exists():
        continue
    candidates = sorted(lib_dir.glob("python*/site-packages"), reverse=True)
    if candidates:
        sys.path.insert(0, str(candidates[0]))
        break

load_project_env()
RUNTIME = get_runtime_settings()
DATASET_NAME = RUNTIME["dataset_name"]
STATUS_FILE = BASE_DIR / "cognify_status.json"
CHECKPOINT_FILE = BASE_DIR / "cognify_checkpoint.json"
ACTIVITY_LOG_FILE = BASE_DIR / "activity_log.jsonl"

# Global flag for interrupt
interrupted = False


def write_activity_log(event_type: str, message: str, file: str | None = None) -> None:
    """Write an activity event to the JSONL log file."""
    event = {
        "timestamp": datetime.now().isoformat(),
        "type": event_type,
        "message": message,
        "file": file,
    }
    try:
        with open(ACTIVITY_LOG_FILE, "a") as f:
            f.write(json.dumps(event) + "\n")
            f.flush()
            os.fsync(f.fileno())
    except Exception as e:
        print(f"Warning: Failed to write activity log: {e}")


def write_status(stage, stats, interrupted_flag=False):
    """Write current status to JSON file for the dashboard to read"""
    stats = dict(stats)
    stats.setdefault(
        "last_processed_file", "Last processed file unavailable (cognify in progress)"
    )
    status = {
        "stage": stage,
        "timestamp": time.time(),
        "stats": stats,
        "interrupted": interrupted_flag,
    }
    # Write to temp file then atomically replace for data integrity
    tmp_path = STATUS_FILE.with_suffix(".json.tmp")
    with open(tmp_path, "w") as f:
        json.dump(status, f)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp_path, STATUS_FILE)
    # Also sync directory to ensure file is visible immediately
    try:
        dir_fd = os.open(BASE_DIR, os.O_RDONLY | os.O_DIRECTORY)
        os.fsync(dir_fd)
        os.close(dir_fd)
    except Exception:
        pass


def write_checkpoint(data_items_processed):
    """Save checkpoint for resume capability"""
    checkpoint = {
        "timestamp": time.time(),
        "data_items_processed": data_items_processed,
    }
    with open(CHECKPOINT_FILE, "w") as f:
        json.dump(checkpoint, f)


def apply_lenient_summarization_model() -> None:
    """Reduce hard-failures when local LLM emits empty JSON objects."""

    class LenientSummarizedContent(BaseModel):
        summary: str = ""
        description: str = ""

    try:
        from cognee.modules.cognify.config import get_cognify_config

        config = get_cognify_config()
        config.summarization_model = LenientSummarizedContent
    except Exception as exc:
        write_activity_log(
            "warning", f"Unable to apply lenient summarization model: {exc}"
        )


def get_lance_stats():
    """Get stats from LanceDB"""
    stats: dict[str, Any] = {
        "documents": 0,
        "chunks": 0,
        "entities": 0,
        "entity_types": 0,
        "relationships": 0,
        "last_processed_file": "No documents processed by cognify yet",
    }
    try:
        import lancedb

        db_path = None
        for lib_dir in (BASE_DIR / ".venv" / "lib", BASE_DIR / ".venv" / "lib64"):
            candidates = sorted(lib_dir.glob("python*/site-packages"), reverse=True)
            if not candidates:
                continue
            maybe = (
                candidates[0]
                / "cognee"
                / ".cognee_system"
                / "databases"
                / "cognee.lancedb"
            )
            if maybe.exists():
                db_path = maybe
                break
        if db_path is None:
            return stats
        if not db_path.exists():
            return stats

        db = lancedb.connect(str(db_path))
        try:
            if "TextDocument_name.lance" in os.listdir(db_path):
                documents_table = db.open_table("TextDocument_name")
                stats["documents"] = documents_table.count_rows()
                stats["last_processed_file"] = _extract_last_document_name(
                    documents_table
                )
            if "DocumentChunk_text.lance" in os.listdir(db_path):
                stats["chunks"] = db.open_table("DocumentChunk_text").count_rows()
            if "Entity_name.lance" in os.listdir(db_path):
                stats["entities"] = db.open_table("Entity_name").count_rows()
            if "EntityType_name.lance" in os.listdir(db_path):
                stats["entity_types"] = db.open_table("EntityType_name").count_rows()
            if "EdgeType_relationship_name.lance" in os.listdir(db_path):
                stats["relationships"] = db.open_table(
                    "EdgeType_relationship_name"
                ).count_rows()
        finally:
            del db
    except Exception as e:
        stats["error"] = str(e)
        stats["last_processed_file"] = (
            f"Last processed file unavailable ({e.__class__.__name__})"
        )
    return stats


def _extract_last_document_name(documents_table) -> str:
    """Best-effort extraction of a meaningful last processed document name."""
    candidates: list[dict[str, Any]] = []
    methods = [
        lambda: documents_table.to_arrow().to_pylist(),
        lambda: documents_table.to_pandas().to_dict("records"),
    ]

    for method in methods:
        try:
            rows = method() or []
            if rows:
                candidates = rows
                break
        except Exception:
            continue

    if not candidates:
        return "Last processed file unavailable (no readable document rows)"

    # Choose the last row as best-effort recency.
    row = candidates[-1]
    for key in ("name", "source", "path", "file_path", "id"):
        value = row.get(key)
        if value:
            return str(value)

    return "Last processed file unavailable (no filename field in document rows)"


def status_monitor():
    """Background thread to update status file"""
    global interrupted
    last_stage = None
    while True:
        stats: dict[str, Any] = get_lance_stats()

        # Determine stage based on stats
        if stats.get("error"):
            stage = "Error"
        elif interrupted:
            stage = "Interrupted (can resume)"
        elif stats["relationships"] > 0:
            stage = "Completed"
        elif stats["entities"] > 0:
            stage = "Extracting Entities"
        elif stats["chunks"] > 0:
            stage = "Processing Documents"
        elif stats["documents"] > 0:
            stage = "Loading Documents"
        else:
            stage = "Initializing"

        # Log stage changes to activity log
        if stage != last_stage:
            if stage in (
                "Loading Documents",
                "Processing Documents",
                "Extracting Entities",
            ):
                write_activity_log("cognify_stage", f"Stage changed to: {stage}")
            last_stage = stage

        write_status(stage, stats, interrupted)
        time.sleep(2)


async def cognify_main():
    global interrupted

    load_project_env()
    write_activity_log("cognify_start", "Starting cognify main process")

    # Ensure Kuzu database is unlocked before starting
    unlock_result = ensure_kuzu_unlocked(BASE_DIR)
    if unlock_result["removed"]:
        print(f"Database lock handled: {unlock_result['message']}")
    elif unlock_result["lock_existed"] and not unlock_result["success"]:
        print(f"Warning: {unlock_result['message']}")

    import cognee

    apply_lenient_summarization_model()

    pre_stats: dict[str, Any] = get_lance_stats()
    if pre_stats.get("documents", 0) == 0:
        pre_stats["error"] = "No ingested documents found for cognify"
        write_status("Failed (empty-input)", pre_stats, False)
        write_activity_log("error", "No ingested documents found for cognify")
        print("✗ No ingested documents found. Run ingest first.")
        return 1

    doc_count = pre_stats.get("documents", 0)
    write_activity_log("cognify_stage", f"Found {doc_count} documents to process")
    print("Building knowledge graph...")
    print("This will take time (depends on note count).")
    print("Press Ctrl+C to interrupt - progress will be saved.")
    print("Progress: open cognify_dashboard.html in a browser\n")

    # Check for checkpoint
    checkpoint_data = None
    if CHECKPOINT_FILE.exists():
        try:
            with open(CHECKPOINT_FILE, "r") as f:
                checkpoint_data = json.load(f)
            print(f"Found checkpoint from {time.ctime(checkpoint_data['timestamp'])}")
            print("Resuming from previous run...\n")
            write_activity_log("cognify_stage", "Resuming from checkpoint")
        except:
            pass

    # Start status monitor thread
    monitor_thread = threading.Thread(target=status_monitor, daemon=True)
    monitor_thread.start()

    try:
        write_activity_log(
            "cognify_stage",
            "Processing documents and extracting entities (incremental/hash-aware)",
        )
        await cognee.cognify(datasets=DATASET_NAME, incremental_loading=True)

        # Success - clear checkpoint
        if CHECKPOINT_FILE.exists():
            CHECKPOINT_FILE.unlink()

    except KeyboardInterrupt:
        interrupted = True
        print("\n\nInterrupted! Progress has been saved.")
        print("You can resume by running this script again.")
        print("The graph will continue from where it left off.\n")

        # Write checkpoint with current stats
        stats = get_lance_stats()
        write_checkpoint(stats.get("documents", 0))
        write_status("Interrupted (can resume)", stats, True)
        write_activity_log("error", "Cognify interrupted by user")

        # Don't raise - just exit cleanly
        return 130
    except Exception as e:
        stats: dict[str, Any] = get_lance_stats()
        stats["error"] = str(e)
        write_status("Error", stats, False)
        write_activity_log("error", f"Cognify failed: {e}")
        print("\n✗ Cognify failed:")
        print(str(e))
        print(traceback.format_exc())
        return 1

    # Final status update
    stats: dict[str, Any] = get_lance_stats()
    final_docs = stats.get("documents", 0)
    final_entities = stats.get("entities", 0)
    final_relationships = stats.get("relationships", 0)

    if stats.get("documents", 0) == 0 or (
        stats.get("entities", 0) == 0 and stats.get("relationships", 0) == 0
    ):
        stats["error"] = "Cognify produced empty graph output"
        write_status("Failed (empty-result)", stats)
        write_activity_log("error", "Cognify produced empty graph output")
        print("\n✗ Cognify completed but produced no graph content.")
        return 1

    write_status("Completed", stats)
    write_activity_log(
        "cognify_complete",
        f"Knowledge graph built: {final_docs} docs, {final_entities} entities, {final_relationships} relationships",
    )
    print("\n✓ Knowledge graph built!")
    print("\nNext steps:")
    print("  1. Export graph: python export_graph.py")
    print("  2. Visualize: open visualize.html")
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(cognify_main()))
