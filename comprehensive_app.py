#!/usr/bin/env python3
"""
Cognee Knowledge Graph - Comprehensive Application
All-in-one GUI for ingestion, cognify, and search functionality
"""

import os
import sys

# CRITICAL: Remove Kuzu lock at module import time, before any database operations
from pathlib import Path

BASE_DIR = Path(__file__).parent
sys.path.insert(0, str(BASE_DIR))
from database_manager import force_remove_kuzu_lock, register_lock_cleanup

# Aggressively remove lock on module load
_lock_cleanup_result = force_remove_kuzu_lock()
if _lock_cleanup_result["removed"]:
    print(f"[Startup Lock Check] {_lock_cleanup_result['message']}")

# Register cleanup handlers for shutdown
register_lock_cleanup()

import json
import asyncio
import inspect
import sqlite3
import subprocess
import threading
import time
from collections import deque
from datetime import datetime
from http.server import HTTPServer, SimpleHTTPRequestHandler
import socketserver
import webbrowser
from urllib.parse import parse_qs

from runtime_env import get_runtime_settings, load_project_env
from database_manager import ensure_kuzu_unlocked

DATA_DIR = Path(__file__).parent
GRAPH_DATA_FILE = DATA_DIR / "graph_data.json"
INGEST_STATUS_FILE = DATA_DIR / "ingest_status.json"
COGNIFY_STATUS_FILE = DATA_DIR / "cognify_status.json"
INGEST_MANIFEST_FILE = DATA_DIR / "ingest_manifest.json"
ACTIVITY_LOG_FILE = DATA_DIR / "activity_log.jsonl"
load_project_env()
RUNTIME = get_runtime_settings()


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


def read_activity_log(limit: int = 20) -> list[dict]:
    """Read recent activity events from the JSONL log file."""
    if not ACTIVITY_LOG_FILE.exists():
        return []
    try:
        events = []
        with open(ACTIVITY_LOG_FILE, "r") as f:
            for line in f:
                line = line.strip()
                if line:
                    try:
                        events.append(json.loads(line))
                    except json.JSONDecodeError:
                        continue
        # Return most recent first
        return list(reversed(events[-limit:]))
    except Exception as e:
        print(f"Warning: Failed to read activity log: {e}")
        return []


def _find_site_packages():
    """Find local .venv site-packages across lib/lib64 and Python versions."""
    candidates = []
    for lib_dir in (DATA_DIR / ".venv" / "lib", DATA_DIR / ".venv" / "lib64"):
        if not lib_dir.exists():
            continue
        candidates.extend(sorted(lib_dir.glob("python*/site-packages"), reverse=True))
    return candidates[0] if candidates else None


def _get_python_executable():
    venv_python = DATA_DIR / ".venv" / "bin" / "python"
    if venv_python.exists():
        return str(venv_python)
    return sys.executable


VENV_PATH = _find_site_packages()
if VENV_PATH is not None:
    COGNEE_DB_DIR = VENV_PATH / "cognee" / ".cognee_system" / "databases"
    DB_PATH = COGNEE_DB_DIR / "cognee_db"
    sys.path.insert(0, str(VENV_PATH))
else:
    COGNEE_DB_DIR = None
    DB_PATH = DATA_DIR / "cognee_db"

PYTHON_EXECUTABLE = _get_python_executable()

# Process tracking
ingest_process = None
cognify_process = None
ingest_output_tail = deque(maxlen=120)
cognify_output_tail = deque(maxlen=120)
ingest_status = {
    "running": False,
    "progress": 0,
    "status": "Idle",
    "total": 0,
    "processed": 0,
}
cognify_status = {
    "running": False,
    "progress": 0,
    "status": "Idle",
    "total": 0,
    "processed": 0,
}
export_lock = threading.Lock()
shutdown_hooks = []
shutdown_lock = threading.Lock()
shutdown_requested = False
app_http_server = None


def _terminate_process(process, name, timeout=5):
    if process is None:
        return None

    try:
        if process.poll() is None:
            print(f"Stopping {name} process...")
            process.terminate()
            process.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        print(f"{name} did not terminate in time, killing...")
        process.kill()
        process.wait(timeout=2)
    except Exception as exc:
        print(f"Warning: failed to stop {name}: {exc}")

    return None


def stop_background_processes():
    """Stop app-managed worker processes to prevent orphans."""
    global ingest_process, cognify_process
    ingest_process = _terminate_process(ingest_process, "ingest")
    cognify_process = _terminate_process(cognify_process, "cognify")


def register_shutdown_hook(hook):
    """Register callback executed during full system shutdown."""
    if callable(hook):
        shutdown_hooks.append(hook)


def _shutdown_system_async():
    """Stop workers, launcher-managed services, then web server."""
    global shutdown_requested

    with shutdown_lock:
        if shutdown_requested:
            return
        shutdown_requested = True

    time.sleep(0.15)
    stop_background_processes()

    for hook in list(shutdown_hooks):
        try:
            hook()
        except Exception as exc:
            print(f"Warning: shutdown hook failed: {exc}")

    server = app_http_server
    if server is not None:
        try:
            server.shutdown()
        except Exception as exc:
            print(f"Warning: server shutdown failed: {exc}")


def _graph_lists(graph_data):
    nodes = graph_data.get("nodes")
    edges = graph_data.get("edges")

    if not isinstance(nodes, list):
        nodes = graph_data.get("entities", [])
    if not isinstance(edges, list):
        edges = graph_data.get("relationships", [])

    return nodes, edges


def get_graph_stats():
    if not GRAPH_DATA_FILE.exists():
        return {"nodes": 0, "edges": 0}

    try:
        with open(GRAPH_DATA_FILE, "r") as f:
            graph_data = json.load(f)
        nodes, edges = _graph_lists(graph_data)
        return {"nodes": len(nodes), "edges": len(edges)}
    except Exception:
        return {"nodes": 0, "edges": 0}


def _drain_stream(stream, output_tail):
    """Drain subprocess output to avoid PIPE deadlocks and keep recent lines."""
    try:
        for line in iter(stream.readline, ""):
            clean = line.rstrip()
            if clean:
                output_tail.append(clean)
                print(clean)
    finally:
        try:
            stream.close()
        except Exception:
            pass


def _tail_text(output_tail, limit=8):
    if not output_tail:
        return ""
    return "\n".join(list(output_tail)[-limit:])


def _read_json_file(path: Path):
    """Read JSON file ensuring fresh data from disk."""
    if not path.exists():
        return None
    try:
        # Open with low-level flag to bypass OS cache if possible
        with open(path, "r") as f:
            # Force any pending writes to disk before reading
            try:
                fd = os.open(path, os.O_RDONLY)
                os.fsync(fd)
                os.close(fd)
            except Exception:
                pass
            return json.load(f)
    except Exception:
        return None


def _ingest_config_payload() -> dict[str, str]:
    return {
        "OBSIDIAN_VAULT_PATH": os.getenv(
            "OBSIDIAN_VAULT_PATH", str(RUNTIME["vault_path"])
        ),
        "COGNEE_DATASET": os.getenv("COGNEE_DATASET", RUNTIME["dataset_name"]),
        "LLM_ENDPOINT": os.getenv("LLM_ENDPOINT", RUNTIME["llm_endpoint"]),
        "EMBEDDING_ENDPOINT": os.getenv(
            "EMBEDDING_ENDPOINT", RUNTIME["embedding_endpoint"]
        ),
    }


def get_ingest_details():
    global ingest_process
    artifact = _read_json_file(INGEST_STATUS_FILE) or {}

    artifact_running = bool(artifact.get("running", False))
    process_running = ingest_process is not None and ingest_process.poll() is None
    running = process_running
    status_text = artifact.get("status", ingest_status.get("status", "Idle"))
    stage = artifact.get("stage", "idle")

    # Prevent stale persisted "running: true" from locking the UI when no process exists.
    if artifact_running and not process_running:
        running = False
        if stage not in {"completed", "failed", "stopped", "idle"}:
            stage = "idle"
        status_text = ingest_status.get("status", "Idle")
        if ingest_process is not None and ingest_process.poll() is not None:
            ingest_process = None

    total_files = int(artifact.get("total_files", ingest_status.get("total", 0)) or 0)
    processed_files = int(
        artifact.get("processed_files", ingest_status.get("processed", 0)) or 0
    )
    failed_files = int(artifact.get("failed_files", 0) or 0)
    progress_data = artifact.get("progress", {})
    if isinstance(progress_data, dict):
        progress_percent = int(
            progress_data.get("percent", ingest_status.get("progress", 0) or 0)
        )
    else:
        progress_percent = int(progress_data or ingest_status.get("progress", 0) or 0)

    return {
        "running": running,
        "stage": stage,
        "status": status_text,
        "progress": progress_percent,
        "total": total_files,
        "processed": processed_files,
        "total_files": total_files,
        "processed_files": processed_files,
        "failed_files": failed_files,
        "current_file": artifact.get("current_file"),
        "last_ingested_file": artifact.get(
            "last_ingested_file", "No file ingested yet"
        ),
        "last_changed_file": artifact.get("last_changed_file"),
        "mode": artifact.get("mode", "full"),
        "changed_files": int(artifact.get("changed_files", 0) or 0),
        "config": artifact.get("config", _ingest_config_payload()),
        "updated_at": artifact.get("updated_at"),
    }


def get_combined_ingestion_details():
    ingest = get_ingest_details()
    cognify = get_cognify_status()

    cognify_counts = (
        cognify.get("counts", {}) if isinstance(cognify.get("counts"), dict) else {}
    )
    cognify_processed = int(
        cognify.get("processed", cognify_counts.get("documents", 0)) or 0
    )
    cognify_total = int(cognify.get("total", cognify_processed) or cognify_processed)
    cognify_current_file = (
        cognify.get("current_file")
        or cognify.get("last_processed_file")
        or "Last processed file unavailable (cognify has not started)"
    )
    cognify_stage = cognify.get("stage") or cognify.get("status") or "cognify"

    if ingest.get("running"):
        combined_stage = f"stage1:{ingest.get('stage', 'ingesting')}"
        combined_status = ingest.get("status", "Ingestion running")
        total_files = int(ingest.get("total_files", 0) or 0)
        processed_files = int(ingest.get("processed_files", 0) or 0)
        failed_files = int(ingest.get("failed_files", 0) or 0)
        current_file = ingest.get("current_file")
    elif cognify.get("running"):
        combined_stage = f"stage2:{cognify_stage}"
        combined_status = cognify.get("status", "Cognify running")
        total_files = cognify_total
        processed_files = cognify_processed
        failed_files = 0
        current_file = cognify_current_file
    elif (
        "error" in str(ingest.get("status", "")).lower()
        or "failed" in str(ingest.get("status", "")).lower()
    ):
        combined_stage = "failed"
        combined_status = ingest.get("status", "Failed")
        total_files = int(ingest.get("total_files", 0) or 0)
        processed_files = int(ingest.get("processed_files", 0) or 0)
        failed_files = int(ingest.get("failed_files", 0) or 0)
        current_file = ingest.get("current_file")
    else:
        combined_stage = "idle"
        combined_status = cognify.get("status", ingest.get("status", "Idle"))
        total_files = int(ingest.get("total_files", 0) or 0)
        processed_files = int(ingest.get("processed_files", 0) or 0)
        failed_files = int(ingest.get("failed_files", 0) or 0)
        current_file = ingest.get("current_file")

    return {
        "running": bool(ingest.get("running") or cognify.get("running")),
        "stage": combined_stage,
        "status": combined_status,
        "total_files": total_files,
        "processed_files": processed_files,
        "failed_files": failed_files,
        "current_file": current_file,
        "last_ingested_file": ingest.get("last_ingested_file", "No file ingested yet"),
        "last_processed_file": cognify.get(
            "last_processed_file",
            "Last processed file unavailable (cognify has not started)",
        ),
        "counts": cognify_counts,
        "config": ingest.get("config", _ingest_config_payload()),
        "mode": ingest.get("mode", "full"),
        "changed_files": int(ingest.get("changed_files", 0) or 0),
        "last_changed_file": ingest.get("last_changed_file"),
        "ingest": ingest,
        "cognify": cognify,
        "updated_at": datetime.now().isoformat(),
    }


def get_lance_stats():
    """Get current stats from LanceDB"""
    stats = {
        "documents": 0,
        "chunks": 0,
        "entities": 0,
        "entity_types": 0,
        "relationships": 0,
    }

    try:
        import lancedb

        if COGNEE_DB_DIR is None:
            return stats
        db_path = COGNEE_DB_DIR / "cognee.lancedb"
        if not db_path.exists():
            return stats

        db = lancedb.connect(str(db_path))

        try:
            tables = os.listdir(db_path)

            if "TextDocument_name.lance" in tables:
                stats["documents"] = db.open_table("TextDocument_name").count_rows()

            if "DocumentChunk_text.lance" in tables:
                stats["chunks"] = db.open_table("DocumentChunk_text").count_rows()

            if "Entity_name.lance" in tables:
                stats["entities"] = db.open_table("Entity_name").count_rows()

            if "EntityType_name.lance" in tables:
                stats["entity_types"] = db.open_table("EntityType_name").count_rows()

            if "EdgeType_relationship_name.lance" in tables:
                stats["relationships"] = db.open_table(
                    "EdgeType_relationship_name"
                ).count_rows()

        finally:
            del db

    except Exception as e:
        print(f"Error getting stats: {e}")

    return stats


def get_central_nodes():
    """Get nodes with most connections (central nodes) from graph data"""
    if not GRAPH_DATA_FILE.exists():
        return []

    try:
        with open(GRAPH_DATA_FILE, "r") as f:
            graph_data = json.load(f)

        nodes, edges = _graph_lists(graph_data)
        node_connections = {}

        for entity in nodes:
            entity_id = entity.get("id")
            if not entity_id:
                continue
            node_connections[entity_id] = node_connections.get(entity_id, 0)

        for rel in edges:
            source = rel.get("source")
            target = rel.get("target")
            if not source or not target:
                continue

            node_connections[source] = node_connections.get(source, 0) + 1
            node_connections[target] = node_connections.get(target, 0) + 1

        sorted_nodes = sorted(
            node_connections.items(), key=lambda x: x[1], reverse=True
        )

        top_nodes = []
        entity_map = {e.get("id"): e for e in nodes if e.get("id")}

        for node_id, connections in sorted_nodes[:10]:
            if node_id in entity_map:
                entity = entity_map[node_id]
                top_nodes.append(
                    {
                        "id": node_id,
                        "name": entity.get("name", node_id),
                        "type": entity.get("type", entity.get("entity_type", "Entity")),
                        "connections": connections,
                        "details": (
                            entity.get("summary", entity.get("description", ""))[:150]
                            + "..."
                        ),
                    }
                )

        return top_nodes

    except Exception as e:
        print(f"Error getting central nodes: {e}")
        return []


def execute_cognee_query(query_text):
    """Execute a query using Cognee's search functionality"""

    def _await_in_thread(awaitable):
        result_value = None
        result_error = None

        def _runner():
            nonlocal result_value, result_error
            loop = asyncio.new_event_loop()
            try:
                asyncio.set_event_loop(loop)
                result_value = loop.run_until_complete(awaitable)
            except Exception as exc:
                result_error = exc
            finally:
                loop.close()
                asyncio.set_event_loop(None)

        thread = threading.Thread(target=_runner, daemon=True)
        thread.start()
        thread.join()

        if result_error is not None:
            raise result_error
        return result_value

    try:
        import cognee
        from cognee import SearchType

        results = cognee.search(query_text, query_type=SearchType.GRAPH_COMPLETION)
        if inspect.isawaitable(results):
            # Always use thread-based execution to avoid event loop conflicts
            results = _await_in_thread(results)

        if results is None:
            return []

        if isinstance(results, dict):
            iterable_results = [results]
        elif isinstance(results, (list, tuple)):
            iterable_results = list(results)
        else:
            try:
                iterable_results = list(results)
            except TypeError:
                iterable_results = [results]

        processed_results = []

        for result in iterable_results:
            if isinstance(result, dict):
                result_id = result.get("id", "")
                result_text = result.get("text", str(result))
                result_score = result.get("score", 0.0)
                result_type = result.get("type", "unknown")
            elif isinstance(result, tuple) and len(result) == 2:
                result_id, result_text = result
                result_score = 0.0
                result_type = "unknown"
            else:
                result_id = getattr(result, "id", "")
                result_text = getattr(result, "text", str(result))
                result_score = getattr(result, "score", 0.0)
                result_type = getattr(result, "type", "unknown")

            processed_results.append(
                {
                    "id": str(result_id),
                    "text": str(result_text),
                    "score": float(result_score),
                    "type": str(result_type),
                }
            )

        return processed_results

    except Exception as e:
        print(f"Error executing query: {e}")
        import traceback

        print(traceback.format_exc())
        return []


def run_ingest_process(mode: str = "incremental"):
    """Run ingestion process in background"""
    global ingest_process, ingest_status

    try:
        write_activity_log("ingest_start", f"Starting ingest in {mode} mode")
        ingest_status = {
            "running": True,
            "progress": 0,
            "status": (
                "Resuming incremental ingestion (new/changed files only)..."
                if mode == "incremental"
                else "Ingesting documents..."
            ),
            "total": 0,
            "processed": 0,
        }
        ingest_output_tail.clear()

        cmd = [PYTHON_EXECUTABLE, "ingest.py", "--yes"]
        if mode == "incremental":
            cmd.append("--incremental")

        ingest_process = subprocess.Popen(
            cmd,
            cwd=DATA_DIR,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
        )

        out_thread = threading.Thread(
            target=_drain_stream,
            args=(ingest_process.stdout, ingest_output_tail),
            daemon=True,
        )
        err_thread = threading.Thread(
            target=_drain_stream,
            args=(ingest_process.stderr, ingest_output_tail),
            daemon=True,
        )
        out_thread.start()
        err_thread.start()

        ingest_process.wait()
        out_thread.join(timeout=1)
        err_thread.join(timeout=1)

        if ingest_process.returncode == 0:
            artifact = _read_json_file(INGEST_STATUS_FILE) or {}
            artifact_stage = str(artifact.get("stage", "")).lower()
            artifact_status = str(artifact.get("status", "")).strip()

            if artifact_stage == "failed" or "failed" in artifact_status.lower():
                ingest_status = {
                    "running": False,
                    "progress": int(
                        (artifact.get("progress") or {}).get("percent", 0)
                        if isinstance(artifact.get("progress"), dict)
                        else 0
                    ),
                    "status": artifact_status or "Ingestion failed",
                    "total": int(artifact.get("total_files", 0) or 0),
                    "processed": int(artifact.get("processed_files", 0) or 0),
                }
                write_activity_log("error", ingest_status["status"])
                return

            ingest_status = {
                "running": False,
                "progress": 100,
                "status": artifact_status or "Ingestion complete",
                "total": int(artifact.get("total_files", 0) or 0),
                "processed": int(artifact.get("processed_files", 0) or 0),
            }
            write_activity_log("ingest_complete", f"Ingestion completed in {mode} mode")
        else:
            error_tail = _tail_text(ingest_output_tail)
            status_text = "Ingestion failed"
            if error_tail:
                status_text = f"Ingestion failed: {error_tail.splitlines()[-1][:180]}"
            ingest_status = {
                "running": False,
                "progress": 0,
                "status": status_text,
                "total": 0,
                "processed": 0,
            }
            write_activity_log("error", status_text)

    except Exception as e:
        print(f"Ingestion error: {e}")
        write_activity_log("error", f"Ingestion error: {str(e)}")
        ingest_status = {
            "running": False,
            "progress": 0,
            "status": f"Error: {str(e)}",
            "total": 0,
            "processed": 0,
        }


def run_cognify_process():
    """Run cognify process in background"""
    global cognify_process, cognify_status

    try:
        if ingest_status.get("running"):
            cognify_status = {
                "running": False,
                "progress": 0,
                "status": "Cognify blocked: ingestion still running",
                "total": 0,
                "processed": 0,
            }
            write_activity_log("error", "Cognify blocked: ingestion still running")
            return

        write_activity_log("cognify_start", "Starting cognify process")

        # Ensure Kuzu database is unlocked before starting
        unlock_result = ensure_kuzu_unlocked(DATA_DIR)
        if unlock_result["removed"]:
            print(f"Database lock handled: {unlock_result['message']}")
        elif unlock_result["lock_existed"] and not unlock_result["success"]:
            print(f"Warning: {unlock_result['message']}")

        cognify_status = {
            "running": True,
            "progress": 0,
            "status": "Building knowledge graph...",
            "total": 0,
            "processed": 0,
        }
        cognify_output_tail.clear()

        status_file = COGNIFY_STATUS_FILE
        if status_file.exists():
            status_file.unlink()

        cognify_process = subprocess.Popen(
            [PYTHON_EXECUTABLE, "cognify.py"],
            cwd=DATA_DIR,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
        )

        out_thread = threading.Thread(
            target=_drain_stream,
            args=(cognify_process.stdout, cognify_output_tail),
            daemon=True,
        )
        err_thread = threading.Thread(
            target=_drain_stream,
            args=(cognify_process.stderr, cognify_output_tail),
            daemon=True,
        )
        out_thread.start()
        err_thread.start()

        # Don't wait here - let the process run and monitor status separately

    except Exception as e:
        print(f"Cognify error: {e}")
        write_activity_log("error", f"Cognify error: {str(e)}")
        cognify_status = {
            "running": False,
            "progress": 0,
            "status": f"Error: {str(e)}",
            "total": 0,
            "processed": 0,
        }


def get_cognify_status():
    """Check if cognify process is still running and get its status"""
    global cognify_process, cognify_status
    fallback_last_processed = (
        "Last processed file unavailable (cognify has not started)"
    )

    # Check if process is still running
    if cognify_process is not None and cognify_process.poll() is None:
        # Process is running - read status from file
        status_file = COGNIFY_STATUS_FILE
        if status_file.exists():
            try:
                with open(status_file, "r") as f:
                    status_data = json.load(f)

                stats = status_data.get("stats", {})
                if not isinstance(stats, dict):
                    stats = {}
                doc_count = int(stats.get("documents", 0) or 0)
                chunks_count = int(stats.get("chunks", 0) or 0)
                entities_count = int(stats.get("entities", 0) or 0)
                relationships_count = int(stats.get("relationships", 0) or 0)
                last_processed_file = stats.get(
                    "last_processed_file",
                    "Last processed file unavailable (cognify in progress)",
                )
                current_file = (
                    status_data.get("current_file")
                    or stats.get("current_file")
                    or last_processed_file
                )
                counts_payload = {
                    "documents": doc_count,
                    "chunks": chunks_count,
                    "entities": entities_count,
                    "relationships": relationships_count,
                }

                # Determine progress based on stage
                stage = status_data.get("stage", "Processing")
                if stage == "Completed":
                    if stats.get("documents", 0) == 0 or (
                        stats.get("entities", 0) == 0
                        and stats.get("relationships", 0) == 0
                    ):
                        return {
                            "running": False,
                            "progress": 0,
                            "status": "Failed: completed with empty graph",
                            "stage": stage,
                            "total": doc_count,
                            "processed": doc_count,
                            "counts": counts_payload,
                            "current_file": current_file,
                            "last_processed_file": last_processed_file,
                        }
                    return {
                        "running": False,
                        "progress": 100,
                        "status": "Completed",
                        "stage": stage,
                        "total": doc_count,
                        "processed": doc_count,
                        "counts": counts_payload,
                        "current_file": current_file,
                        "last_processed_file": last_processed_file,
                    }
                elif stage == "Error" or stage.startswith("Failed"):
                    error_msg = stats.get("error") or _tail_text(
                        cognify_output_tail, limit=2
                    )
                    return {
                        "running": False,
                        "progress": 0,
                        "status": f"Error: {str(error_msg)[:200]}",
                        "stage": stage,
                        "total": doc_count,
                        "processed": doc_count,
                        "counts": counts_payload,
                        "current_file": current_file,
                        "last_processed_file": last_processed_file,
                    }
                elif stage == "Interrupted" or status_data.get("interrupted", False):
                    return {
                        "running": False,
                        "progress": 50,
                        "status": "Interrupted",
                        "stage": stage,
                        "total": doc_count,
                        "processed": doc_count,
                        "counts": counts_payload,
                        "current_file": current_file,
                        "last_processed_file": last_processed_file,
                    }
                else:
                    # Still processing - estimate progress
                    total_docs = 4720  # Expected total
                    progress = (
                        min(95, int((doc_count / total_docs) * 100))
                        if doc_count > 0
                        else 5
                    )
                    return {
                        "running": True,
                        "progress": progress,
                        "status": f"{stage} ({doc_count} docs)...",
                        "stage": stage,
                        "total": total_docs,
                        "processed": doc_count,
                        "counts": counts_payload,
                        "current_file": current_file,
                        "last_processed_file": last_processed_file,
                    }
            except Exception as e:
                print(f"Error reading cognify status: {e}")
                return {
                    "running": True,
                    "progress": 0,
                    "status": "Processing...",
                    "stage": "Processing",
                    "total": 0,
                    "processed": 0,
                    "counts": {
                        "documents": 0,
                        "chunks": 0,
                        "entities": 0,
                        "relationships": 0,
                    },
                    "current_file": fallback_last_processed,
                    "last_processed_file": fallback_last_processed,
                }
        else:
            return {
                "running": True,
                "progress": 0,
                "status": "Starting...",
                "stage": "Starting",
                "total": 0,
                "processed": 0,
                "counts": {
                    "documents": 0,
                    "chunks": 0,
                    "entities": 0,
                    "relationships": 0,
                },
                "current_file": "Last processed file unavailable (status pending)",
                "last_processed_file": "Last processed file unavailable (status pending)",
            }
    elif cognify_process is not None:
        # Process has finished - get return code
        returncode = cognify_process.returncode
        if returncode == 0 or returncode is None:
            # Try to read final stats from the status file
            status_file = COGNIFY_STATUS_FILE
            if status_file.exists():
                try:
                    with open(status_file, "r") as f:
                        status_data = json.load(f)
                    return {
                        "running": False,
                        "progress": 100,
                        "status": status_data.get("stage", "Completed"),
                        "stage": status_data.get("stage", "Completed"),
                        "total": status_data.get("stats", {}).get("documents", 0),
                        "processed": status_data.get("stats", {}).get("documents", 0),
                        "counts": {
                            "documents": int(
                                status_data.get("stats", {}).get("documents", 0) or 0
                            ),
                            "chunks": int(
                                status_data.get("stats", {}).get("chunks", 0) or 0
                            ),
                            "entities": int(
                                status_data.get("stats", {}).get("entities", 0) or 0
                            ),
                            "relationships": int(
                                status_data.get("stats", {}).get("relationships", 0)
                                or 0
                            ),
                        },
                        "current_file": status_data.get("stats", {}).get(
                            "current_file",
                            status_data.get("stats", {}).get(
                                "last_processed_file",
                                "Last processed file unavailable (no stats in final status)",
                            ),
                        ),
                        "last_processed_file": status_data.get("stats", {}).get(
                            "last_processed_file",
                            "Last processed file unavailable (no stats in final status)",
                        ),
                    }
                except:
                    pass
            return {
                "running": False,
                "progress": 100,
                "status": "Completed",
                "stage": "Completed",
                "total": 0,
                "processed": 0,
                "counts": {
                    "documents": 0,
                    "chunks": 0,
                    "entities": 0,
                    "relationships": 0,
                },
                "current_file": fallback_last_processed,
                "last_processed_file": fallback_last_processed,
            }
        else:
            error_tail = _tail_text(cognify_output_tail)
            status_text = f"Failed (exit code: {returncode})"
            if error_tail:
                status_text = f"Failed: {error_tail.splitlines()[-1][:200]}"
            return {
                "running": False,
                "progress": 0,
                "status": status_text,
                "stage": "Failed",
                "total": 0,
                "processed": 0,
                "counts": {
                    "documents": 0,
                    "chunks": 0,
                    "entities": 0,
                    "relationships": 0,
                },
                "current_file": fallback_last_processed,
                "last_processed_file": fallback_last_processed,
            }
    else:
        # No process ever started - return default
        status = dict(cognify_status)
        status.setdefault("stage", "idle")
        status.setdefault(
            "counts",
            {
                "documents": int(status.get("processed", 0) or 0),
                "chunks": 0,
                "entities": 0,
                "relationships": 0,
            },
        )
        status.setdefault("current_file", fallback_last_processed)
        status.setdefault("last_processed_file", fallback_last_processed)
        return status


def reset_and_restart_cognify():
    """Reset the database and restart cognify to process all documents from scratch"""
    global cognify_process, cognify_status, ingest_status

    try:
        # Ensure Kuzu database is unlocked before reset
        unlock_result = ensure_kuzu_unlocked(DATA_DIR)
        if unlock_result["removed"]:
            print(f"Database lock handled during reset: {unlock_result['message']}")

        # Stop existing process if running
        if cognify_process is not None and cognify_process.poll() is None:
            cognify_process.terminate()
            cognify_process.wait(timeout=5)

        # Clear the LanceDB data directory to force reprocessing
        import shutil

        if COGNEE_DB_DIR is None:
            raise RuntimeError("Cognee database directory not found in local .venv")
        lancedb_path = COGNEE_DB_DIR / "cognee.lancedb"
        if lancedb_path.exists():
            print(f"Clearing LanceDB data at {lancedb_path}")
            shutil.rmtree(lancedb_path)
            lancedb_path.mkdir(parents=True, exist_ok=True)

        # Reset pipeline runs in database
        conn = sqlite3.connect(str(DB_PATH))
        cursor = conn.cursor()
        cursor.execute("DELETE FROM pipeline_runs")
        conn.commit()
        conn.close()

        # Clear INGEST_STATUS_FILE
        if INGEST_STATUS_FILE.exists():
            INGEST_STATUS_FILE.unlink()
            print(f"Cleared ingest status file: {INGEST_STATUS_FILE}")

        # Clear INGEST_MANIFEST_FILE for clean incremental tracking
        if INGEST_MANIFEST_FILE.exists():
            INGEST_MANIFEST_FILE.unlink()
            print(f"Cleared ingest manifest file: {INGEST_MANIFEST_FILE}")

        # Reset in-memory ingest_status to default values
        ingest_status = {
            "running": False,
            "progress": 0,
            "status": "Idle",
            "total": 0,
            "processed": 0,
        }
        print("Reset ingest status to default values")

        # Clear activity log
        if ACTIVITY_LOG_FILE.exists():
            ACTIVITY_LOG_FILE.unlink()
            print(f"Cleared activity log file: {ACTIVITY_LOG_FILE}")

        print("Database reset complete. Starting fresh cognify...")

        # Write restart event to activity log
        write_activity_log("cognify_start", "Restarting Cognify (reset complete)")

        # Start cognify
        cognify_status = {
            "running": True,
            "progress": 0,
            "status": "Starting fresh cognify (reset complete)...",
            "total": 0,
            "processed": 0,
        }
        cognify_output_tail.clear()

        status_file = COGNIFY_STATUS_FILE
        if status_file.exists():
            status_file.unlink()

        cognify_process = subprocess.Popen(
            [PYTHON_EXECUTABLE, "cognify.py"],
            cwd=DATA_DIR,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
        )

        out_thread = threading.Thread(
            target=_drain_stream,
            args=(cognify_process.stdout, cognify_output_tail),
            daemon=True,
        )
        err_thread = threading.Thread(
            target=_drain_stream,
            args=(cognify_process.stderr, cognify_output_tail),
            daemon=True,
        )
        out_thread.start()
        err_thread.start()

    except Exception as e:
        print(f"Reset and restart error: {e}")
        write_activity_log("error", f"Reset and restart error: {str(e)}")
        cognify_status = {
            "running": False,
            "progress": 0,
            "status": f"Error: {str(e)}",
            "total": 0,
            "processed": 0,
        }


class MyHTTPRequestHandler(SimpleHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/":
            self.send_response(200)
            self.send_header("Content-type", "text/html")
            self.end_headers()

            with open("comprehensive_app.html", "r") as f:
                html_content = f.read()

            self.wfile.write(html_content.encode("utf-8"))

        elif self.path.startswith("/api/"):
            self.handle_api_request()
        else:
            super().do_GET()

    def do_POST(self):
        global cognify_process
        if self.path == "/api/query":
            content_length = int(self.headers["Content-Length"])
            post_data = self.rfile.read(content_length)

            try:
                data = json.loads(post_data.decode("utf-8"))
                query = data.get("query", "")

                if not query.strip():
                    self.send_error(400, "Query cannot be empty")
                    return

                results = execute_cognee_query(query)

                history_file = DATA_DIR / "query_history.json"
                history = []

                if history_file.exists():
                    with open(history_file, "r") as f:
                        history = json.load(f)

                history.append(
                    {
                        "query": query,
                        "timestamp": datetime.now().isoformat(),
                        "result_count": len(results),
                    }
                )

                history = history[-50:]

                with open(history_file, "w") as f:
                    json.dump(history, f)

                self.send_response(200)
                self.send_header("Content-type", "application/json")
                self.end_headers()
                self.wfile.write(
                    json.dumps({"results": results, "count": len(results)}).encode(
                        "utf-8"
                    )
                )

            except Exception as e:
                print(f"Query error: {e}")
                self.send_error(500, str(e))

        elif self.path == "/api/ingest":
            if not ingest_status["running"]:
                threading.Thread(
                    target=run_ingest_process,
                    kwargs={"mode": "incremental"},
                    daemon=True,
                ).start()

            self.send_response(200)
            self.send_header("Content-type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps(get_ingest_details()).encode("utf-8"))

        elif self.path == "/api/sync_changed":
            if not ingest_status["running"]:
                threading.Thread(
                    target=run_ingest_process,
                    kwargs={"mode": "incremental"},
                    daemon=True,
                ).start()

            self.send_response(200)
            self.send_header("Content-type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps(get_ingest_details()).encode("utf-8"))

        elif self.path == "/api/cognify":
            # Check if cognify is running (check process state)
            is_running = cognify_process is not None and cognify_process.poll() is None
            if not is_running and not ingest_status.get("running"):
                threading.Thread(target=run_cognify_process, daemon=True).start()

            self.send_response(200)
            self.send_header("Content-type", "application/json")
            self.end_headers()
            # Return current status
            status = get_cognify_status()
            self.wfile.write(json.dumps(status).encode("utf-8"))

        elif self.path == "/api/restart_cognify":
            # Reset and restart cognify from scratch
            cognify_process = None
            threading.Thread(target=reset_and_restart_cognify, daemon=True).start()

            self.send_response(200)
            self.send_header("Content-type", "application/json")
            self.end_headers()
            self.wfile.write(
                json.dumps(
                    {
                        "status": "restarting",
                        "message": "Resetting database and starting fresh cognify...",
                    }
                ).encode("utf-8")
            )

        elif self.path == "/api/stop_ingest":
            if ingest_status["running"] and ingest_process:
                try:
                    ingest_process.terminate()
                    ingest_process.wait(timeout=5)
                    ingest_status["running"] = False
                    ingest_status["status"] = "Ingestion stopped"
                except Exception as e:
                    print(f"Error stopping ingest: {e}")

            self.send_response(200)
            self.send_header("Content-type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps(get_ingest_details()).encode("utf-8"))

        elif self.path == "/api/stop_cognify":
            if cognify_status["running"] and cognify_process:
                try:
                    cognify_process.terminate()
                    cognify_process.wait(timeout=5)
                    cognify_status["running"] = False
                    cognify_status["status"] = "Cognify stopped"
                    cognify_process = None
                except Exception as e:
                    print(f"Error stopping cognify: {e}")
            else:
                cognify_status["running"] = False
                cognify_status["status"] = "Cognify stopped"
                cognify_process = None

            self.send_response(200)
            self.send_header("Content-type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps(cognify_status).encode("utf-8"))

        elif self.path == "/api/stop_system":
            self.send_response(200)
            self.send_header("Content-type", "application/json")
            self.end_headers()
            self.wfile.write(
                json.dumps(
                    {
                        "status": "stopping",
                        "message": "System shutdown initiated",
                    }
                ).encode("utf-8")
            )
            threading.Thread(target=_shutdown_system_async, daemon=True).start()
        else:
            self.send_error(404, "Not Found")

    def handle_api_request(self):
        # Strip query string from path for matching
        path = self.path.split("?")[0]
        query_string = self.path.split("?", 1)[1] if "?" in self.path else ""

        if path == "/api/history":
            history_file = DATA_DIR / "query_history.json"
            history = []

            if history_file.exists():
                with open(history_file, "r") as f:
                    history = json.load(f)

            self.send_response(200)
            self.send_header("Content-type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps(history).encode("utf-8"))

        elif path == "/api/stats":
            stats = get_lance_stats()
            graph_stats = get_graph_stats()
            stats["nodes"] = graph_stats["nodes"]
            stats["edges"] = graph_stats["edges"]
            stats.setdefault("entities", stats["nodes"])
            stats.setdefault("relationships", stats["edges"])
            self.send_response(200)
            self.send_header("Content-type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps(stats).encode("utf-8"))

        elif path == "/api/central_nodes":
            nodes = get_central_nodes()
            self.send_response(200)
            self.send_header("Content-type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps(nodes).encode("utf-8"))

        elif path == "/api/ingest_status":
            self.send_response(200)
            self.send_header("Content-type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps(get_ingest_details()).encode("utf-8"))

        elif path == "/api/ingestion_details":
            self.send_response(200)
            self.send_header("Content-type", "application/json")
            self.end_headers()
            self.wfile.write(
                json.dumps(get_combined_ingestion_details()).encode("utf-8")
            )

        elif path == "/api/cognify_status":
            # Check current status including process state
            status = get_cognify_status()
            self.send_response(200)
            self.send_header("Content-type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps(status).encode("utf-8"))

        elif path == "/api/activity_log":
            # Parse query parameters for limit with error handling
            try:
                parsed = parse_qs(query_string) if query_string else {}
                limit_str = parsed.get("limit", ["20"])[0]
                limit = int(limit_str)
                # Validate limit is reasonable
                if limit < 0:
                    limit = 0
                elif limit > 10000:
                    limit = 10000
            except (ValueError, TypeError):
                limit = 20  # Default fallback
            events = read_activity_log(limit=limit)
            self.send_response(200)
            self.send_header("Content-type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps({"events": events}).encode("utf-8"))

        elif path == "/api/export_graph":
            export_error = None
            if cognify_process is not None and cognify_process.poll() is None:
                export_error = "Export skipped while cognify is running"
            elif export_lock.acquire(blocking=False):
                try:
                    subprocess.run(
                        [PYTHON_EXECUTABLE, "export_graph.py"], check=True, cwd=DATA_DIR
                    )
                except subprocess.CalledProcessError as e:
                    export_error = f"Export failed: {e}"
                except Exception as e:
                    export_error = str(e)
                finally:
                    export_lock.release()
            else:
                export_error = "Export already in progress"

            if GRAPH_DATA_FILE.exists():
                with open(GRAPH_DATA_FILE, "r") as f:
                    graph_data = json.load(f)

                if export_error:
                    graph_data["warning"] = export_error

                self.send_response(200)
                self.send_header("Content-type", "application/json")
                self.end_headers()
                self.wfile.write(json.dumps(graph_data).encode("utf-8"))
            elif export_error:
                self.send_error(500, export_error)
            else:
                self.send_error(404, "Graph data file not found")
        else:
            self.send_error(404, "Not Found")

    def end_headers(self):
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        super().end_headers()


def start_server(port=5000, open_browser=True, fallback_port: int | None = 8088):
    global app_http_server, shutdown_requested
    os.chdir(DATA_DIR)
    socketserver.TCPServer.allow_reuse_address = True
    shutdown_requested = False

    # Ensure database is unlocked at startup
    unlock_result = ensure_kuzu_unlocked(DATA_DIR)
    if unlock_result["removed"]:
        print(f"Startup: {unlock_result['message']}")
    elif unlock_result["lock_existed"] and not unlock_result["success"]:
        print(f"Startup warning: {unlock_result['message']}")

    try:
        with socketserver.TCPServer(("", port), MyHTTPRequestHandler) as httpd:
            app_http_server = httpd
            print("==========================================")
            print("Cognee Knowledge Graph - Comprehensive App")
            print("==========================================")
            print()
            print(f"Server running on http://localhost:{port}")
            print()
            print("Features:")
            print("  • Ingest documents from ObsidiMax vault")
            print("  • Build knowledge graph (cognify)")
            print("  • Real-time search with preview")
            print("  • Query history with results count")
            print("  • Central nodes (most connected entities)")
            print("  • Real-time statistics and progress monitoring")
            print("  • Beautiful glassmorphism UI")
            print("  • Search while building the database!")
            print()
            print("Press Ctrl+C to stop the application")
            print("==========================================")

            if open_browser:
                webbrowser.open(f"http://localhost:{port}")

            httpd.serve_forever()

    except KeyboardInterrupt:
        print("\n\nServer stopped.")
    except OSError as e:
        if e.errno == 98 and fallback_port and port != fallback_port:
            print(f"\nPort {port} is busy. Falling back to port {fallback_port}.")
            return start_server(
                fallback_port,
                open_browser=open_browser,
                fallback_port=None,
            )
        raise
    except Exception as e:
        print(f"\nError: {e}")
        raise
    finally:
        app_http_server = None
        stop_background_processes()


if __name__ == "__main__":
    start_server()
