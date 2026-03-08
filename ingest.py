#!/usr/bin/env python3
"""
Cognee ObsidiMax Ingestion Script
=================================
Ingests Obsidian vault notes into a knowledge graph with progress tracking.
"""

# CRITICAL: Remove Kuzu lock BEFORE any imports that might touch the database
import sys
from pathlib import Path

BASE_DIR = Path(__file__).parent
sys.path.insert(0, str(BASE_DIR))

# Aggressively remove lock before any database operations
from database_manager import force_remove_kuzu_lock, register_lock_cleanup

_lock_result = force_remove_kuzu_lock()
if _lock_result["removed"]:
    print(f"[Startup] {_lock_result['message']}")

# Register cleanup handlers
register_lock_cleanup()

import asyncio
import argparse
import hashlib
import json
import os
import sqlite3
import time
import logging
from datetime import datetime
from pydantic import BaseModel

from runtime_env import get_runtime_settings, load_project_env

# Add site-packages to path
for lib_dir in (BASE_DIR / ".venv" / "lib", BASE_DIR / ".venv" / "lib64"):
    if not lib_dir.exists():
        continue
    candidates = sorted(lib_dir.glob("python*/site-packages"), reverse=True)
    if candidates:
        sys.path.insert(0, str(candidates[0]))
        break

from rich.console import Console
from rich.progress import (
    Progress,
    SpinnerColumn,
    TextColumn,
    BarColumn,
    TimeElapsedColumn,
    TaskProgressColumn,
)
from rich.table import Table
from rich.panel import Panel
from rich.prompt import Prompt

console = Console()
load_project_env()
RUNTIME = get_runtime_settings()

# Setup logging
log_dir = Path(__file__).parent / "logs"
log_dir.mkdir(exist_ok=True)
log_file = log_dir / f"ingestion_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"

logging.basicConfig(
    filename=str(log_file),
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)

# Configuration
VAULT_PATH = RUNTIME["vault_path"]
DATASET_NAME = RUNTIME["dataset_name"]
INGEST_STATUS_FILE = BASE_DIR / "ingest_status.json"
INGEST_MANIFEST_FILE = BASE_DIR / "ingest_manifest.json"
INGEST_FAILURE_CACHE_FILE = BASE_DIR / "ingest_failure_cache.json"
COGNIFY_STATUS_FILE = BASE_DIR / "cognify_status.json"
ACTIVITY_LOG_FILE = BASE_DIR / "activity_log.jsonl"
INGEST_CACHE_DIR = BASE_DIR / "ingest_cache"
STVERSION_TOKEN = ".stversion"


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
        logger.warning(f"Failed to write activity log: {e}")


def write_cognify_status_from_ingest(stage: str, error: str | None = None) -> None:
    """Keep cognify status file aligned when cognify runs inside ingest pipeline."""
    try:
        counts = _detect_lancedb_graph_counts() or {
            "documents": 0,
            "chunks": 0,
            "entities": 0,
            "relationships": 0,
        }
        payload = {
            "stage": stage,
            "timestamp": time.time(),
            "stats": {
                "documents": int(counts.get("documents", 0)),
                "chunks": int(counts.get("chunks", 0)),
                "entities": int(counts.get("entities", 0)),
                "entity_types": 0,
                "relationships": int(counts.get("relationships", 0)),
                "last_processed_file": (
                    "Last processed file unavailable (ingest-managed cognify)"
                ),
            },
            "interrupted": False,
        }
        if error:
            payload["stats"]["error"] = error
        tmp_path = COGNIFY_STATUS_FILE.with_suffix(".json.tmp")
        with open(tmp_path, "w") as f:
            json.dump(payload, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_path, COGNIFY_STATUS_FILE)
    except Exception as exc:
        logger.warning(f"Failed to update cognify status snapshot from ingest: {exc}")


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
        logger.warning(f"Unable to apply lenient summarization model: {exc}")


async def run_cognify_with_monitoring(
    cognee_module,
    *,
    incremental: bool,
    target_total_documents: int,
    total_files: int,
    processed_files: int,
    failed_files: int,
    skipped_files: int,
    last_ingested_file: str,
    mode: str,
    changed_files: int,
    last_changed_file: str | None,
) -> str | None:
    """Run cognify while streaming relationship/entity progress to status + logs."""

    async def _invoke_cognify():
        try:
            await cognee_module.cognify(
                datasets=DATASET_NAME,
                incremental_loading=incremental,
            )
        except TypeError:
            await cognee_module.cognify(datasets=DATASET_NAME)

    task = asyncio.create_task(_invoke_cognify())
    last_rel_logged = -1
    last_entity_logged = ""
    last_entity_probe_at = 0.0

    while not task.done():
        counts = _detect_lancedb_graph_counts() or {
            "documents": 0,
            "chunks": 0,
            "entities": 0,
            "relationships": 0,
        }
        documents = int(counts.get("documents", 0))
        entities = int(counts.get("entities", 0))
        relationships = int(counts.get("relationships", 0))
        total_docs = max(1, int(target_total_documents or 1))
        docs_percent = max(0, min(int((documents / total_docs) * 100), 100))
        progress_est = min(99, docs_percent)

        last_entity = None
        now = time.time()
        if entities > 0 and (now - last_entity_probe_at) >= 6:
            last_entity = _detect_last_entity_name()
            last_entity_probe_at = now
        if not last_entity:
            last_entity = last_entity_logged or None

        status_text = (
            f"{documents} documents processed ({docs_percent}%) • "
            f"{entities} entities • {relationships} relationships"
        )
        write_ingest_status(
            running=True,
            stage="cognify",
            status=status_text,
            total_files=total_docs,
            processed_files=min(documents, total_docs),
            failed_files=failed_files,
            skipped_files=skipped_files,
            current_file=None,
            last_ingested_file=last_ingested_file,
            mode=mode,
            changed_files=changed_files,
            last_changed_file=last_changed_file,
            progress_percent_override=progress_est,
            last_extracted_entity=last_entity,
        )

        if relationships > last_rel_logged:
            write_activity_log(
                "cognify_progress",
                f"Relationships extracted: {relationships} (entities: {entities})",
            )
            last_rel_logged = relationships

        if last_entity and last_entity != last_entity_logged:
            write_activity_log(
                "cognify_entity", f"Last extracted entity: {last_entity}"
            )
            last_entity_logged = last_entity

        await asyncio.sleep(2)

    await task
    return last_entity_logged or None


def write_ingest_status(
    *,
    running: bool,
    stage: str,
    status: str,
    total_files: int,
    processed_files: int,
    failed_files: int,
    skipped_files: int = 0,
    current_file: str | None,
    last_ingested_file: str,
    mode: str = "full",
    changed_files: int = 0,
    last_changed_file: str | None = None,
    progress_percent_override: int | None = None,
    last_extracted_entity: str | None = None,
) -> None:
    """Write machine-readable ingest status for UI/API polling."""
    progress_pct = (
        int((processed_files / total_files) * 100)
        if total_files and processed_files <= total_files
        else 0
    )
    if progress_percent_override is not None:
        progress_pct = max(0, min(int(progress_percent_override), 100))
    payload = {
        "running": running,
        "stage": stage,
        "status": status,
        "progress": {
            "percent": progress_pct,
            "total_files": total_files,
            "processed_files": processed_files,
            "failed_files": failed_files,
            "skipped_files": skipped_files,
            "successful_files": max(0, processed_files - failed_files - skipped_files),
        },
        "total_files": total_files,
        "processed_files": processed_files,
        "failed_files": failed_files,
        "skipped_files": skipped_files,
        "current_file": current_file,
        "last_ingested_file": last_ingested_file,
        "mode": mode,
        "changed_files": changed_files,
        "last_changed_file": last_changed_file,
        "last_extracted_entity": last_extracted_entity,
        "config": _ingest_config_vars(),
        "updated_at": datetime.now().isoformat(),
    }
    # Write to temp file then atomically replace for data integrity
    tmp_path = INGEST_STATUS_FILE.with_suffix(".json.tmp")
    with open(tmp_path, "w") as f:
        json.dump(payload, f)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp_path, INGEST_STATUS_FILE)
    # Also sync directory to ensure file is visible immediately
    try:
        dir_fd = os.open(BASE_DIR, os.O_RDONLY | os.O_DIRECTORY)
        os.fsync(dir_fd)
        os.close(dir_fd)
    except Exception:
        pass


def _ingest_config_vars() -> dict[str, str]:
    return {
        "OBSIDIAN_VAULT_PATH": os.getenv("OBSIDIAN_VAULT_PATH", str(VAULT_PATH)),
        "COGNEE_DATASET": os.getenv("COGNEE_DATASET", DATASET_NAME),
        "LLM_ENDPOINT": os.getenv("LLM_ENDPOINT", RUNTIME["llm_endpoint"]),
        "EMBEDDING_ENDPOINT": os.getenv(
            "EMBEDDING_ENDPOINT", RUNTIME["embedding_endpoint"]
        ),
    }


def count_notes(path: Path) -> int:
    """Count markdown files in directory recursively."""
    return sum(1 for note in path.rglob("*.md") if not _is_stversion_path(note))


def get_file_size(path: Path) -> int:
    """Get total size of all markdown files."""
    return sum(
        f.stat().st_size
        for f in path.rglob("*.md")
        if f.is_file() and not _is_stversion_path(f)
    )


def format_size(size_bytes: int) -> str:
    """Format bytes to human readable string."""
    value = float(size_bytes)
    for unit in ["B", "KB", "MB", "GB"]:
        if value < 1024:
            return f"{value:.1f} {unit}"
        value /= 1024
    return f"{value:.1f} TB"


def _relative_note_key(path: Path) -> str:
    try:
        return str(path.relative_to(VAULT_PATH))
    except ValueError:
        return str(path)


def _is_stversion_path(path: Path) -> bool:
    try:
        path_str = path.as_posix()
    except Exception:
        path_str = str(path)
    return STVERSION_TOKEN in path_str.lower()


def _note_hash(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


def _note_signature(path: Path, include_hash: bool = False) -> dict[str, int | str]:
    stat = path.stat()
    signature: dict[str, int | str] = {
        "mtime_ns": int(stat.st_mtime_ns),
        "size": int(stat.st_size),
    }
    if include_hash:
        signature["sha256"] = _note_hash(path)
    return signature


def _load_markdown_text(path: Path) -> tuple[str | None, str | None]:
    """
    Read markdown content robustly for ingestion while rejecting obvious binary blobs.
    """
    try:
        with open(path, "rb") as f:
            raw = f.read()
    except Exception as exc:
        return None, f"Cannot read file: {exc}"

    if not raw:
        return "", None

    sample = raw[:8192]
    if b"\x00" in sample:
        return None, "File contains NUL bytes (binary content)"

    for encoding in ("utf-8", "utf-8-sig", "cp1252", "latin-1"):
        try:
            return raw.decode(encoding), None
        except UnicodeDecodeError:
            continue

    return None, "File could not be decoded as text"


def load_manifest() -> dict[str, dict[str, int | str]]:
    if not INGEST_MANIFEST_FILE.exists():
        return {}

    try:
        with open(INGEST_MANIFEST_FILE, "r") as f:
            data = json.load(f)
        if isinstance(data, dict):
            return {
                str(key): value
                for key, value in data.items()
                if isinstance(value, dict)
            }
    except Exception as exc:
        logger.warning(f"Failed reading manifest, starting fresh: {exc}")

    return {}


def save_manifest(manifest: dict[str, dict[str, int | str]]) -> None:
    tmp_path = INGEST_MANIFEST_FILE.with_suffix(".json.tmp")
    with open(tmp_path, "w") as f:
        json.dump(manifest, f)
    os.replace(tmp_path, INGEST_MANIFEST_FILE)


def load_failure_cache() -> dict[str, dict[str, int | str]]:
    if not INGEST_FAILURE_CACHE_FILE.exists():
        return {}

    try:
        with open(INGEST_FAILURE_CACHE_FILE, "r") as f:
            data = json.load(f)
        if isinstance(data, dict):
            return {
                str(key): value
                for key, value in data.items()
                if isinstance(value, dict)
            }
    except Exception as exc:
        logger.warning(f"Failed reading failure cache, starting fresh: {exc}")

    return {}


def save_failure_cache(cache: dict[str, dict[str, int | str]]) -> None:
    tmp_path = INGEST_FAILURE_CACHE_FILE.with_suffix(".json.tmp")
    with open(tmp_path, "w") as f:
        json.dump(cache, f)
    os.replace(tmp_path, INGEST_FAILURE_CACHE_FILE)


def _is_cached_failure_unchanged(
    failure_entry: dict[str, int | str] | None,
    signature: dict[str, int | str],
) -> bool:
    if not failure_entry:
        return False
    if _signature_str(failure_entry, "sha256") and _signature_str(signature, "sha256"):
        return _signature_str(failure_entry, "sha256") == _signature_str(
            signature, "sha256"
        )
    return _signature_int(failure_entry, "size") == _signature_int(signature, "size")


def _signature_str(signature: dict[str, int | str], key: str) -> str:
    value = signature.get(key)
    return str(value) if value is not None else ""


def _signature_int(signature: dict[str, int | str], key: str) -> int:
    value = signature.get(key)
    try:
        return int(value) if value is not None else 0
    except Exception:
        return 0


def _has_content_changed(
    previous: dict[str, int | str] | None,
    current: dict[str, int | str],
) -> bool:
    if not previous:
        return True

    previous_hash = _signature_str(previous, "sha256")
    current_hash = _signature_str(current, "sha256")
    if previous_hash and current_hash:
        return previous_hash != current_hash

    return _signature_int(previous, "size") != _signature_int(current, "size")


def _cache_payload_path(sha256_digest: str) -> Path:
    safe_hash = sha256_digest.strip().lower()
    return INGEST_CACHE_DIR / f"{safe_hash}.txt"


def _ensure_cache_dir() -> None:
    INGEST_CACHE_DIR.mkdir(parents=True, exist_ok=True)


def _write_payload_cache(sha256_digest: str, payload: str) -> None:
    if not sha256_digest:
        return
    _ensure_cache_dir()
    cache_path = _cache_payload_path(sha256_digest)
    if cache_path.exists():
        return
    tmp_path = cache_path.with_suffix(".tmp")
    with open(tmp_path, "w", encoding="utf-8") as f:
        f.write(payload)
    os.replace(tmp_path, cache_path)


def _read_payload_cache(sha256_digest: str) -> str | None:
    if not sha256_digest:
        return None
    cache_path = _cache_payload_path(sha256_digest)
    if not cache_path.exists():
        return None
    try:
        return cache_path.read_text(encoding="utf-8")
    except Exception:
        return None


def _detect_lancedb_document_count() -> int | None:
    counts = _detect_lancedb_graph_counts()
    if counts is None:
        return None
    return int(counts.get("documents", 0))


def _detect_lancedb_graph_counts() -> dict[str, int] | None:
    try:
        import lancedb

        candidates: list[Path] = []
        for lib_dir in (BASE_DIR / ".venv" / "lib", BASE_DIR / ".venv" / "lib64"):
            if not lib_dir.exists():
                continue
            for site_pkg in lib_dir.glob("python*/site-packages"):
                candidate = (
                    site_pkg
                    / "cognee"
                    / ".cognee_system"
                    / "databases"
                    / "cognee.lancedb"
                )
                if candidate.exists():
                    candidates.append(candidate)

        if not candidates:
            return None

        best_counts: dict[str, int] | None = None
        for db_path in sorted(candidates):
            db = lancedb.connect(str(db_path))
            try:
                tables = os.listdir(db_path)
                local = {
                    "documents": 0,
                    "chunks": 0,
                    "entities": 0,
                    "relationships": 0,
                }
                if "TextDocument_name.lance" in tables:
                    local["documents"] = int(
                        db.open_table("TextDocument_name").count_rows()
                    )
                if "DocumentChunk_text.lance" in tables:
                    local["chunks"] = int(
                        db.open_table("DocumentChunk_text").count_rows()
                    )
                if "Entity_name.lance" in tables:
                    local["entities"] = int(db.open_table("Entity_name").count_rows())
                if "EdgeType_relationship_name.lance" in tables:
                    local["relationships"] = int(
                        db.open_table("EdgeType_relationship_name").count_rows()
                    )

                if (
                    best_counts is None
                    or local["documents"] > best_counts["documents"]
                    or (
                        local["documents"] == best_counts["documents"]
                        and local["relationships"] > best_counts["relationships"]
                    )
                ):
                    best_counts = local
            finally:
                del db

        return (
            best_counts
            if best_counts is not None
            else {
                "documents": 0,
                "chunks": 0,
                "entities": 0,
                "relationships": 0,
            }
        )
    except Exception:
        return None


def _extract_entity_name_from_payload(payload) -> str | None:
    try:
        if isinstance(payload, str):
            payload = json.loads(payload)
    except Exception:
        return None

    if isinstance(payload, dict):
        for key in ("name", "title", "label"):
            value = payload.get(key)
            if isinstance(value, str) and value.strip():
                return value.strip()
    return None


def _detect_last_entity_name() -> str | None:
    try:
        import lancedb

        candidates: list[Path] = []
        for lib_dir in (BASE_DIR / ".venv" / "lib", BASE_DIR / ".venv" / "lib64"):
            if not lib_dir.exists():
                continue
            for site_pkg in lib_dir.glob("python*/site-packages"):
                candidate = (
                    site_pkg
                    / "cognee"
                    / ".cognee_system"
                    / "databases"
                    / "cognee.lancedb"
                )
                if candidate.exists():
                    candidates.append(candidate)

        best_name = None
        best_entities = -1
        for db_path in sorted(candidates):
            db = lancedb.connect(str(db_path))
            try:
                tables = os.listdir(db_path)
                if "Entity_name.lance" not in tables:
                    continue
                table = db.open_table("Entity_name")
                entities = int(table.count_rows())
                if entities <= 0 or entities < best_entities:
                    continue

                # LanceDB python API doesn't expose tail read directly; use last row from dataframe.
                df = table.to_pandas()
                if len(df) == 0:
                    continue
                payload = df.iloc[-1].get("payload")
                candidate_name = _extract_entity_name_from_payload(payload)
                if candidate_name:
                    best_entities = entities
                    best_name = candidate_name
            finally:
                del db

        return best_name
    except Exception:
        return None


def _detect_relational_db_path() -> Path | None:
    for lib_dir in (BASE_DIR / ".venv" / "lib", BASE_DIR / ".venv" / "lib64"):
        if not lib_dir.exists():
            continue
        for site_pkg in sorted(lib_dir.glob("python*/site-packages"), reverse=True):
            for candidate_name in ("cognee_db", "cognee_db.sqlite"):
                candidate = (
                    site_pkg
                    / "cognee"
                    / ".cognee_system"
                    / "databases"
                    / candidate_name
                )
                if candidate.exists() and candidate.stat().st_size > 0:
                    return candidate
    return None


def sanitize_pipeline_runs_table() -> int:
    """Remove malformed pipeline_run rows that break UUID decoding."""
    db_path = _detect_relational_db_path()
    if not db_path:
        return 0

    removed = 0
    try:
        conn = sqlite3.connect(str(db_path))
        cur = conn.cursor()
        cur.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='pipeline_runs'"
        )
        if not cur.fetchone():
            conn.close()
            return 0

        cur.execute(
            "DELETE FROM pipeline_runs "
            "WHERE typeof(id) != 'text' "
            "OR id IS NULL "
            "OR length(id) < 32"
        )
        removed = int(cur.rowcount or 0)
        if removed > 0:
            conn.commit()
            logger.warning(
                f"Removed {removed} malformed pipeline_runs row(s) from {db_path}"
            )
            write_activity_log(
                "warning",
                f"Sanitized pipeline_runs table (removed {removed} malformed row(s))",
            )
        conn.close()
    except Exception as exc:
        logger.warning(f"Failed to sanitize pipeline_runs table: {exc}")

    return removed


def clear_in_progress_pipeline_runs() -> int:
    """Clear stale in-progress pipeline rows that block new cognify runs."""
    db_path = _detect_relational_db_path()
    if not db_path:
        return 0

    cleared = 0
    try:
        conn = sqlite3.connect(str(db_path))
        cur = conn.cursor()
        cur.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='pipeline_runs'"
        )
        if not cur.fetchone():
            conn.close()
            return 0

        cur.execute(
            "DELETE FROM pipeline_runs "
            "WHERE status IN ('DATASET_PROCESSING_INITIATED', 'DATASET_PROCESSING_STARTED')"
        )
        cleared = int(cur.rowcount or 0)
        if cleared > 0:
            conn.commit()
            logger.warning(f"Cleared {cleared} in-progress pipeline_runs row(s)")
            write_activity_log(
                "warning",
                f"Cleared {cleared} stale in-progress pipeline run marker(s)",
            )
        conn.close()
    except Exception as exc:
        logger.warning(f"Failed clearing in-progress pipeline rows: {exc}")

    return cleared


def collect_current_markdown_state() -> tuple[
    dict[str, dict[str, int | str]], dict[str, Path]
]:
    signatures: dict[str, dict[str, int | str]] = {}
    paths: dict[str, Path] = {}

    for note in sorted(VAULT_PATH.rglob("*.md")):
        if _is_stversion_path(note):
            continue
        key = _relative_note_key(note)
        signatures[key] = _note_signature(note, include_hash=False)
        paths[key] = note

    return signatures, paths


async def check_servers():
    """Check if llama-server instances are running."""
    import aiohttp

    servers = {
        f"LLM ({RUNTIME['llm_host']})": RUNTIME["llm_models_url"],
        f"Embedding ({RUNTIME['embedding_host']})": RUNTIME["embedding_models_url"],
    }

    console.print("\n[yellow]Checking server availability...[/yellow]")

    async with aiohttp.ClientSession() as session:
        for name, url in servers.items():
            try:
                async with session.get(
                    url, timeout=aiohttp.ClientTimeout(total=5)
                ) as resp:
                    if resp.status == 200:
                        console.print(f"  [green]✓[/green] {name} - OK")
                    else:
                        console.print(f"  [red]✗[/red] {name} - Status {resp.status}")
                        return False
            except Exception as e:
                console.print(
                    f"  [red]✗[/red] {name} - Not reachable ({e.__class__.__name__})"
                )
                return False

    return True


async def ingest_with_progress(incremental: bool = False, auto_confirm: bool = False):
    """Ingest vault with progress tracking (full or incremental)."""
    import cognee

    apply_lenient_summarization_model()

    start_time = time.time()
    mode = "incremental" if incremental else "full"
    mode_label = "Incremental Sync" if incremental else "Ingestion"
    last_ingested_file = "No file ingested yet"
    last_changed_file = None

    write_activity_log(
        "ingest_start", f"Starting {mode_label} of vault", str(VAULT_PATH)
    )
    write_ingest_status(
        running=True,
        stage="initializing",
        status=f"Initializing {mode_label.lower()}",
        total_files=0,
        processed_files=0,
        failed_files=0,
        current_file=None,
        last_ingested_file=last_ingested_file,
        mode=mode,
    )

    console.print(
        Panel.fit(
            f"[bold blue]Cognee ObsidiMax {mode_label}[/bold blue]\nVault: {VAULT_PATH}",
            border_style="blue",
        )
    )

    if not await check_servers():
        write_ingest_status(
            running=False,
            stage="failed",
            status="Servers unavailable",
            total_files=0,
            processed_files=0,
            failed_files=0,
            current_file=None,
            last_ingested_file=last_ingested_file,
            mode=mode,
        )
        console.print(
            "\n[red]Error: Servers not available. Please run ./start_servers.sh first![/red]"
        )
        return False

    note_count = count_notes(VAULT_PATH)
    total_size = get_file_size(VAULT_PATH)
    console.print(
        f"\n[cyan]Found {note_count} notes ({format_size(total_size)})[/cyan]"
    )

    if note_count == 0:
        write_ingest_status(
            running=False,
            stage="failed",
            status="No markdown files found",
            total_files=0,
            processed_files=0,
            failed_files=0,
            current_file=None,
            last_ingested_file=last_ingested_file,
            mode=mode,
        )
        console.print("[red]No markdown files found![/red]")
        return False

    if not auto_confirm:
        confirm = Prompt.ask(
            f"\nProceed with {mode_label.lower()} of {note_count} notes?", default="y"
        )
        if confirm.lower() != "y":
            write_ingest_status(
                running=False,
                stage="cancelled",
                status="Cancelled by user",
                total_files=note_count,
                processed_files=0,
                failed_files=0,
                current_file=None,
                last_ingested_file=last_ingested_file,
                mode=mode,
            )
            console.print("[yellow]Cancelled.[/yellow]")
            return False

    current_signatures, current_paths = collect_current_markdown_state()
    old_manifest = load_manifest()
    failure_cache = load_failure_cache()
    failure_cache_dirty = False
    failure_cache_mutations = 0
    last_failure_cache_flush = time.time()

    def maybe_flush_failure_cache(force: bool = False) -> None:
        nonlocal failure_cache_dirty, failure_cache_mutations, last_failure_cache_flush
        if not failure_cache_dirty:
            return

        now = time.time()
        should_flush = (
            force
            or failure_cache_mutations >= 100
            or (now - last_failure_cache_flush) >= 5
        )
        if not should_flush:
            return

        save_failure_cache(failure_cache)
        failure_cache_dirty = False
        failure_cache_mutations = 0
        last_failure_cache_flush = now

    def mark_failure_cache_dirty() -> None:
        nonlocal failure_cache_dirty, failure_cache_mutations
        failure_cache_dirty = True
        failure_cache_mutations += 1
        maybe_flush_failure_cache(force=False)

    # Drop failure entries for files that no longer exist.
    failure_cache = {
        key: value for key, value in failure_cache.items() if key in current_signatures
    }
    save_failure_cache(failure_cache)

    signature_hash_cache: dict[str, str] = {}

    def ensure_current_hash(key: str) -> str:
        if key in signature_hash_cache:
            return signature_hash_cache[key]
        path = current_paths.get(key)
        if not path:
            return ""
        digest = _note_hash(path)
        signature_hash_cache[key] = digest
        current_signatures[key]["sha256"] = digest
        return digest

    changed_keys: list[str] = []
    for key, sig in current_signatures.items():
        previous = old_manifest.get(key)
        if not previous:
            changed_keys.append(key)
            continue

        size_changed = _signature_int(previous, "size") != _signature_int(sig, "size")
        mtime_changed = _signature_int(previous, "mtime_ns") != _signature_int(
            sig, "mtime_ns"
        )
        previous_hash = _signature_str(previous, "sha256")

        if not size_changed and not mtime_changed:
            continue

        if not size_changed and previous_hash:
            current_hash = ensure_current_hash(key)
            if current_hash == previous_hash:
                continue

        changed_keys.append(key)

    cached_failure_keys: list[str] = []
    for key in changed_keys:
        failure_entry = failure_cache.get(key)
        if not failure_entry:
            continue
        if _signature_str(failure_entry, "sha256"):
            current_signatures[key]["sha256"] = ensure_current_hash(key)
        if _is_cached_failure_unchanged(failure_entry, current_signatures[key]):
            cached_failure_keys.append(key)

    changed_keys = [key for key in changed_keys if key not in set(cached_failure_keys)]

    if incremental:
        updated_manifest: dict[str, dict[str, int | str]] = {}
        for key, sig in current_signatures.items():
            if not _has_content_changed(old_manifest.get(key), sig):
                merged_sig = dict(sig)
                prev_hash = _signature_str(old_manifest.get(key) or {}, "sha256")
                if prev_hash and not _signature_str(merged_sig, "sha256"):
                    merged_sig["sha256"] = prev_hash
                updated_manifest[key] = merged_sig
        save_manifest(updated_manifest)
    else:
        updated_manifest: dict[str, dict[str, int | str]] = {}

    if incremental:
        notes = [current_paths[key] for key in changed_keys]
        console.print(f"[cyan]Detected {len(notes)} changed markdown file(s).[/cyan]")
        if cached_failure_keys:
            console.print(
                f"[yellow]Skipping {len(cached_failure_keys)} unchanged file(s) with cached previous ingest failures.[/yellow]"
            )
            write_activity_log(
                "warning",
                f"Skipped {len(cached_failure_keys)} unchanged file(s) due to cached ingest failures",
            )
        console.print(
            "[dim]Change criteria: new file, missing manifest entry, or changed size/hash (mtime tracked for diagnostics).[/dim]"
        )
    else:
        notes = list(current_paths.values())
        full_mode_cached_failures: list[str] = []
        for key, sig in current_signatures.items():
            failure_entry = failure_cache.get(key)
            if not failure_entry:
                continue
            if _signature_str(failure_entry, "sha256"):
                sig["sha256"] = ensure_current_hash(key)
            if _is_cached_failure_unchanged(failure_entry, sig):
                full_mode_cached_failures.append(key)
        if full_mode_cached_failures:
            skip_set = set(full_mode_cached_failures)
            notes = [note for note in notes if _relative_note_key(note) not in skip_set]
            console.print(
                f"[yellow]Skipping {len(full_mode_cached_failures)} unchanged file(s) with cached previous ingest failures.[/yellow]"
            )
            write_activity_log(
                "warning",
                f"Skipped {len(full_mode_cached_failures)} unchanged file(s) due to cached ingest failures",
            )

    if not incremental:
        console.print("\n[yellow]Clearing previous data...[/yellow]")
        try:
            await cognee.prune.prune_data()
            await cognee.prune.prune_system(metadata=True)
            logger.info("Pruned previous data")
        except Exception as e:
            logger.warning(f"Prune warning: {e}")
    elif not notes:
        lancedb_docs = _detect_lancedb_document_count()
        manifest_docs = len(updated_manifest)
        needs_rehydrate = (
            manifest_docs > 0
            and lancedb_docs is not None
            and lancedb_docs < manifest_docs
        )

        if needs_rehydrate:
            restore_keys = [k for k in current_paths.keys() if k in updated_manifest]
            console.print(
                f"[yellow]Detected vector store/document mismatch ({lancedb_docs}/{manifest_docs}). Rehydrating {len(restore_keys)} document(s) before cognify...[/yellow]"
            )

            if lancedb_docs and lancedb_docs > 0:
                console.print(
                    "[yellow]Clearing partial vector state before full rehydrate...[/yellow]"
                )
                try:
                    await cognee.prune.prune_data()
                    await cognee.prune.prune_system(metadata=True)
                    write_activity_log(
                        "warning",
                        f"Pruned partial vector state ({lancedb_docs} docs) before rehydrate to {manifest_docs} docs",
                    )
                except Exception as prune_error:
                    write_activity_log(
                        "warning",
                        f"Could not prune partial vector state before rehydrate: {prune_error}",
                    )

            restored_count = 0
            restore_failed = 0
            with Progress(
                SpinnerColumn(),
                TextColumn("[progress.description]{task.description}"),
                BarColumn(),
                TaskProgressColumn(),
                TimeElapsedColumn(),
                console=console,
            ) as progress:
                task = progress.add_task(
                    "[cyan]Restoring cached docs...", total=len(restore_keys)
                )
                for key in restore_keys:
                    path = current_paths[key]
                    sig = current_signatures.get(key, {})
                    digest = _signature_str(sig, "sha256")
                    payload = _read_payload_cache(digest)
                    if payload is None:
                        text, invalid_reason = _load_markdown_text(path)
                        if text is None:
                            restore_failed += 1
                            write_activity_log(
                                "error",
                                f"Restore failed for {path.name}: {invalid_reason}",
                                str(path),
                            )
                            progress.advance(task)
                            continue
                        payload = f"[SOURCE_FILE] {path}\n\n{text}"
                        _write_payload_cache(digest, payload)

                    try:
                        await cognee.add(payload, dataset_name=DATASET_NAME)
                        restored_count += 1
                        last_ingested_file = str(path)
                    except Exception as e:
                        restore_failed += 1
                        write_activity_log(
                            "error", f"Restore failed for {path.name}: {e}", str(path)
                        )

                    write_ingest_status(
                        running=True,
                        stage="rehydrating",
                        status="Restoring cached documents by hash",
                        total_files=len(restore_keys),
                        processed_files=restored_count + restore_failed,
                        failed_files=restore_failed,
                        current_file=None,
                        last_ingested_file=last_ingested_file,
                        mode=mode,
                        changed_files=0,
                        last_changed_file=last_changed_file,
                    )
                    progress.advance(task)

            if restored_count == 0:
                write_ingest_status(
                    running=False,
                    stage="failed",
                    status="Restore failed: no cached documents could be replayed",
                    total_files=len(restore_keys),
                    processed_files=restore_failed,
                    failed_files=restore_failed,
                    current_file=None,
                    last_ingested_file=last_ingested_file,
                    mode=mode,
                    changed_files=0,
                    last_changed_file=last_changed_file,
                )
                maybe_flush_failure_cache(force=True)
                return False

        console.print(
            "[yellow]No changed markdown files detected. Running incremental cognify to keep graph current...[/yellow]"
        )
        write_ingest_status(
            running=True,
            stage="cognify",
            status="No changed markdown files found. Verifying knowledge graph...",
            total_files=0,
            processed_files=0,
            failed_files=0,
            current_file=None,
            last_ingested_file=last_ingested_file,
            mode=mode,
            changed_files=0,
        )
        write_cognify_status_from_ingest("Running (ingest pipeline)")
        cognify_last_entity: str | None = None
        try:
            clear_in_progress_pipeline_runs()
            cognify_last_entity = await run_cognify_with_monitoring(
                cognee,
                incremental=True,
                target_total_documents=max(1, len(current_signatures)),
                total_files=1,
                processed_files=1,
                failed_files=0,
                skipped_files=0,
                last_ingested_file=last_ingested_file,
                mode=mode,
                changed_files=0,
                last_changed_file=last_changed_file,
            )
            write_cognify_status_from_ingest("Completed")
            write_ingest_status(
                running=False,
                stage="completed",
                status="Incremental sync complete (no changed files)",
                total_files=0,
                processed_files=0,
                failed_files=0,
                current_file=None,
                last_ingested_file=last_ingested_file,
                mode=mode,
                changed_files=0,
                last_extracted_entity=cognify_last_entity,
            )
            write_activity_log(
                "ingest_complete",
                "Incremental sync complete: no changed files; cognify refreshed",
            )
            console.print(
                "[green]No changed markdown files. Cognify refresh complete.[/green]"
            )
            maybe_flush_failure_cache(force=True)
            return True
        except Exception as e:
            logger.error(f"Incremental cognify failed with no changed files: {e}")
            write_cognify_status_from_ingest("Failed", error=str(e))
            write_activity_log(
                "error", f"Incremental cognify failed with no changed files: {e}"
            )
            write_ingest_status(
                running=False,
                stage="failed",
                status=f"Cognify failed: {e}",
                total_files=0,
                processed_files=0,
                failed_files=0,
                current_file=None,
                last_ingested_file=last_ingested_file,
                mode=mode,
                changed_files=0,
                last_extracted_entity=cognify_last_entity,
            )
            maybe_flush_failure_cache(force=True)
            return False

    write_ingest_status(
        running=True,
        stage="ingesting",
        status=(
            "Syncing changed markdown files"
            if incremental
            else "Adding notes to Cognee"
        ),
        total_files=len(notes),
        processed_files=0,
        failed_files=0,
        current_file=None,
        last_ingested_file=last_ingested_file,
        mode=mode,
        changed_files=len(notes) if incremental else 0,
    )

    sanitize_pipeline_runs_table()

    console.print(
        "\n[green]Phase 1: Syncing changed notes...[/green]"
        if incremental
        else "\n[green]Phase 1: Adding notes to Cognee...[/green]"
    )

    added_count = 0
    failed_count = 0
    skipped_count = 0

    with Progress(
        SpinnerColumn(),
        TextColumn("[progress.description]{task.description}"),
        BarColumn(),
        TaskProgressColumn(),
        TimeElapsedColumn(),
        console=console,
    ) as progress:
        task = progress.add_task("[cyan]Adding notes...", total=len(notes))

        for note in notes:
            note_key = _relative_note_key(note)
            note_signature = current_signatures.get(note_key, {})
            note_hash = _signature_str(note_signature, "sha256")
            if not note_hash:
                note_hash = ensure_current_hash(note_key)
                note_signature["sha256"] = note_hash
            write_ingest_status(
                running=True,
                stage="ingesting",
                status="Adding note",
                total_files=len(notes),
                processed_files=added_count + failed_count + skipped_count,
                failed_files=failed_count,
                current_file=str(note),
                last_ingested_file=last_ingested_file,
                mode=mode,
                changed_files=len(notes) if incremental else 0,
                last_changed_file=last_changed_file,
            )
            write_activity_log(
                "ingest_file", f"Processing file: {note.name}", str(note)
            )
            ingested_text = _read_payload_cache(note_hash)

            if ingested_text is None:
                note_text, invalid_reason = _load_markdown_text(note)
                if note_text is None:
                    skipped_count += 1
                    message = f"Skipping {note.name}: invalid markdown content ({invalid_reason})"
                    logger.error(message)
                    write_activity_log("error", message, str(note))
                    write_ingest_status(
                        running=True,
                        stage="ingesting",
                        status=(
                            "Syncing changed markdown files"
                            if incremental
                            else "Adding notes to Cognee"
                        ),
                        total_files=len(notes),
                        processed_files=added_count + failed_count + skipped_count,
                        failed_files=failed_count,
                        skipped_files=skipped_count,
                        current_file=None,
                        last_ingested_file=last_ingested_file,
                        mode=mode,
                        changed_files=len(notes) if incremental else 0,
                        last_changed_file=last_changed_file,
                    )
                    progress.advance(task)
                    continue
                ingested_text = f"[SOURCE_FILE] {note}\n\n{note_text}"

            try:
                # Ingest markdown as raw text to avoid binary loader misclassification by signature.
                await cognee.add(ingested_text, dataset_name=DATASET_NAME)
                added_count += 1
                last_ingested_file = str(note)
                last_changed_file = str(note)
                if note_key in current_signatures:
                    updated_manifest[note_key] = current_signatures[note_key]
                    save_manifest(updated_manifest)
                if note_key in failure_cache:
                    failure_cache.pop(note_key, None)
                    mark_failure_cache_dirty()
                _write_payload_cache(note_hash, ingested_text)
                logger.info(f"Added: {note.name}")
                write_activity_log(
                    "ingest_file", f"Successfully ingested: {note.name}", str(note)
                )
            except Exception as e:
                if "'float' object has no attribute 'replace'" in str(e):
                    removed_rows = sanitize_pipeline_runs_table()
                    if removed_rows > 0:
                        try:
                            await cognee.add(ingested_text, dataset_name=DATASET_NAME)
                            added_count += 1
                            last_ingested_file = str(note)
                            last_changed_file = str(note)
                            if note_key in current_signatures:
                                updated_manifest[note_key] = current_signatures[
                                    note_key
                                ]
                                save_manifest(updated_manifest)
                            if note_key in failure_cache:
                                failure_cache.pop(note_key, None)
                                mark_failure_cache_dirty()
                            _write_payload_cache(note_hash, ingested_text)
                            logger.info(
                                f"Recovered ingest for {note.name} after pipeline_runs sanitize"
                            )
                            write_activity_log(
                                "ingest_file",
                                f"Recovered ingest after metadata sanitize: {note.name}",
                                str(note),
                            )
                            write_ingest_status(
                                running=True,
                                stage="ingesting",
                                status=(
                                    "Syncing changed markdown files"
                                    if incremental
                                    else "Adding notes to Cognee"
                                ),
                                total_files=len(notes),
                                processed_files=added_count
                                + failed_count
                                + skipped_count,
                                failed_files=failed_count,
                                skipped_files=skipped_count,
                                current_file=None,
                                last_ingested_file=last_ingested_file,
                                mode=mode,
                                changed_files=len(notes) if incremental else 0,
                                last_changed_file=last_changed_file,
                            )
                            progress.advance(task)
                            continue
                        except Exception as retry_error:
                            e = retry_error

                failed_count += 1
                failure_cache[note_key] = {
                    **current_signatures.get(note_key, {}),
                    "last_error": str(e),
                    "failed_at": datetime.now().isoformat(),
                    "fail_count": int(
                        failure_cache.get(note_key, {}).get("fail_count", 0)
                    )
                    + 1,
                }
                mark_failure_cache_dirty()
                logger.error(f"Failed to add {note.name}: {e}")
                write_activity_log(
                    "error", f"Failed to ingest {note.name}: {e}", str(note)
                )

            write_ingest_status(
                running=True,
                stage="ingesting",
                status=(
                    "Syncing changed markdown files"
                    if incremental
                    else "Adding notes to Cognee"
                ),
                total_files=len(notes),
                processed_files=added_count + failed_count + skipped_count,
                failed_files=failed_count,
                skipped_files=skipped_count,
                current_file=None,
                last_ingested_file=last_ingested_file,
                mode=mode,
                changed_files=len(notes) if incremental else 0,
                last_changed_file=last_changed_file,
            )
            progress.advance(task)

    save_manifest(updated_manifest)
    maybe_flush_failure_cache(force=True)

    console.print(
        f"  [green]Added: {added_count}[/green] | [yellow]Skipped: {skipped_count}[/yellow] | [red]Failed: {failed_count}[/red]"
    )

    if added_count == 0:
        if skipped_count > 0 and failed_count == 0:
            warning_status = f"No ingestible markdown files found (skipped {skipped_count} non-text file(s))"
            write_ingest_status(
                running=False,
                stage="completed",
                status=warning_status,
                total_files=len(notes),
                processed_files=added_count + failed_count + skipped_count,
                failed_files=failed_count,
                skipped_files=skipped_count,
                current_file=None,
                last_ingested_file=last_ingested_file,
                mode=mode,
                changed_files=len(notes) if incremental else 0,
                last_changed_file=last_changed_file,
            )
            console.print(f"[yellow]{warning_status}[/yellow]")
            write_activity_log("ingest_complete", warning_status)
            maybe_flush_failure_cache(force=True)
            return True

        write_ingest_status(
            running=False,
            stage="failed",
            status="Ingest completed with zero successful documents",
            total_files=len(notes),
            processed_files=added_count + failed_count + skipped_count,
            failed_files=failed_count,
            skipped_files=skipped_count,
            current_file=None,
            last_ingested_file=last_ingested_file,
            mode=mode,
            changed_files=len(notes) if incremental else 0,
            last_changed_file=last_changed_file,
        )
        console.print(
            "[red]No documents were ingested successfully. Marking run as failed.[/red]"
        )
        logger.error("Ingest completed with zero successful documents")
        maybe_flush_failure_cache(force=True)
        return False

    console.print("\n[green]Phase 2: Building knowledge graph...[/green]")
    console.print(
        "[yellow]This may take a while - extracting entities and relationships...[/yellow]"
    )

    cognify_start = time.time()
    write_ingest_status(
        running=True,
        stage="cognify",
        status=(
            "Building knowledge graph (incremental)"
            if incremental
            else "Building knowledge graph"
        ),
        total_files=len(notes),
        processed_files=added_count + failed_count,
        failed_files=failed_count,
        current_file=None,
        last_ingested_file=last_ingested_file,
        mode=mode,
        changed_files=len(notes) if incremental else 0,
        last_changed_file=last_changed_file,
    )
    write_cognify_status_from_ingest("Running (ingest pipeline)")

    # Ensure Kuzu lock is removed before cognify
    from database_manager import force_remove_kuzu_lock

    _cognify_lock_result = force_remove_kuzu_lock()
    if _cognify_lock_result["removed"]:
        console.print(
            f"[yellow]Lock removed before cognify: {_cognify_lock_result['message']}"
        )

    cognify_last_entity: str | None = None

    with console.status(
        "[bold green]Processing (this can take several minutes)...[/bold green]"
    ):
        try:
            clear_in_progress_pipeline_runs()
            cognify_last_entity = await run_cognify_with_monitoring(
                cognee,
                incremental=incremental,
                target_total_documents=max(1, len(current_signatures)),
                total_files=max(1, len(notes)),
                processed_files=added_count + failed_count,
                failed_files=failed_count,
                skipped_files=skipped_count,
                last_ingested_file=last_ingested_file,
                mode=mode,
                changed_files=len(notes) if incremental else 0,
                last_changed_file=last_changed_file,
            )

            cognify_time = time.time() - cognify_start
            write_cognify_status_from_ingest("Completed")
            logger.info(f"Knowledge graph built in {cognify_time:.1f}s")
            console.print(
                f"  [green]✓ Knowledge graph built in {cognify_time:.1f}s[/green]"
            )
        except Exception as e:
            logger.error(f"Cognify failed: {e}")
            write_cognify_status_from_ingest("Failed", error=str(e))
            write_activity_log("error", f"Cognify failed: {e}")
            write_ingest_status(
                running=False,
                stage="failed",
                status=f"Cognify failed: {e}",
                total_files=len(notes),
                processed_files=added_count + failed_count + skipped_count,
                failed_files=failed_count,
                skipped_files=skipped_count,
                current_file=None,
                last_ingested_file=last_ingested_file,
                mode=mode,
                changed_files=len(notes) if incremental else 0,
                last_changed_file=last_changed_file,
                last_extracted_entity=cognify_last_entity,
            )
            console.print(f"  [red]✗ Error: {e}[/red]")
            maybe_flush_failure_cache(force=True)
            return False

    elapsed = time.time() - start_time

    console.print()
    table = Table(
        title=f"{mode_label} Complete", show_header=True, header_style="bold cyan"
    )
    table.add_column("Metric", style="cyan")
    table.add_column("Value", style="green", justify="right")
    table.add_row("Notes Processed", str(added_count))
    table.add_row("Notes Skipped", str(skipped_count))
    table.add_row("Notes Failed", str(failed_count))
    table.add_row("Total Size", format_size(total_size))
    table.add_row("Total Time", f"{elapsed:.1f} seconds")
    table.add_row("Cognify Time", f"{cognify_time:.1f} seconds")
    table.add_row("Throughput", f"{added_count / elapsed:.2f} notes/sec")
    console.print(table)

    console.print(f"\n[dim]Log file: {log_file}[/dim]")

    write_activity_log(
        "ingest_complete",
        f"{mode_label} complete: {added_count} notes processed in {elapsed:.1f}s",
    )
    write_ingest_status(
        running=False,
        stage="completed",
        status=("Incremental sync complete" if incremental else "Ingestion complete"),
        total_files=len(notes),
        processed_files=added_count + failed_count + skipped_count,
        failed_files=failed_count,
        skipped_files=skipped_count,
        current_file=None,
        last_ingested_file=last_ingested_file,
        mode=mode,
        changed_files=len(notes) if incremental else 0,
        last_changed_file=last_changed_file,
        last_extracted_entity=cognify_last_entity,
    )

    maybe_flush_failure_cache(force=True)
    return True


async def interactive_search():
    """Interactive query mode."""
    import cognee

    console.print("\n" + "=" * 50)
    console.print("[bold]Interactive Search Mode[/bold]")
    console.print("Type your query and press Enter (or 'quit' to exit)")
    console.print("=" * 50 + "\n")

    while True:
        try:
            query = Prompt.ask("[bold cyan]Query[/bold cyan]")
        except KeyboardInterrupt:
            console.print("\n[yellow]Exiting...[/yellow]")
            break

        if query.lower() in ("quit", "exit", "q", ""):
            console.print("[yellow]Exiting search mode.[/yellow]")
            break

        console.print("[yellow]Searching knowledge graph...[/yellow]")

        try:
            start = time.time()
            results = await cognee.search(query_text=query)
            if isinstance(results, list):
                result_items = results
            else:
                try:
                    result_items = list(results)
                except TypeError:
                    result_items = [results]
            elapsed = time.time() - start

            if result_items:
                console.print(
                    f"\n[green]Found {len(result_items)} result(s) in {elapsed:.2f}s:[/green]\n"
                )
                for i, r in enumerate(result_items, 1):
                    console.print(f"[bold]Result {i}:[/bold]")
                    console.print(r)
                    console.print()
            else:
                console.print(f"[yellow]No results found in {elapsed:.2f}s[/yellow]")

        except Exception as e:
            logger.error(f"Search error: {e}")
            console.print(f"[red]Error: {e}[/red]")


async def main(incremental: bool = False, auto_confirm: bool = False):
    """Main entry point."""
    load_project_env()
    success = await ingest_with_progress(
        incremental=incremental,
        auto_confirm=auto_confirm,
    )

    if success and sys.stdin.isatty():
        await interactive_search()
    elif success:
        console.print("[dim]Skipping interactive search (non-interactive input).[/dim]")

    console.print("\n[blue]Done![/blue]")
    return success


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Ingest markdown files into Cognee")
    parser.add_argument(
        "--incremental",
        action="store_true",
        help="Only process new/changed markdown files",
    )
    parser.add_argument(
        "--yes",
        action="store_true",
        help="Skip confirmation prompt",
    )
    args = parser.parse_args()

    try:
        result = asyncio.run(main(incremental=args.incremental, auto_confirm=args.yes))
        sys.exit(0 if result else 1)
    except KeyboardInterrupt:
        console.print("\n[yellow]Interrupted by user.[/yellow]")
        sys.exit(0)
