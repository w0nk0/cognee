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
import json
import os
import time
import logging
from datetime import datetime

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
ACTIVITY_LOG_FILE = BASE_DIR / "activity_log.jsonl"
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
) -> None:
    """Write machine-readable ingest status for UI/API polling."""
    progress_pct = (
        int((processed_files / total_files) * 100)
        if total_files and processed_files <= total_files
        else 0
    )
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


def _note_signature(path: Path) -> dict[str, int]:
    stat = path.stat()
    return {
        "mtime_ns": int(stat.st_mtime_ns),
        "size": int(stat.st_size),
    }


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


def load_manifest() -> dict[str, dict[str, int]]:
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


def save_manifest(manifest: dict[str, dict[str, int]]) -> None:
    tmp_path = INGEST_MANIFEST_FILE.with_suffix(".json.tmp")
    with open(tmp_path, "w") as f:
        json.dump(manifest, f)
    os.replace(tmp_path, INGEST_MANIFEST_FILE)


def collect_current_markdown_state() -> tuple[
    dict[str, dict[str, int]], dict[str, Path]
]:
    signatures: dict[str, dict[str, int]] = {}
    paths: dict[str, Path] = {}

    for note in sorted(VAULT_PATH.rglob("*.md")):
        if _is_stversion_path(note):
            continue
        key = _relative_note_key(note)
        signatures[key] = _note_signature(note)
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
    changed_keys = [
        key for key, sig in current_signatures.items() if old_manifest.get(key) != sig
    ]
    deleted_keys = set(old_manifest) - set(current_signatures)
    if incremental:
        updated_manifest = dict(old_manifest)
        for key in deleted_keys:
            updated_manifest.pop(key, None)
        save_manifest(updated_manifest)
    else:
        updated_manifest: dict[str, dict[str, int]] = {}

    if incremental:
        notes = [current_paths[key] for key in changed_keys]
        console.print(f"[cyan]Detected {len(notes)} changed markdown file(s).[/cyan]")
        console.print(
            "[dim]Change criteria: new file, missing manifest entry, or modified size/mtime.[/dim]"
        )
    else:
        notes = list(current_paths.values())

    if not incremental:
        console.print("\n[yellow]Clearing previous data...[/yellow]")
        try:
            await cognee.prune.prune_data()
            await cognee.prune.prune_system(metadata=True)
            logger.info("Pruned previous data")
        except Exception as e:
            logger.warning(f"Prune warning: {e}")
    elif not notes:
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
        try:
            await cognee.cognify(datasets=DATASET_NAME, incremental_loading=True)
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
            )
            write_activity_log(
                "ingest_complete",
                "Incremental sync complete: no changed files; cognify refreshed",
            )
            console.print(
                "[green]No changed markdown files. Cognify refresh complete.[/green]"
            )
            return True
        except Exception as e:
            logger.error(f"Incremental cognify failed with no changed files: {e}")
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
            )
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
            note_text, invalid_reason = _load_markdown_text(note)
            if note_text is None:
                skipped_count += 1
                message = (
                    f"Skipping {note.name}: invalid markdown content ({invalid_reason})"
                )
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

            try:
                # Ingest markdown as raw text to avoid binary loader misclassification by signature.
                ingested_text = f"[SOURCE_FILE] {note}\n\n{note_text}"
                await cognee.add(ingested_text, dataset_name=DATASET_NAME)
                added_count += 1
                last_ingested_file = str(note)
                last_changed_file = str(note)
                if note_key in current_signatures:
                    updated_manifest[note_key] = current_signatures[note_key]
                    save_manifest(updated_manifest)
                logger.info(f"Added: {note.name}")
                write_activity_log(
                    "ingest_file", f"Successfully ingested: {note.name}", str(note)
                )
            except Exception as e:
                failed_count += 1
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

    # Ensure Kuzu lock is removed before cognify
    from database_manager import force_remove_kuzu_lock

    _cognify_lock_result = force_remove_kuzu_lock()
    if _cognify_lock_result["removed"]:
        console.print(
            f"[yellow]Lock removed before cognify: {_cognify_lock_result['message']}"
        )

    with console.status(
        "[bold green]Processing (this can take several minutes)...[/bold green]"
    ):
        try:
            try:
                await cognee.cognify(
                    datasets=DATASET_NAME,
                    incremental_loading=incremental,
                )
            except TypeError:
                await cognee.cognify(datasets=DATASET_NAME)

            cognify_time = time.time() - cognify_start
            logger.info(f"Knowledge graph built in {cognify_time:.1f}s")
            console.print(
                f"  [green]✓ Knowledge graph built in {cognify_time:.1f}s[/green]"
            )
        except Exception as e:
            logger.error(f"Cognify failed: {e}")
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
            )
            console.print(f"  [red]✗ Error: {e}[/red]")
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
    )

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
