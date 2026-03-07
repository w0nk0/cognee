#!/usr/bin/env python3
"""
Ingest Obsidian notes into Cognee knowledge graph.
Filters by date and limits total notes for manageable processing.
"""

import asyncio
import os
import re
import sys
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

# Configuration
VAULT_PATH = Path.home() / "ObsidiMax"
DATASET_NAME = "obsidimax"
MAX_NOTES = 500  # Limit for manageable processing
YEARS_BACK = 3  # Only process notes from last N years


def get_note_metadata(filepath: Path) -> dict:
    """Extract metadata from note file."""
    stat = filepath.stat()
    mtime = datetime.fromtimestamp(stat.st_mtime)

    # Try to extract date from filename (common in daily notes)
    filename = filepath.stem
    date_match = re.search(r"(\d{4})[-_]?(\d{2})[-_]?(\d{2})", filename)

    if date_match:
        try:
            file_date = datetime(
                int(date_match.group(1)),
                int(date_match.group(2)),
                int(date_match.group(3)),
            )
        except ValueError:
            file_date = mtime
    else:
        file_date = mtime

    return {
        "path": filepath,
        "mtime": mtime,
        "file_date": file_date,
        "size": stat.st_size,
    }


def scan_vault(vault_path: Path, years_back: int, max_notes: int) -> list:
    """Scan vault and return filtered note list."""
    cutoff_date = datetime.now() - timedelta(days=years_back * 365)

    notes = []
    for md_file in vault_path.rglob("*.md"):
        # Skip hidden directories
        if any(part.startswith(".") for part in md_file.parts):
            continue

        meta = get_note_metadata(md_file)

        # Filter by date
        if meta["file_date"] >= cutoff_date:
            notes.append(meta)

    # Sort by modification time (newest first)
    notes.sort(key=lambda x: x["mtime"], reverse=True)

    # Limit count
    notes = notes[:max_notes]

    return notes


async def ingest_notes():
    import cognee

    print(f"Scanning vault: {VAULT_PATH}")
    print(f"Filter: Last {YEARS_BACK} years, max {MAX_NOTES} notes")

    notes = scan_vault(VAULT_PATH, YEARS_BACK, MAX_NOTES)

    if not notes:
        print("No notes found matching criteria.")
        return

    print(f"Found {len(notes)} notes to process")
    print(
        f"Date range: {notes[-1]['file_date'].date()} to {notes[0]['file_date'].date()}"
    )

    # Estimate time
    est_seconds = len(notes) * 90  # ~90 seconds per note (entity + summary)
    est_hours = est_seconds / 3600
    print(f"Estimated time: {est_hours:.1f} hours ({est_seconds / 60:.0f} minutes)")

    confirm = input("\nProceed? [y/N] ")
    if confirm.lower() != "y":
        print("Aborted.")
        return

    print("\nStarting ingestion...")

    processed = 0
    failed = 0

    for i, note in enumerate(notes, 1):
        try:
            # Read note content
            content = note["path"].read_text(encoding="utf-8")

            # Skip very short notes
            if len(content.strip()) < 50:
                print(f"[{i}/{len(notes)}] Skip (too short): {note['path'].name}")
                continue

            # Truncate very long notes
            if len(content) > 10000:
                content = content[:10000] + "\n...[truncated]"

            print(
                f"[{i}/{len(notes)}] Adding: {note['path'].name} ({len(content)} chars)"
            )

            await cognee.add(content, dataset_name=DATASET_NAME)
            processed += 1

        except Exception as e:
            print(f"[{i}/{len(notes)}] ERROR: {note['path'].name}: {e}")
            failed += 1

    print(f"\nAdded {processed} notes ({failed} failed)")
    print("\nNow run cognify to build the knowledge graph:")
    print(
        f"  python -c \"import asyncio; import cognee; asyncio.run(cognee.cognify(datasets='{DATASET_NAME}'))\""
    )


if __name__ == "__main__":
    asyncio.run(ingest_notes())
