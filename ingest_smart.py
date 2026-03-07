#!/usr/bin/env python3
"""
Ingest Obsidian notes into Cognee with smart date-based filtering.
"""

import asyncio
import re
import sys
from pathlib import Path
from collections import Counter

sys.path.insert(0, str(Path(__file__).parent))

VAULT_PATH = Path.home() / "ObsidiMax" # / "_IMPORT_"
DATASET_NAME = "obsidimax"

# === CONFIGURATION ===
# Years to include (e.g., 3 = last 3 years: 2024, 2025, 2026)
YEARS_BACK = 3

# Maximum notes to process (safety limit)
MAX_NOTES = 5000

# Skip notes shorter than this
MIN_CHARS = 150

# Truncate long notes to this many characters
MAX_CHARS = 3000


def extract_years(content: str, filename: str) -> list:
    """Extract all valid years from content and filename."""
    years = []

    # ISO date: YYYY-MM-DD (e.g., 2024-01-15)
    for m in re.finditer(r"\b(20\d{2})-(\d{1,2})-(\d{1,2})\b", content[:1500]):
        year = int(m.group(1))
        if 2000 <= year <= 2026:
            years.append(year)

    # German date: DD.MM.YYYY (e.g., 15.01.2024)
    for m in re.finditer(r"\b(\d{1,2})\.(\d{1,2})\.(20\d{2})\b", content[:1500]):
        year = int(m.group(3))
        if 2000 <= year <= 2026:
            years.append(year)

    # Filename: YYMMDD format (e.g., _240115 = Jan 15, 2024)
    m = re.search(r"_(\d{2})(\d{2})(\d{2})", filename)
    if m:
        yy = int(m.group(1))
        if 0 <= yy <= 26:
            years.append(2000 + yy)

    # Filename: YYYYMMDD format (e.g., 20240115)
    m = re.search(r"(20\d{2})(\d{2})(\d{2})", filename)
    if m:
        year = int(m.group(1))
        if 2000 <= year <= 2026:
            years.append(year)

    return years


def scan_vault(years_back: int, max_notes: int, min_chars: int):
    """Scan vault and return filtered notes."""
    import datetime

    cutoff_year = 2027 - years_back  # e.g., 2027 - 2 = 2025
    notes = []

    for md in VAULT_PATH.rglob("*.md"):
        # Skip hidden directories
        if any(part.startswith(".") for part in md.parts):
            continue

        try:
            content = md.read_text(encoding="utf-8")
        except:
            continue

        # Skip short notes
        if len(content.strip()) < min_chars:
            continue

        # Extract years
        years = extract_years(content, md.stem)

        if years:
            # Use earliest year as creation date
            earliest_year = min(years)
            if earliest_year < cutoff_year:
                continue
            note_year = earliest_year
        else:
            # No date found - use mtime as fallback
            mtime = datetime.datetime.fromtimestamp(md.stat().st_mtime)
            if mtime.year < cutoff_year:
                continue
            note_year = mtime.year

        notes.append(
            {"path": md, "year": note_year, "size": len(content), "content": content}
        )

    # Sort by year (newest first)
    notes.sort(key=lambda x: x["year"], reverse=True)

    return notes[:max_notes]


async def main():
    import cognee

    print("=" * 60)
    print("Cognee Ingestion - Date-Based Filter")
    print("=" * 60)
    print(f"Vault: {VAULT_PATH}")
    print(f"Years: Last {YEARS_BACK} years (>= {2027 - YEARS_BACK})")
    print(f"Max notes: {MAX_NOTES}")
    print(f"Min chars: {MIN_CHARS}")
    print()

    print("Scanning vault...")
    notes = scan_vault(YEARS_BACK, MAX_NOTES, MIN_CHARS)

    if not notes:
        print("No notes found matching criteria.")
        return

    # Stats
    year_dist = Counter(n["year"] for n in notes)
    total_chars = sum(n["size"] for n in notes)

    print(f"\nFound {len(notes)} notes:")
    for y in sorted(year_dist.keys(), reverse=True):
        print(f"  {y}: {year_dist[y]} notes")

    print(f"\nTotal content: {total_chars:,} chars (~{total_chars / 1000:.0f} KB)")

    # Time estimate
    est_minutes = len(notes) * 1.5
    est_hours = est_minutes / 60
    print(f"\nEstimated time: {est_hours:.1f} hours (~{est_minutes:.0f} minutes)")
    print("(Based on ~90 seconds per note for entity extraction + summarization)")

    print("\n" + "=" * 60)
    confirm = input("Proceed with ingestion? [y/N] ")
    if confirm.lower() != "y":
        print("Aborted.")
        return

    # Clear existing data
    print("\nClearing existing data...")
    await cognee.prune.prune_data()

    # Ingest
    print("\nIngesting notes...")
    processed = 0

    for i, note in enumerate(notes, 1):
        try:
            content = note["content"][:MAX_CHARS]
            if len(note["content"]) > MAX_CHARS:
                content += "\n...[truncated]"

            print(f"[{i}/{len(notes)}] {note['path'].name[:50]} ({note['year']})")
            await cognee.add(content, dataset_name=DATASET_NAME)
            processed += 1

        except Exception as e:
            print(f"  ERROR: {e}")

    print(f"\n✓ Added {processed} notes to dataset '{DATASET_NAME}'")
    print("\nNext step: Build the knowledge graph")
    print("  python cognify.py")


if __name__ == "__main__":
    asyncio.run(main())
