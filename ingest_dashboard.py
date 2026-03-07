#!/usr/bin/env python3
"""
Cognee Ingestion Pipeline with Live Dashboard
==============================================

Run this AFTER starting the LLM servers with:
    ./start_parallel_servers.sh

Disables telemetry to avoid connection errors to test.prometh.ai.

Then run this script:
    python ingest_dashboard.py

Controls:
    - Press 'q' to quit
    - Press 'p' to pause/resume
"""

import os
from dotenv import load_dotenv

# Load .env file
load_dotenv()

# Disable telemetry to avoid connection errors
os.environ["TELEMETRY_DISABLED"] = "true"


import asyncio
import sys
import re
import time
from pathlib import Path
from datetime import datetime, timedelta
from collections import Counter

# Configuration
VAULT_PATH = Path.home() / "ObsidiMax"
DATASET_NAME = "obsidimax"
YEARS_BACK = 4  # Include notes from last N years
MAX_NOTES = 2500  # Safety limit (0 = no limit)
MIN_CHARS = 150  # Skip notes shorter than this
MAX_CHARS = 8000  # Truncate long notes

# === DATE EXTRACTION ===


def extract_years(content: str, filename: str) -> list:
    """Extract all valid years from content and filename."""
    years = []

    # ISO date: YYYY-MM-DD
    for m in re.finditer(r"\b(20\d{2})-(\d{1,2})-(\d{1,2})\b", content[:1500]):
        years.append(int(m.group(1)))

    # German date: DD.MM.YYYY
    for m in re.finditer(r"\b(\d{1,2})\.(\d{1,2})\.(20\d{2})\b", content[:1500]):
        years.append(int(m.group(3)))

    # Filename: YYMMDD
    m = re.search(r"_(\d{2})(\d{2})(\d{2})", filename)
    if m:
        yy = int(m.group(1))
        if 0 <= yy <= 26:
            years.append(2000 + yy)

    # Filename: YYYYMMDD
    m = re.search(r"(20\d{2})(\d{2})(\d{2})", filename)
    if m:
        years.append(int(m.group(1)))

    return [y for y in years if 2000 <= y <= 2026]


def scan_vault(years_back: int, max_notes: int, min_chars: int):
    """Scan vault and return filtered notes."""
    import datetime

    cutoff_year = 2027 - years_back
    notes = []

    for md in VAULT_PATH.rglob("*.md"):
        if any(part.startswith(".") for part in md.parts):
            continue

        try:
            content = md.read_text(encoding="utf-8")
        except:
            continue

        if len(content.strip()) < min_chars:
            continue

        years = extract_years(content, md.stem)

        if years:
            earliest = min(years)
            if earliest < cutoff_year:
                continue
            note_year = earliest
        else:
            # Fallback to mtime
            mtime = datetime.datetime.fromtimestamp(md.stat().st_mtime)
            if mtime.year < cutoff_year:
                continue
            note_year = mtime.year

        notes.append(
            {"path": md, "year": note_year, "size": len(content), "content": content}
        )

    notes.sort(key=lambda x: x["year"], reverse=True)

    if max_notes > 0:
        notes = notes[:max_notes]

    return notes


# === DASHBOARD ===


class Dashboard:
    def __init__(self):
        self.total_notes = 0
        self.processed = 0
        self.failed = 0
        self.skipped = 0
        self.start_time = None
        self.current_note = ""
        self.current_stage = ""
        self.paused = False
        self.running = True
        self.chars_processed = 0
        self.year_counts = Counter()
        self.errors = []

    def start(self, total):
        self.total_notes = total
        self.start_time = time.time()

    def update(self, note_name, stage, chars=0):
        self.current_note = note_name[:50]
        self.current_stage = stage
        self.chars_processed += chars

    def increment(self, success=True, year=None):
        if success:
            self.processed += 1
            if year:
                self.year_counts[year] += 1
        else:
            self.failed += 1

    def elapsed(self):
        if not self.start_time:
            return 0
        return time.time() - self.start_time

    def eta(self):
        if self.processed == 0:
            return 0
        rate = self.processed / self.elapsed()
        remaining = self.total_notes - self.processed - self.failed
        return remaining / rate if rate > 0 else 0

    def render(self):
        # Clear screen and render dashboard
        print("\033[2J\033[H", end="")  # Clear and move to top

        elapsed = timedelta(seconds=int(self.elapsed()))
        eta = timedelta(seconds=int(self.eta()))
        rate = self.processed / max(1, self.elapsed()) * 60  # per minute

        print("╔" + "═" * 68 + "╗")
        print("║" + "COGNEE INGESTION DASHBOARD".center(68) + "║")
        print("╠" + "═" * 68 + "╣")

        # Progress bar
        done = self.processed + self.failed
        pct = done / max(1, self.total_notes) * 100
        bar_len = 50
        filled = int(bar_len * done / max(1, self.total_notes))
        bar = "█" * filled + "░" * (bar_len - filled)
        print(f"║  [{bar}] {pct:5.1f}%  ║")
        print("╠" + "─" * 68 + "╣")

        # Stats
        print(
            f"║  Processed: {self.processed:4d}/{self.total_notes}    "
            f"Failed: {self.failed:3d}    "
            f"Rate: {rate:4.1f}/min   ║"
        )
        print(
            f"║  Elapsed: {str(elapsed):>10}    "
            f"ETA: {str(eta):>10}                      ║"
        )
        print("╠" + "─" * 68 + "╣")

        # Current
        print(f"║  Current: {self.current_note:<57}║")
        print(f"║  Stage:   {self.current_stage:<57}║")
        print("╠" + "─" * 68 + "╣")

        # Year breakdown
        print("║  By Year:                                                       ║")
        for year in sorted(self.year_counts.keys(), reverse=True)[:5]:
            count = self.year_counts[year]
            bar = "▓" * min(20, count // 2)
            print(f"║    {year}: {count:4d} {bar:<25}                         ║")

        print("╠" + "─" * 68 + "╣")

        # Recent errors
        if self.errors:
            print("║  Recent Errors:                                                 ║")
            for err in self.errors[-3:]:
                print(f"║    ✗ {err[:60]:<60}║")
            print("╠" + "─" * 68 + "╣")

        # Controls
        status = "PAUSED" if self.paused else "RUNNING"
        print(f"║  Status: {status:<10}  [q]uit  [p]ause                          ║")
        print("╚" + "═" * 68 + "╝")

    def add_error(self, msg):
        self.errors.append(msg)
        if len(self.errors) > 10:
            self.errors.pop(0)


# === MAIN ===


async def main():
    import cognee

    dashboard = Dashboard()

    # Print header (before dashboard)
    print("\n" + "=" * 60)
    print("Cognee Ingestion Pipeline")
    print("=" * 60)
    print(f"Vault: {VAULT_PATH}")
    print(f"Years: Last {YEARS_BACK} (>= {2027 - YEARS_BACK})")
    print(f"Max notes: {MAX_NOTES if MAX_NOTES > 0 else 'unlimited'}")
    print(f"Min chars: {MIN_CHARS}")
    print()

    # Scan
    print("Scanning vault...")
    notes = scan_vault(YEARS_BACK, MAX_NOTES, MIN_CHARS)

    if not notes:
        print("No notes found matching criteria.")
        return

    year_dist = Counter(n["year"] for n in notes)
    total_chars = sum(n["size"] for n in notes)

    print(f"\nFound {len(notes)} notes:")
    for y in sorted(year_dist.keys(), reverse=True):
        print(f"  {y}: {year_dist[y]} notes")

    print(f"\nTotal: {total_chars:,} chars (~{total_chars / 1000:.0f} KB)")
    est_minutes = len(notes) * 1.5
    print(f"Estimated: ~{est_minutes / 60:.1f} hours")

    print("\n" + "=" * 60)
    print("Make sure LLM servers are running: ./start_parallel_servers.sh")
    print("=" * 60)

    confirm = input("\nStart ingestion? [y/N] ")
    if confirm.lower() != "y":
        print("Aborted.")
        return

    # Initialize dashboard
    dashboard.start(len(notes))

    # Clear existing data
    print("\nClearing existing data...")
    try:
        await cognee.prune.prune_data()
    except Exception as e:
        print(f"Warning: Could not prune data: {e}")

    # Process notes
    for i, note in enumerate(notes, 1):
        if not dashboard.running:
            break

        while dashboard.paused:
            await asyncio.sleep(0.5)

        dashboard.update(note["path"].name, "Adding to dataset", note["size"])
        dashboard.render()

        try:
            content = note["content"][:MAX_CHARS]
            if len(note["content"]) > MAX_CHARS:
                content += "\n...[truncated]"

            await cognee.add(content, dataset_name=DATASET_NAME)
            dashboard.increment(success=True, year=note["year"])

        except Exception as e:
            dashboard.add_error(f"{note['path'].name[:30]}: {str(e)[:30]}")
            dashboard.increment(success=False)

        # Update display periodically
        if i % 5 == 0:
            dashboard.render()

    # Final status
    dashboard.current_note = "COMPLETE"
    dashboard.current_stage = f"Processed {dashboard.processed} notes"
    dashboard.render()

    print(f"\n\n✓ Ingestion complete!")
    print(f"  Processed: {dashboard.processed}")
    print(f"  Failed: {dashboard.failed}")
    print(f"  Time: {timedelta(seconds=int(dashboard.elapsed()))}")
    print(f"\nNext step: python cognify.py")


def handle_input(dashboard):
    # "Handle keyboard input in a separate thread."
    import threading
    import select

    def input_loop():
        while dashboard.running:
            if select.select([sys.stdin], [], [], 0.1)[0]:
                ch = sys.stdin.read(1)
                if ch == "q":
                    dashboard.running = False
                elif ch == "p":
                    dashboard.paused = not dashboard.paused

    thread = threading.Thread(target=input_loop, daemon=True)
    thread.start()
    return thread


if __name__ == "__main__":
    dashboard = Dashboard()

    # Set up non-blocking input
    import tty, termios

    old_settings = termios.tcgetattr(sys.stdin)
    try:
        tty.setcbreak(sys.stdin.fileno())
        handle_input(dashboard)
        asyncio.run(main())
    finally:
        termios.tcsetattr(sys.stdin, termios.TCSADRAIN, old_settings)
