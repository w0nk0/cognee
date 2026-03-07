#!/usr/bin/env python3
"""
Cognee Query Tool
=================
Search the knowledge graph without re-ingesting.
"""

import asyncio
import sys
from pathlib import Path
from datetime import datetime

from rich.console import Console
from rich.prompt import Prompt
from rich.table import Table
import time

console = Console()


async def search(query: str):
    """Execute a search query against the knowledge graph."""
    import cognee

    start = time.time()

    try:
        results = await cognee.search(query_text=query)
        elapsed = time.time() - start

        if results:
            console.print(
                f"\n[green]Found {len(results)} result(s) in {elapsed:.2f}s:[/green]\n"
            )
            for i, r in enumerate(results, 1):
                console.print(f"[bold]Result {i}:[/bold]")
                console.print(r)
                console.print()
        else:
            console.print(f"[yellow]No results found in {elapsed:.2f}s[/yellow]")

    except Exception as e:
        console.print(f"[red]Error: {e}[/red]")


async def main():
    """Main entry point."""
    os.chdir(Path(__file__).parent)
    import cognee

    console.print("[bold blue]Cognee Query Tool[/bold blue]")
    console.print("Search your ObsidiMax knowledge graph\n")
    console.print("Commands:")
    console.print("  - Type any query to search")
    console.print("  - 'quit' or 'q' to exit")
    console.print("  - 'stats' to show graph statistics\n")

    while True:
        try:
            query = Prompt.ask("[bold cyan]Query[/bold cyan]")
        except KeyboardInterrupt:
            console.print("\n[yellow]Exiting...[/yellow]")
            break

        if query.lower() in ("quit", "exit", "q"):
            break

        if query.lower() == "stats":
            # Show stats (if available)
            console.print("[yellow]Statistics feature coming soon...[/yellow]")
            continue

        if query.strip():
            await search(query)


if __name__ == "__main__":
    import os

    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        console.print("\n[yellow]Goodbye![/yellow]")
        sys.exit(0)
