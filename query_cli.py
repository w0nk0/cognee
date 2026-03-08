#!/usr/bin/env python3
"""Query CLI for Cognee Query Workbench backend.

Designed for shell-native workflows and LLM-driven usage.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request


def _request_json(method: str, url: str, payload: dict | None = None, timeout: int = 60):
    headers = {"Content-Type": "application/json"}
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    req = urllib.request.Request(url, method=method.upper(), data=data, headers=headers)
    with urllib.request.urlopen(req, timeout=timeout) as response:
        raw = response.read().decode("utf-8")
        return response.getcode(), json.loads(raw)


def _stream_query(base_url: str, query: str):
    qs = urllib.parse.urlencode({"query": query})
    url = f"{base_url}/api/query_stream?{qs}"
    req = urllib.request.Request(url, method="GET")
    with urllib.request.urlopen(req, timeout=180) as response:
        event_name = ""
        data_parts: list[str] = []
        while True:
            line = response.readline()
            if not line:
                break
            line = line.decode("utf-8", "replace").rstrip("\n")
            if line.startswith("event: "):
                event_name = line[len("event: ") :].strip()
            elif line.startswith("data: "):
                data_parts.append(line[len("data: ") :])
            elif line == "":
                payload = {}
                if data_parts:
                    try:
                        payload = json.loads("\n".join(data_parts))
                    except json.JSONDecodeError:
                        payload = {"raw": "\n".join(data_parts)}
                yield event_name, payload
                event_name = ""
                data_parts = []


def _print_human_results(results: list[dict], include_text: bool = True):
    if not results:
        print("No results returned.")
        return

    print(f"Returned {len(results)} ranked result(s):")
    for index, row in enumerate(results, start=1):
        score = row.get("score", 0.0)
        rtype = row.get("type", "unknown")
        text = str(row.get("text", ""))
        summary = text.replace("\n", " ")
        if len(summary) > 220:
            summary = summary[:217] + "..."
        print(f"{index:>2}. score={score:.4f} type={rtype}")
        if include_text:
            print(f"    {summary}")


def build_parser() -> argparse.ArgumentParser:
    epilog = """
Examples:
  python query_cli.py --query "obsidian graph"
  python query_cli.py --query "project timeline" --json
  python query_cli.py --query "release notes" --stream
  python query_cli.py --query "entity links" --base-url http://localhost:8088

Notes for LLM/shell agents:
  - Use --json for machine-readable output.
  - Use --stream to receive incremental phase updates from /api/query_stream.
  - This CLI does not mutate ingestion/cognify state; it only queries and reads stats/history.
  - The backend controls ranking and broad-recall selection.
""".strip()

    parser = argparse.ArgumentParser(
        prog="query_cli",
        description=(
            "Pure CLI interface for the query workbench backend. "
            "Runs ranked searches, can stream progressive results, and exposes a predictable "
            "JSON contract suitable for automation and LLM shell usage."
        ),
        formatter_class=argparse.RawTextHelpFormatter,
        epilog=epilog,
    )
    parser.add_argument(
        "--base-url",
        default=os.getenv("QUERY_BASE_URL", "http://localhost:5000"),
        help="Backend base URL (default: %(default)s)",
    )
    parser.add_argument("--query", required=True, help="Query text to execute")
    parser.add_argument(
        "--stream",
        action="store_true",
        help="Use streaming endpoint (/api/query_stream) and print progress as it arrives",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Emit final output as JSON (recommended for scripts/LLMs)",
    )
    parser.add_argument(
        "--no-text",
        action="store_true",
        help="Hide result text snippets in human mode",
    )
    return parser


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()

    base_url = args.base_url.rstrip("/")
    query = args.query.strip()
    if not query:
        print("Query cannot be empty", file=sys.stderr)
        return 2

    try:
        if args.stream:
            final_payload = {"results": [], "count": 0}
            for event_name, payload in _stream_query(base_url, query):
                if event_name == "progress":
                    if not args.json:
                        phase = payload.get("phase", "search")
                        count = len(payload.get("results", []) or [])
                        print(f"[progress] phase={phase} results={count}")
                elif event_name == "done":
                    final_payload = payload
                    break

            if args.json:
                print(json.dumps(final_payload, indent=2, ensure_ascii=False))
            else:
                _print_human_results(final_payload.get("results", []), include_text=not args.no_text)
            return 0

        status, payload = _request_json("POST", f"{base_url}/api/query", {"query": query})
        if status != 200:
            print(f"Query failed with HTTP {status}", file=sys.stderr)
            return 1

        if args.json:
            print(json.dumps(payload, indent=2, ensure_ascii=False))
        else:
            _print_human_results(payload.get("results", []), include_text=not args.no_text)
        return 0

    except urllib.error.HTTPError as exc:
        print(f"HTTP error: {exc}", file=sys.stderr)
        return 1
    except urllib.error.URLError as exc:
        print(f"Connection error: {exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
