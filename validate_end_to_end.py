#!/usr/bin/env python3
"""Deterministic HTTP validation for local Cognee app."""

import json
import sys
import urllib.error
import urllib.request


def get_json(url: str):
    with urllib.request.urlopen(url, timeout=15) as response:
        payload = response.read().decode("utf-8")
        return response.status, json.loads(payload)


def check(url: str):
    try:
        status, data = get_json(url)
        return status, data, None
    except urllib.error.HTTPError as exc:
        return exc.code, None, f"HTTPError: {exc}"
    except Exception as exc:
        return None, None, str(exc)


def main():
    urls = {
        "stats": "http://localhost:5000/api/stats",
        "ingest_status": "http://localhost:5000/api/ingest_status",
        "cognify_status": "http://localhost:5000/api/cognify_status",
        "export_graph": "http://localhost:5000/api/export_graph",
        "central_nodes": "http://localhost:5000/api/central_nodes",
    }

    failures = []
    results = {}

    for name, url in urls.items():
        status, data, error = check(url)
        results[name] = {"status": status, "error": error, "data": data}
        if status != 200:
            failures.append(f"{name}: {status} {error or ''}".strip())

    export_data = results.get("export_graph", {}).get("data") or {}
    nodes = export_data.get("nodes")
    edges = export_data.get("edges")
    if not isinstance(nodes, list):
        nodes = export_data.get("entities", [])
    if not isinstance(edges, list):
        edges = export_data.get("relationships", [])

    counts = {"nodes": len(nodes), "edges": len(edges)}
    if counts["nodes"] == 0 and counts["edges"] == 0:
        failures.append("export_graph returned empty graph")

    summary = {
        "ok": not failures,
        "counts": counts,
        "stats": results.get("stats", {}).get("data", {}),
        "ingest_status": results.get("ingest_status", {}).get("data", {}),
        "cognify_status": results.get("cognify_status", {}).get("data", {}),
        "failures": failures,
    }
    print(json.dumps(summary, indent=2))

    return 0 if not failures else 1


if __name__ == "__main__":
    raise SystemExit(main())
