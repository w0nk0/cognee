#!/usr/bin/env python3
"""Integration checks for the query-focused workbench UI and APIs.

Run with:
  python test_query_workbench.py
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path


BASE_URL = os.getenv("QUERY_TEST_BASE_URL", "http://localhost:5000")
TEST_QUERIES = [
    q.strip()
    for q in os.getenv("QUERY_TEST_QUERIES", "obsidian,graph,notes").split(",")
    if q.strip()
]


def http_request(method: str, endpoint: str, payload: dict | None = None):
    url = f"{BASE_URL}{endpoint}"
    headers = {"Content-Type": "application/json"}
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    req = urllib.request.Request(url, method=method.upper(), headers=headers, data=data)
    with urllib.request.urlopen(req, timeout=240) as response:
        raw = response.read().decode("utf-8")
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError:
            parsed = raw
        return response.getcode(), parsed


def server_alive() -> bool:
    try:
        status, _ = http_request("GET", "/api/stats")
        return status == 200
    except Exception:
        return False


def start_server_if_needed() -> bool:
    if server_alive():
        return False

    env = os.environ.copy()
    env["NO_BROWSER"] = "1"
    subprocess.Popen(
        [sys.executable, "comprehensive_app.py"],
        cwd=Path(__file__).parent,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        env=env,
    )
    for _ in range(40):
        if server_alive():
            return True
        time.sleep(0.5)
    raise RuntimeError("Server did not start in time")


def assert_true(condition: bool, message: str):
    if not condition:
        raise AssertionError(message)


def test_query_ui_definition() -> None:
    status, html = http_request("GET", "/query")
    assert_true(status == 200, f"/query returned {status}")
    assert_true(isinstance(html, str), "/query did not return HTML text")

    required_markers = [
        "Query Workbench",
        'id="queryInput"',
        'id="searchBtn"',
        'id="results"',
        'id="resultMeta"',
        'id="recentQueries"',
        'id="topQueries"',
        'id="centralNodes"',
        "Most Frequent Queries",
        "Most Connected Nodes",
        "result-text.clamped",
        "Show more",
    ]
    missing = [token for token in required_markers if token not in html]
    assert_true(not missing, f"/query missing UI markers: {missing}")


def test_query_history_and_results() -> dict:
    status, before = http_request("GET", "/api/history")
    assert_true(status == 200 and isinstance(before, list), "history read failed")
    before_len = len(before)

    query_results = []
    for query in TEST_QUERIES:
        status, payload = http_request("POST", "/api/query", {"query": query})
        assert_true(status == 200, f"query failed for '{query}' with status {status}")
        assert_true(isinstance(payload, dict), f"query payload not dict for '{query}'")
        assert_true(
            "results" in payload, f"query payload missing results for '{query}'"
        )
        assert_true(
            isinstance(payload["results"], list), f"results not list for '{query}'"
        )
        scores = [float(item.get("score", 0.0)) for item in payload["results"] if isinstance(item, dict)]
        assert_true(
            scores == sorted(scores, reverse=True),
            f"results not ranked by score for '{query}'",
        )
        query_results.append({"query": query, "count": len(payload["results"])})

    status, after = http_request("GET", "/api/history")
    assert_true(status == 200 and isinstance(after, list), "history re-read failed")
    assert_true(
        len(after) >= before_len + len(TEST_QUERIES),
        "history did not grow after running test queries",
    )

    newly_added = after[-len(TEST_QUERIES) :]
    newly_added_queries = [
        entry.get("query") for entry in newly_added if isinstance(entry, dict)
    ]
    expected_tail = TEST_QUERIES[-len(newly_added_queries) :]
    assert_true(
        newly_added_queries == expected_tail,
        f"history tail mismatch: expected {expected_tail}, got {newly_added_queries}",
    )

    total_results = sum(row["count"] for row in query_results)
    best_result = max((row["count"] for row in query_results), default=0)

    # Definition of done: several queries return a reasonable amount of results.
    assert_true(
        best_result >= 1,
        f"no query returned results: {query_results}",
    )
    assert_true(
        total_results >= 3,
        f"total results too low across queries: {query_results}",
    )
    assert_true(
        any(row["count"] >= 5 for row in query_results),
        f"expected at least one query with >=5 ranked results: {query_results}",
    )

    return {
        "queries": query_results,
        "history_before": before_len,
        "history_after": len(after),
    }


def test_query_insights_consistency() -> None:
    status, insights = http_request("GET", "/api/query_insights")
    assert_true(status == 200, f"/api/query_insights returned {status}")
    assert_true(isinstance(insights, dict), "query_insights payload is not a dict")

    totals = insights.get("totals")
    top_queries = insights.get("top_queries")
    recent_queries = insights.get("recent_queries")
    assert_true(isinstance(totals, dict), "query_insights.totals missing")
    assert_true(isinstance(top_queries, list), "query_insights.top_queries missing")
    assert_true(
        isinstance(recent_queries, list), "query_insights.recent_queries missing"
    )

    required_total_fields = {
        "total_queries",
        "successful_queries",
        "failed_queries",
        "success_rate",
    }
    assert_true(
        required_total_fields.issubset(set(totals.keys())),
        f"query_insights totals missing fields: {required_total_fields - set(totals.keys())}",
    )


def main() -> int:
    started_here = start_server_if_needed()
    try:
        test_query_ui_definition()
        history_summary = test_query_history_and_results()
        test_query_insights_consistency()
        print(
            json.dumps(
                {
                    "ok": True,
                    "base_url": BASE_URL,
                    "queries": history_summary["queries"],
                    "history_before": history_summary["history_before"],
                    "history_after": history_summary["history_after"],
                },
                indent=2,
            )
        )
        return 0
    except urllib.error.HTTPError as exc:
        print(json.dumps({"ok": False, "error": f"HTTPError: {exc}"}, indent=2))
        return 1
    except Exception as exc:
        print(json.dumps({"ok": False, "error": str(exc)}, indent=2))
        return 1
    finally:
        if started_here:
            try:
                http_request("POST", "/api/stop_system", {})
            except Exception:
                pass


if __name__ == "__main__":
    raise SystemExit(main())
