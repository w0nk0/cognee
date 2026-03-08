#!/usr/bin/env python3
"""Smoke tests for query_cli.py."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
import urllib.request

BASE_URL = os.getenv("QUERY_TEST_BASE_URL", "http://localhost:5000")


def _server_alive() -> bool:
    try:
        with urllib.request.urlopen(f"{BASE_URL}/api/stats", timeout=5) as resp:
            return resp.status == 200
    except Exception:
        return False


def _start_server_if_needed() -> bool:
    if _server_alive():
        return False
    env = os.environ.copy()
    env["NO_BROWSER"] = "1"
    subprocess.Popen(
        [sys.executable, "comprehensive_app.py"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        env=env,
    )
    for _ in range(40):
        if _server_alive():
            return True
        time.sleep(0.5)
    raise RuntimeError("Server did not start")


def _run(cmd: list[str]) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, capture_output=True, text=True, timeout=120)


def main() -> int:
    started_here = _start_server_if_needed()
    try:
        help_run = _run([sys.executable, "query_cli.py", "--help"])
        assert help_run.returncode == 0, help_run.stderr
        assert "Pure CLI interface" in help_run.stdout
        assert "LLM/shell agents" in help_run.stdout

        json_run = _run(
            [
                sys.executable,
                "query_cli.py",
                "--query",
                "obsidian",
                "--json",
                "--base-url",
                BASE_URL,
            ]
        )
        assert json_run.returncode == 0, json_run.stderr
        payload = json.loads(json_run.stdout)
        assert isinstance(payload, dict)
        assert "results" in payload and isinstance(payload["results"], list)

        stream_run = _run(
            [
                sys.executable,
                "query_cli.py",
                "--query",
                "obsidian",
                "--stream",
                "--json",
                "--base-url",
                BASE_URL,
            ]
        )
        assert stream_run.returncode == 0, stream_run.stderr
        stream_payload = json.loads(stream_run.stdout)
        assert isinstance(stream_payload, dict)
        assert "results" in stream_payload

        print(json.dumps({"ok": True, "results": len(payload.get("results", []))}, indent=2))
        return 0
    except Exception as exc:
        print(json.dumps({"ok": False, "error": str(exc)}, indent=2))
        return 1
    finally:
        if started_here:
            try:
                req = urllib.request.Request(
                    f"{BASE_URL}/api/stop_system",
                    method="POST",
                    data=b"{}",
                    headers={"Content-Type": "application/json"},
                )
                urllib.request.urlopen(req, timeout=5).read()
            except Exception:
                pass


if __name__ == "__main__":
    raise SystemExit(main())
