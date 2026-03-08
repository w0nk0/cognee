#!/usr/bin/env python3
"""Single-command launcher for llama servers + comprehensive app."""

# IMPORTANT: Import and run database lock removal BEFORE any other imports
# that might touch the Kuzu database
import sys
from pathlib import Path

# Add current directory to path for imports
BASE_DIR = Path(__file__).parent
sys.path.insert(0, str(BASE_DIR))

# Aggressively remove Kuzu lock before any other operations
from database_manager import force_remove_kuzu_lock

_lock_result = force_remove_kuzu_lock()
if _lock_result["removed"]:
    print(f"[Lock Check] {_lock_result['message']}")

import argparse
import atexit
import signal
import socket
import subprocess
import time
from dataclasses import dataclass

import comprehensive_app
import server_manager
from runtime_env import get_runtime_settings, load_project_env


def _is_port_busy(port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.settimeout(0.5)
        return sock.connect_ex(("127.0.0.1", port)) == 0


def _listener_hint(port: int) -> str:
    try:
        result = subprocess.run(
            ["lsof", "-nP", f"-iTCP:{port}", "-sTCP:LISTEN"],
            capture_output=True,
            text=True,
            check=False,
        )
        lines = [line for line in result.stdout.splitlines() if line.strip()]
        if len(lines) >= 2:
            return lines[1]
    except Exception:
        pass
    return "unknown process"


def _wait_for_servers(timeout_seconds: int) -> bool:
    deadline = time.time() + timeout_seconds
    while time.time() < deadline:
        if server_manager.check_servers_health():
            return True
        time.sleep(1)
    return False


@dataclass
class LauncherState:
    started_llama_servers: bool = False
    cleaned: bool = False


STATE = LauncherState()
_last_sigterm_at: float | None = None


def _jobs_active() -> bool:
    try:
        ingest_running = bool(comprehensive_app.get_ingest_details().get("running"))
    except Exception:
        ingest_running = False

    try:
        cognify_running = bool(comprehensive_app.get_cognify_status().get("running"))
    except Exception:
        cognify_running = False

    return ingest_running or cognify_running


def cleanup() -> None:
    if STATE.cleaned:
        return
    STATE.cleaned = True

    comprehensive_app.stop_background_processes()
    if STATE.started_llama_servers:
        server_manager.stop_servers()


def _handle_signal(signum, frame):
    global _last_sigterm_at
    del frame

    if signum == signal.SIGTERM and _jobs_active():
        now = time.time()
        if _last_sigterm_at is None or (now - _last_sigterm_at) > 10:
            _last_sigterm_at = now
            print(
                "\nReceived SIGTERM while ingest/cognify is active; ignoring once to protect long-running jobs. "
                "Send SIGTERM again within 10s to force shutdown."
            )
            return

    print(f"\nReceived signal {signum}. Shutting down...")
    raise KeyboardInterrupt


def _resolve_app_port(primary_port: int, fallback_port: int | None) -> int:
    if not _is_port_busy(primary_port):
        return primary_port

    message = (
        f"App port {primary_port} is already in use by {_listener_hint(primary_port)}."
    )

    if fallback_port and not _is_port_busy(fallback_port):
        print(f"{message} Using fallback port {fallback_port}.")
        return fallback_port

    if fallback_port:
        raise RuntimeError(
            f"{message} Fallback port {fallback_port} is also busy by "
            f"{_listener_hint(fallback_port)}."
        )

    raise RuntimeError(f"{message} No fallback port configured.")


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Run llama servers and comprehensive app together"
    )
    parser.add_argument("--app-port", type=int, default=5000)
    parser.add_argument("--fallback-port", type=int, default=8088)
    parser.add_argument("--open-browser", action="store_true")
    parser.add_argument(
        "--http-request-logs",
        action="store_true",
        help="Enable per-request HTTP logging for the GUI server",
    )
    parser.add_argument("--llama-wait-seconds", type=int, default=45)
    args = parser.parse_args()

    load_project_env()
    runtime = get_runtime_settings()
    print("Runtime settings loaded")
    print(f"- LLM endpoint: {runtime['llm_endpoint']}")
    print(f"- Embedding endpoint: {runtime['embedding_endpoint']}")

    atexit.register(cleanup)
    comprehensive_app.register_shutdown_hook(cleanup)
    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    if server_manager.check_servers_health():
        print("Llama servers already healthy; using existing processes.")
    else:
        print("Llama servers not healthy; starting managed llama servers...")
        if not server_manager.start_servers():
            print("Failed to start llama servers.")
            return 1
        STATE.started_llama_servers = True

    if not _wait_for_servers(args.llama_wait_seconds):
        print("Llama servers failed health checks after startup timeout.")
        return 1

    app_port = _resolve_app_port(args.app_port, args.fallback_port)
    print(f"Starting comprehensive app on http://localhost:{app_port}")
    print("Press Ctrl+C to stop launcher and managed processes")

    try:
        comprehensive_app.start_server(
            port=app_port,
            open_browser=args.open_browser,
            fallback_port=None,
            request_logs=args.http_request_logs,
        )
        return 0
    except KeyboardInterrupt:
        print("Launcher interrupted.")
        return 0
    except Exception as exc:
        print(f"Launcher failed: {exc}")
        return 1
    finally:
        cleanup()


if __name__ == "__main__":
    sys.exit(main())
