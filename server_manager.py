#!/usr/bin/env python3
"""
Llama Server Manager
====================
Automatically manages llama-server instances for the comprehensive application.
Starts servers on demand, stops them when application exits.
"""

import os
import subprocess
import threading
import time
import logging
from pathlib import Path
from typing import Optional

from runtime_env import get_runtime_settings, load_project_env

# Setup logging
log_dir = Path(__file__).parent / "logs"
log_dir.mkdir(exist_ok=True)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    handlers=[
        logging.FileHandler(log_dir / "server_manager.log"),
        logging.StreamHandler(),
    ],
)
logger = logging.getLogger("ServerManager")

# Global variables for managing running processes
llm_process: Optional[subprocess.Popen] = None
embedding_process: Optional[subprocess.Popen] = None
servers_started = False
server_lock = threading.Lock()


def find_llama_server() -> Optional[str]:
    """Find llama-server binary in PATH or default locations"""
    # Check in PATH first
    try:
        result = subprocess.run(
            ["which", "llama-server"],
            capture_output=True,
            text=True,
            check=False,
        )
        if result.returncode == 0:
            return result.stdout.strip()
    except Exception:
        pass

    # Check in ~/.local/bin
    local_bin = Path.home() / ".local" / "bin" / "llama-server"
    if local_bin.exists() and local_bin.is_file():
        return str(local_bin)

    return None


def is_port_in_use(port: int) -> bool:
    """Check if a port is already in use"""
    import socket

    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.settimeout(1)
            s.connect(("127.0.0.1", port))
        return True
    except Exception:
        return False


def start_llm_server() -> Optional[subprocess.Popen]:
    """Start LLM server instance"""
    runtime = get_runtime_settings()
    port = 8080

    if is_port_in_use(port):
        logger.info(f"LLM server port {port} already in use")
        return None

    llama_server_bin = find_llama_server()
    if llama_server_bin is None:
        logger.error("llama-server binary not found in PATH or ~/.local/bin")
        raise RuntimeError("llama-server not found")

    cmd = [
        llama_server_bin,
        "-m",
        "/home/nico/LMStudio/models/Qwen3-4B-Q8_0.gguf",
        "--port",
        str(port),
        "--host",
        "127.0.0.1",
        "-c",
        "16384",
        "-ngl",
        "99",
        "-np",
        "1",
        "--jinja",
        "--chat-template",
        "chatml",
        "--cont-batching",
    ]

    logger.info(f"Starting LLM server: {' '.join(cmd)}")

    process = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        bufsize=1,
        universal_newlines=True,
    )

    return process


def start_embedding_server() -> Optional[subprocess.Popen]:
    """Start embedding server instance"""
    runtime = get_runtime_settings()
    port = 8090

    if is_port_in_use(port):
        logger.info(f"Embedding server port {port} already in use")
        return None

    llama_server_bin = find_llama_server()
    if llama_server_bin is None:
        logger.error("llama-server binary not found in PATH or ~/.local/bin")
        raise RuntimeError("llama-server not found")

    cmd = [
        llama_server_bin,
        "-m",
        "/home/nico/LMStudio/models/nomic-embed-text/nomic-embed-text-v1.5.Q4_K_M.gguf",
        "--port",
        str(port),
        "--host",
        "127.0.0.1",
        "-c",
        "4096",
        "-ngl",
        "99",
        "-np",
        "1",
        "--embedding",
        "--ubatch-size",
        "4096",
        "--batch-size",
        "4096",
    ]

    logger.info(f"Starting embedding server: {' '.join(cmd)}")

    process = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        bufsize=1,
        universal_newlines=True,
    )

    return process


def _drain_stream(stream, log_name):
    """Drain subprocess output to avoid PIPE deadlocks"""
    try:
        for line in iter(stream.readline, ""):
            if line.strip():
                logger.debug(f"{log_name}: {line.strip()}")
    except Exception as e:
        logger.debug(f"Error reading from {log_name} stream: {e}")
    finally:
        stream.close()


def _monitor_server(process: subprocess.Popen, name: str):
    """Monitor server process and log output"""
    out_thread = threading.Thread(
        target=_drain_stream,
        args=(process.stdout, f"{name} stdout"),
        daemon=True,
    )
    err_thread = threading.Thread(
        target=_drain_stream,
        args=(process.stderr, f"{name} stderr"),
        daemon=True,
    )
    out_thread.start()
    err_thread.start()


def start_servers() -> bool:
    """Start both LLM and embedding servers"""
    global llm_process, embedding_process, servers_started

    with server_lock:
        if servers_started:
            logger.info("Servers already started")
            return True

        try:
            logger.info("Starting Llama servers...")
            llm_process = start_llm_server()
            if llm_process:
                _monitor_server(llm_process, "LLM Server")

            embedding_process = start_embedding_server()
            if embedding_process:
                _monitor_server(embedding_process, "Embedding Server")

            # Wait for servers to start
            time.sleep(3)

            servers_started = True
            logger.info("Servers started successfully")
            return True

        except Exception as e:
            logger.error(f"Failed to start servers: {e}")
            stop_servers()
            return False


def stop_servers():
    """Stop all running server instances"""
    global llm_process, embedding_process, servers_started

    with server_lock:
        if not servers_started:
            logger.info("Servers already stopped")
            return

        logger.info("Stopping Llama servers...")

        if llm_process:
            try:
                logger.info("Stopping LLM server...")
                llm_process.terminate()
                try:
                    llm_process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    logger.warning(
                        "LLM server did not terminate gracefully, killing..."
                    )
                    llm_process.kill()
                    llm_process.wait(timeout=3)
                logger.info("LLM server stopped")
            except Exception as e:
                logger.error(f"Error stopping LLM server: {e}")
            llm_process = None

        if embedding_process:
            try:
                logger.info("Stopping embedding server...")
                embedding_process.terminate()
                try:
                    embedding_process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    logger.warning(
                        "Embedding server did not terminate gracefully, killing..."
                    )
                    embedding_process.kill()
                    embedding_process.wait(timeout=3)
                logger.info("Embedding server stopped")
            except Exception as e:
                logger.error(f"Error stopping embedding server: {e}")
            embedding_process = None

        servers_started = False
        logger.info("All servers stopped")


def check_servers_health() -> bool:
    """Check if servers are running and responding"""
    runtime = get_runtime_settings()
    import urllib.request
    import json

    endpoints = [
        (runtime["llm_models_url"], "LLM Server"),
        (runtime["embedding_models_url"], "Embedding Server"),
    ]

    for url, name in endpoints:
        try:
            logger.debug(f"Checking health of {name} at {url}")
            with urllib.request.urlopen(url, timeout=5) as response:
                data = json.loads(response.read().decode())
                if data.get("object") == "list":
                    logger.debug(f"{name} is healthy")
                else:
                    logger.warning(f"{name} returned unexpected response")
        except Exception as e:
            logger.error(f"Health check failed for {name}: {e}")
            return False

    return True


if __name__ == "__main__":
    load_project_env()
    start_servers()
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("Stopping servers...")
        stop_servers()
