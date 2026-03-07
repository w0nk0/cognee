#!/usr/bin/env python3
"""
Database Manager Module

Provides utilities for managing database locks and ensuring clean database state,
especially for Kuzu graph database which can leave stale lock files.

This module implements AGGRESSIVE lock removal to ensure the Kuzu database
can always be accessed, even after crashes or unclean shutdowns.
"""

from __future__ import annotations

import atexit
import fcntl
import logging
import os
import signal
import subprocess
import sys
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Optional

# Configure logging
logger = logging.getLogger(__name__)

# Lock tracking for monitoring
_lock_removal_count = 0
_lock_removal_lock = threading.Lock()
_last_lock_path: Optional[Path] = None


def _get_lock_removal_count() -> int:
    """Get the number of times locks have been removed (for monitoring)."""
    with _lock_removal_lock:
        return _lock_removal_count


def _increment_lock_removal_count():
    """Increment the lock removal counter."""
    global _lock_removal_count
    with _lock_removal_lock:
        _lock_removal_count += 1


def _find_site_packages(base_dir: Optional[Path] = None) -> Optional[Path]:
    """Find local .venv site-packages across lib/lib64 and Python versions."""
    if base_dir is None:
        base_dir = Path(__file__).parent

    for lib_dir in (base_dir / ".venv" / "lib", base_dir / ".venv" / "lib64"):
        if not lib_dir.exists():
            continue
        candidates = sorted(lib_dir.glob("python*/site-packages"), reverse=True)
        if candidates:
            return candidates[0]
    return None


def _get_kuzu_lock_path(base_dir: Optional[Path] = None) -> Optional[Path]:
    """Find the Kuzu lock file path in the cognee database directory."""
    if base_dir is None:
        base_dir = Path(__file__).parent

    site_packages = _find_site_packages(base_dir)
    if site_packages is not None:
        lock_path = (
            site_packages
            / "cognee"
            / ".cognee_system"
            / "databases"
            / "cognee_graph_kuzu.lock"
        )
        return lock_path

    # Fallback: search dynamically
    for lib_dir in (base_dir / ".venv" / "lib", base_dir / ".venv" / "lib64"):
        if not lib_dir.exists():
            continue
        candidates = sorted(lib_dir.glob("python*/site-packages"), reverse=True)
        if candidates:
            return (
                candidates[0]
                / "cognee"
                / ".cognee_system"
                / "databases"
                / "cognee_graph_kuzu.lock"
            )
    return None


def is_kuzu_locked(base_dir: Optional[Path] = None) -> dict:
    """
    Comprehensive check to determine if Kuzu database is locked.

    Uses multiple methods:
    1. Check if lock file exists
    2. Use lsof to check if any process has the file open
    3. Use fcntl flock to test if lock is held
    4. Try to open file for writing

    Returns:
        dict with keys:
            - locked: bool - whether database appears locked
            - lock_exists: bool - whether lock file exists
            - lock_path: str - path to lock file
            - method: str - which method detected the lock
            - pid: Optional[int] - PID holding the lock (if detectable)
    """
    result = {
        "locked": False,
        "lock_exists": False,
        "lock_path": None,
        "method": None,
        "pid": None,
        "error": None,
    }

    lock_path = _get_kuzu_lock_path(base_dir)
    if lock_path is None:
        result["error"] = "Could not determine lock file path"
        return result

    result["lock_path"] = str(lock_path)
    global _last_lock_path
    _last_lock_path = lock_path

    if not lock_path.exists():
        return result

    result["lock_exists"] = True

    # Method 1: Check with lsof
    try:
        lsof_result = subprocess.run(
            ["lsof", "-F", "p", str(lock_path)],
            capture_output=True,
            text=True,
            timeout=5,
        )
        if lsof_result.returncode == 0 and lsof_result.stdout.strip():
            # Parse PID from lsof output (format: "p<PID>")
            for line in lsof_result.stdout.strip().split("\n"):
                if line.startswith("p"):
                    try:
                        result["pid"] = int(line[1:])
                        result["locked"] = True
                        result["method"] = "lsof"
                        return result
                    except ValueError:
                        pass
    except (subprocess.TimeoutExpired, FileNotFoundError, Exception):
        pass

    # Method 2: Check with fcntl flock
    try:
        with open(lock_path, "r") as f:
            try:
                # Try to acquire an exclusive non-blocking lock
                fcntl.flock(f.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                # If we get here, lock is not held
                fcntl.flock(f.fileno(), fcntl.LOCK_UN)
            except (IOError, OSError, BlockingIOError):
                # Lock is held by another process
                result["locked"] = True
                result["method"] = "fcntl"
                return result
    except Exception:
        pass

    # Method 3: Try to open for writing
    try:
        fd = os.open(lock_path, os.O_RDWR)
        os.close(fd)
    except (IOError, OSError):
        result["locked"] = True
        result["method"] = "open"
        return result

    return result


def get_kuzu_lock_holder_pid(base_dir: Optional[Path] = None) -> Optional[int]:
    """Get the PID of the process holding the Kuzu lock, if any."""
    lock_info = is_kuzu_locked(base_dir)
    return lock_info.get("pid")


def kill_kuzu_lock_holder(
    base_dir: Optional[Path] = None, grace_period: float = 2.0
) -> dict:
    """
    Attempt to terminate the process holding the Kuzu lock.

    Args:
        base_dir: Base directory of the project
        grace_period: Time to wait between SIGTERM and SIGKILL

    Returns:
        dict with keys:
            - success: bool - whether termination was successful
            - pid: Optional[int] - PID that was targeted
            - killed: bool - whether process was killed
            - message: str - human-readable status
    """
    result = {
        "success": False,
        "pid": None,
        "killed": False,
        "message": "",
    }

    pid = get_kuzu_lock_holder_pid(base_dir)
    if pid is None:
        result["message"] = "No lock holder found"
        return result

    result["pid"] = pid

    try:
        # Try graceful termination first
        os.kill(pid, signal.SIGTERM)
        result["message"] = f"Sent SIGTERM to process {pid}"

        # Wait for process to exit
        time.sleep(grace_period)

        # Check if process still exists
        try:
            os.kill(pid, 0)  # Signal 0 checks if process exists
            # Process still exists, force kill
            os.kill(pid, signal.SIGKILL)
            result["killed"] = True
            result["message"] = f"Force-killed process {pid}"
            time.sleep(0.5)  # Brief wait after SIGKILL
        except ProcessLookupError:
            # Process exited gracefully
            result["success"] = True
            result["message"] = f"Process {pid} terminated gracefully"

    except ProcessLookupError:
        result["success"] = True
        result["message"] = f"Process {pid} already terminated"
    except PermissionError:
        result["message"] = f"Permission denied to terminate process {pid}"
    except Exception as e:
        result["message"] = f"Failed to terminate process {pid}: {e}"

    return result


def wait_for_kuzu_unlock(
    base_dir: Optional[Path] = None, timeout: float = 30.0, initial_delay: float = 0.5
) -> dict:
    """
    Wait for Kuzu lock to be released with exponential backoff.

    Args:
        base_dir: Base directory of the project
        timeout: Maximum time to wait in seconds
        initial_delay: Initial delay between checks (doubles each iteration)

    Returns:
        dict with keys:
            - success: bool - whether lock was released
            - waited: float - total time waited
            - attempts: int - number of check attempts
            - message: str - human-readable status
    """
    result = {
        "success": False,
        "waited": 0.0,
        "attempts": 0,
        "message": "",
    }

    start_time = time.time()
    delay = initial_delay
    attempts = 0

    while time.time() - start_time < timeout:
        attempts += 1
        lock_info = is_kuzu_locked(base_dir)

        if not lock_info["locked"]:
            elapsed = time.time() - start_time
            result["success"] = True
            result["waited"] = elapsed
            result["attempts"] = attempts
            result["message"] = (
                f"Lock released after {elapsed:.2f}s ({attempts} attempts)"
            )
            return result

        time.sleep(delay)
        delay = min(delay * 2, 5.0)  # Cap at 5 seconds

    elapsed = time.time() - start_time
    result["waited"] = elapsed
    result["attempts"] = attempts
    result["message"] = f"Timeout after {elapsed:.2f}s ({attempts} attempts)"
    return result


def force_remove_kuzu_lock(base_dir: Optional[Path] = None) -> dict:
    """
    AGGRESSIVELY remove the Kuzu lock file using multiple methods.

    This function:
    1. Checks if lock exists
    2. Attempts to kill any process holding the lock
    3. Uses rm -f as a fallback
    4. Verifies removal

    Returns:
        dict with keys:
            - success: bool - whether removal succeeded
            - lock_existed: bool - whether lock file was found
            - was_held: bool - whether lock was held by a process
            - removed: bool - whether lock was removed
            - killed_process: bool - whether a process was killed
            - path: str - path to the lock file
            - message: str - human-readable status
            - error: Optional[str] - error message if failed
    """
    result = {
        "success": False,
        "lock_existed": False,
        "was_held": False,
        "removed": False,
        "killed_process": False,
        "path": None,
        "message": "",
        "error": None,
    }

    lock_path = _get_kuzu_lock_path(base_dir)
    if lock_path is None:
        result["error"] = "Could not determine Kuzu lock file path"
        result["message"] = result["error"]
        return result

    result["path"] = str(lock_path)

    if not lock_path.exists():
        result["success"] = True
        result["message"] = "No lock file found (database already unlocked)"
        return result

    result["lock_existed"] = True

    # Check if lock is held
    lock_info = is_kuzu_locked(base_dir)
    result["was_held"] = lock_info["locked"]

    # If lock is held, try to kill the holder
    if lock_info["locked"] and lock_info.get("pid"):
        kill_result = kill_kuzu_lock_holder(base_dir)
        result["killed_process"] = kill_result.get("killed", False)
        logger.info(f"Lock holder termination: {kill_result['message']}")

    # Try multiple removal methods
    removal_methods = [
        # Method 1: Direct unlink
        lambda: lock_path.unlink(missing_ok=True),
        # Method 2: rm -f command
        lambda: subprocess.run(
            ["rm", "-f", str(lock_path)],
            capture_output=True,
            check=True,
        ),
        # Method 3: Python os.remove
        lambda: os.remove(str(lock_path)),
    ]

    for i, method in enumerate(removal_methods, 1):
        try:
            method()
            if not lock_path.exists():
                result["removed"] = True
                result["success"] = True
                _increment_lock_removal_count()
                if result["was_held"]:
                    result["message"] = (
                        f"Force-removed held lock file (killed process): {lock_path}"
                    )
                else:
                    result["message"] = f"Removed stale lock file: {lock_path}"
                logger.info(f"Lock removal method {i} succeeded: {result['message']}")
                return result
        except Exception as e:
            logger.debug(f"Lock removal method {i} failed: {e}")
            continue

    # All methods failed
    result["error"] = f"All removal methods failed for {lock_path}"
    result["message"] = result["error"]
    return result


@contextmanager
def with_kuzu_lock_released(
    base_dir: Optional[Path] = None, max_retries: int = 3, retry_delay: float = 1.0
):
    """
    Context manager that ensures Kuzu lock is released before and after operation.

    Usage:
        with with_kuzu_lock_released():
            # Your code that accesses Kuzu
            cognee.cognify(...)

    Args:
        base_dir: Base directory of the project
        max_retries: Maximum number of times to retry if lock reappears
        retry_delay: Delay between retries in seconds

    Yields:
        dict: Status information about lock removal
    """
    status = {"initial_removal": None, "final_removal": None, "retries": 0}

    # Remove lock before operation
    status["initial_removal"] = force_remove_kuzu_lock(base_dir)
    if status["initial_removal"]["removed"]:
        logger.info(
            f"Pre-operation lock removal: {status['initial_removal']['message']}"
        )

    try:
        yield status
    except Exception as e:
        # Check if error might be lock-related
        error_str = str(e).lower()
        if "lock" in error_str or "database" in error_str or "kuzu" in error_str:
            logger.warning(
                f"Exception during Kuzu operation (might be lock-related): {e}"
            )
            # Try to remove lock and retry
            for attempt in range(max_retries):
                retry_status = force_remove_kuzu_lock(base_dir)
                status["retries"] += 1
                if retry_status["removed"]:
                    logger.info(
                        f"Retry {attempt + 1}: Lock removed, re-raising exception"
                    )
                    time.sleep(retry_delay)
                    break
        raise
    finally:
        # Always try to clean up lock after operation
        status["final_removal"] = force_remove_kuzu_lock(base_dir)
        if status["final_removal"]["removed"]:
            logger.info(
                f"Post-operation lock removal: {status['final_removal']['message']}"
            )


def ensure_kuzu_unlocked(
    base_dir: Optional[Path] = None,
    force: bool = False,
    max_wait_seconds: float = 0,
) -> dict:
    """
    Ensure Kuzu database is unlocked by removing stale lock files.

    This is the main entry point for lock removal. It uses force_remove_kuzu_lock
    internally for aggressive removal.

    Args:
        base_dir: Base directory of the project (defaults to file's parent)
        force: If True, remove lock even if it appears held (use with caution)
        max_wait_seconds: Maximum time to wait for lock to be released (0 = don't wait)

    Returns:
        dict with keys:
            - success: bool - whether the operation succeeded
            - lock_existed: bool - whether a lock file was found
            - was_held: bool - whether the lock was held by a process
            - removed: bool - whether the lock was removed
            - path: str - path to the lock file (or where it would be)
            - message: str - human-readable status message
    """
    # If max_wait is specified, try waiting first
    if max_wait_seconds > 0:
        wait_result = wait_for_kuzu_unlock(base_dir, timeout=max_wait_seconds)
        if wait_result["success"]:
            return {
                "success": True,
                "lock_existed": True,
                "was_held": True,
                "removed": False,
                "path": wait_result.get("message"),
                "message": f"Lock released naturally: {wait_result['message']}",
            }

    # Use aggressive removal
    result = force_remove_kuzu_lock(base_dir)

    # If force is False and lock was held, respect that
    if not force and result["was_held"] and not result["killed_process"]:
        result["success"] = False
        result["message"] = (
            f"Lock file is held by a running process (use force=True to override): {result['path']}"
        )

    return result


def get_database_status(base_dir: Optional[Path] = None) -> dict:
    """
    Get the current status of the database locks.

    Returns:
        dict with database status information
    """
    lock_path = _get_kuzu_lock_path(base_dir)
    lock_info = is_kuzu_locked(base_dir)

    status = {
        "kuzu_lock_path": str(lock_path) if lock_path else None,
        "kuzu_lock_exists": lock_info["lock_exists"],
        "kuzu_lock_held": lock_info["locked"],
        "kuzu_lock_method": lock_info.get("method"),
        "kuzu_lock_holder_pid": lock_info.get("pid"),
        "lock_removal_count": _get_lock_removal_count(),
    }

    return status


def _cleanup_on_exit():
    """Cleanup function registered with atexit to remove lock on program exit."""
    try:
        global _last_lock_path
        lock_path = _last_lock_path or _get_kuzu_lock_path()
        if lock_path and lock_path.exists():
            try:
                lock_path.unlink(missing_ok=True)
                logger.info(f"Cleanup on exit: Removed lock file {lock_path}")
            except Exception:
                pass
    except Exception:
        pass


def _signal_handler(signum, frame):
    """Signal handler to clean up lock on SIGINT/SIGTERM."""
    logger.info(f"Received signal {signum}, cleaning up lock...")
    _cleanup_on_exit()
    # Re-raise the signal for default handling
    signal.default_int_handler(signum, frame)


def register_lock_cleanup():
    """Register cleanup handlers for lock removal on exit."""
    atexit.register(_cleanup_on_exit)
    signal.signal(signal.SIGINT, _signal_handler)
    signal.signal(signal.SIGTERM, _signal_handler)


# Module-level initialization: aggressive lock removal on import
# This ensures the lock is removed whenever this module is imported
def _module_init():
    """Initialize module: remove any existing lock and register cleanup."""
    try:
        # Remove lock immediately on import
        result = force_remove_kuzu_lock()
        if result["removed"]:
            logger.info(f"Module init: {result['message']}")

        # Register cleanup handlers
        register_lock_cleanup()
    except Exception as e:
        logger.debug(f"Module init error (non-critical): {e}")


# Run initialization
_module_init()

# Convenience exports
__all__ = [
    "ensure_kuzu_unlocked",
    "force_remove_kuzu_lock",
    "wait_for_kuzu_unlock",
    "kill_kuzu_lock_holder",
    "is_kuzu_locked",
    "get_database_status",
    "with_kuzu_lock_released",
    "register_lock_cleanup",
]
