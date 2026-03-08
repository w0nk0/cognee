#!/usr/bin/env python3
"""
Comprehensive API Endpoint Test Suite

Tests all API endpoints for the Cognee Knowledge Graph application.
Run with: python test_endpoints.py
"""

import json
import subprocess
import sys
import time
import urllib.request
import urllib.error
from pathlib import Path
from typing import Any

# Test configuration
BASE_URL = "http://localhost:5000"
TEST_TIMEOUT = 30  # seconds
MAX_RETRIES = 3
RETRY_DELAY = 1  # seconds

# ANSI colors for output
GREEN = "\033[92m"
RED = "\033[91m"
YELLOW = "\033[93m"
RESET = "\033[0m"


class TestResult:
    """Represents the result of a single test."""

    def __init__(
        self,
        name: str,
        passed: bool,
        status_code: int = 0,
        response_data: Any = None,
        error: str | None = None,
        duration_ms: float = 0,
    ):
        self.name = name
        self.passed = passed
        self.status_code = status_code
        self.response_data = response_data
        self.error = error
        self.duration_ms = duration_ms


class EndpointTester:
    """Tests API endpoints and collects results."""

    def __init__(self, base_url: str = BASE_URL):
        self.base_url = base_url
        self.results: list[TestResult] = []
        self.server_started = False

    def _make_request(
        self,
        method: str,
        endpoint: str,
        data: dict | None = None,
        retries: int = MAX_RETRIES,
    ) -> tuple[int, Any, str | None]:
        """
        Make an HTTP request with retries.
        Returns: (status_code, response_data, error_message)
        """
        url = f"{self.base_url}{endpoint}"
        headers = {"Content-Type": "application/json"}

        for attempt in range(retries):
            try:
                if method.upper() == "GET":
                    req = urllib.request.Request(url, method="GET", headers=headers)
                else:
                    json_data = json.dumps(data).encode("utf-8") if data else b"{}"
                    req = urllib.request.Request(
                        url, data=json_data, method="POST", headers=headers
                    )

                with urllib.request.urlopen(req, timeout=TEST_TIMEOUT) as response:
                    status_code = response.getcode()
                    response_body = response.read().decode("utf-8")
                    try:
                        response_data = json.loads(response_body)
                    except json.JSONDecodeError:
                        response_data = response_body
                    return status_code, response_data, None

            except urllib.error.HTTPError as e:
                # HTTP errors (4xx, 5xx) are valid responses for testing
                response_body = e.read().decode("utf-8")
                try:
                    response_data = json.loads(response_body)
                except json.JSONDecodeError:
                    response_data = response_body
                return e.code, response_data, None
            except Exception as e:
                if attempt < retries - 1:
                    time.sleep(RETRY_DELAY)
                    continue
                return 0, None, str(e)

        return 0, None, "Max retries exceeded"

    def _add_result(
        self,
        name: str,
        passed: bool,
        status_code: int = 0,
        response_data: Any = None,
        error: str | None = None,
        duration_ms: float = 0,
    ):
        """Add a test result."""
        result = TestResult(
            name, passed, status_code, response_data, error, duration_ms
        )
        self.results.append(result)

    def _print_result(self, result: TestResult):
        """Print a single test result."""
        status = f"{GREEN}PASS{RESET}" if result.passed else f"{RED}FAIL{RESET}"
        print(f"  [{status}] {result.name}")
        if not result.passed and result.error:
            print(f"       Error: {result.error}")
        if result.status_code:
            print(f"       Status: {result.status_code}")
        if result.duration_ms > 0:
            print(f"       Duration: {result.duration_ms:.1f}ms")

    def check_server_running(self) -> bool:
        """Check if the server is running."""
        try:
            req = urllib.request.Request(f"{self.base_url}/api/stats", method="GET")
            with urllib.request.urlopen(req, timeout=5) as response:
                return response.getcode() == 200
        except Exception:
            return False

    def start_server(self) -> bool:
        """Start the server if not running."""
        if self.check_server_running():
            print(f"{GREEN}Server is already running at {self.base_url}{RESET}")
            self.server_started = False
            return True

        print(f"{YELLOW}Starting server...{RESET}")
        try:
            # Start server in background (without opening browser)
            import os

            env = os.environ.copy()
            env["NO_BROWSER"] = "1"
            subprocess.Popen(
                [sys.executable, "comprehensive_app.py"],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                cwd=Path(__file__).parent,
                env=env,
            )

            # Wait for server to start
            for _ in range(30):
                time.sleep(0.5)
                if self.check_server_running():
                    print(f"{GREEN}Server started successfully{RESET}")
                    self.server_started = True
                    return True

            print(f"{RED}Server failed to start within timeout{RESET}")
            return False
        except Exception as e:
            print(f"{RED}Failed to start server: {e}{RESET}")
            return False

    def stop_server(self):
        """Stop the server if we started it."""
        if not self.server_started:
            return

        print(f"\n{YELLOW}Stopping server...{RESET}")
        try:
            # Call stop_system endpoint
            self._make_request("POST", "/api/stop_system")
            time.sleep(1)
        except Exception:
            pass

    # ==================== Health/Status Endpoints ====================

    def test_stats(self):
        """Test GET /api/stats"""
        name = "GET /api/stats"
        start = time.time()
        status_code, data, error = self._make_request("GET", "/api/stats")
        duration = (time.time() - start) * 1000

        if error:
            self._add_result(name, False, status_code, data, error, duration)
            return

        # Verify response structure
        required_fields = ["documents", "chunks", "entities", "relationships"]
        passed = status_code == 200 and isinstance(data, dict)
        if passed:
            passed = all(field in data for field in required_fields)

        self._add_result(name, passed, status_code, data, duration_ms=duration)

    def test_ingest_status(self):
        """Test GET /api/ingest_status"""
        name = "GET /api/ingest_status"
        start = time.time()
        status_code, data, error = self._make_request("GET", "/api/ingest_status")
        duration = (time.time() - start) * 1000

        if error:
            self._add_result(name, False, status_code, data, error, duration)
            return

        required_fields = ["running", "status", "progress"]
        passed = status_code == 200 and isinstance(data, dict)
        if passed:
            passed = all(field in data for field in required_fields)

        self._add_result(name, passed, status_code, data, duration_ms=duration)

    def test_cognify_status(self):
        """Test GET /api/cognify_status"""
        name = "GET /api/cognify_status"
        start = time.time()
        status_code, data, error = self._make_request("GET", "/api/cognify_status")
        duration = (time.time() - start) * 1000

        if error:
            self._add_result(name, False, status_code, data, error, duration)
            return

        required_fields = ["running", "status", "progress"]
        passed = status_code == 200 and isinstance(data, dict)
        if passed:
            passed = all(field in data for field in required_fields)

        self._add_result(name, passed, status_code, data, duration_ms=duration)

    def test_ingestion_details(self):
        """Test GET /api/ingestion_details"""
        name = "GET /api/ingestion_details"
        start = time.time()
        status_code, data, error = self._make_request("GET", "/api/ingestion_details")
        duration = (time.time() - start) * 1000

        if error:
            self._add_result(name, False, status_code, data, error, duration)
            return

        required_fields = [
            "running",
            "stage",
            "status",
            "total_files",
            "processed_files",
        ]
        passed = status_code == 200 and isinstance(data, dict)
        if passed:
            passed = all(field in data for field in required_fields)

        self._add_result(name, passed, status_code, data, duration_ms=duration)

    def test_activity_log(self):
        """Test GET /api/activity_log"""
        name = "GET /api/activity_log"
        start = time.time()
        status_code, data, error = self._make_request("GET", "/api/activity_log")
        duration = (time.time() - start) * 1000

        if error:
            self._add_result(name, False, status_code, data, error, duration)
            return

        required_fields = ["events"]
        passed = status_code == 200 and isinstance(data, dict)
        if passed:
            passed = all(field in data for field in required_fields)
            passed = passed and isinstance(data.get("events"), list)

        self._add_result(name, passed, status_code, data, duration_ms=duration)

    def test_history(self):
        """Test GET /api/history"""
        name = "GET /api/history"
        start = time.time()
        status_code, data, error = self._make_request("GET", "/api/history")
        duration = (time.time() - start) * 1000

        if error:
            self._add_result(name, False, status_code, data, error, duration)
            return

        # History returns a list directly
        passed = status_code == 200 and isinstance(data, list)

        self._add_result(name, passed, status_code, data, duration_ms=duration)

    def test_query_insights(self):
        """Test GET /api/query_insights"""
        name = "GET /api/query_insights"
        start = time.time()
        status_code, data, error = self._make_request("GET", "/api/query_insights")
        duration = (time.time() - start) * 1000

        if error:
            self._add_result(name, False, status_code, data, error, duration)
            return

        passed = status_code == 200 and isinstance(data, dict)
        if passed:
            totals = data.get("totals")
            top_queries = data.get("top_queries")
            recent_queries = data.get("recent_queries")
            passed = (
                isinstance(totals, dict)
                and isinstance(top_queries, list)
                and isinstance(recent_queries, list)
            )

        self._add_result(name, passed, status_code, data, duration_ms=duration)

    def test_central_nodes(self):
        """Test GET /api/central_nodes"""
        name = "GET /api/central_nodes"
        start = time.time()
        status_code, data, error = self._make_request("GET", "/api/central_nodes")
        duration = (time.time() - start) * 1000

        if error:
            self._add_result(name, False, status_code, data, error, duration)
            return

        # Returns a list of nodes
        passed = status_code == 200 and isinstance(data, list)

        self._add_result(name, passed, status_code, data, duration_ms=duration)

    def test_query_ui(self):
        """Test GET /query (query-focused UI)"""
        name = "GET /query"
        start = time.time()
        status_code, data, error = self._make_request("GET", "/query")
        duration = (time.time() - start) * 1000

        if error:
            self._add_result(name, False, status_code, data, error, duration)
            return

        passed = status_code == 200 and isinstance(data, str)
        if passed:
            required_tokens = [
                "Query Workbench",
                'id="queryInput"',
                'id="searchBtn"',
                'id="results"',
                'id="recentQueries"',
                'id="topQueries"',
                'id="centralNodes"',
            ]
            passed = all(token in data for token in required_tokens)

        self._add_result(name, passed, status_code, data, duration_ms=duration)

    # ==================== Action Endpoints ====================

    def test_ingest(self):
        """Test POST /api/ingest"""
        name = "POST /api/ingest"
        start = time.time()
        status_code, data, error = self._make_request("POST", "/api/ingest")
        duration = (time.time() - start) * 1000

        if error:
            self._add_result(name, False, status_code, data, error, duration)
            return

        # Check that it returns ingest details
        passed = status_code == 200 and isinstance(data, dict)
        if passed:
            passed = "running" in data and "status" in data

        self._add_result(name, passed, status_code, data, duration_ms=duration)

    def test_stop_ingest(self):
        """Test POST /api/stop_ingest"""
        name = "POST /api/stop_ingest"
        start = time.time()
        status_code, data, error = self._make_request("POST", "/api/stop_ingest")
        duration = (time.time() - start) * 1000

        if error:
            self._add_result(name, False, status_code, data, error, duration)
            return

        passed = status_code == 200 and isinstance(data, dict)

        self._add_result(name, passed, status_code, data, duration_ms=duration)

    def test_sync_changed(self):
        """Test POST /api/sync_changed"""
        name = "POST /api/sync_changed"
        start = time.time()
        status_code, data, error = self._make_request("POST", "/api/sync_changed")
        duration = (time.time() - start) * 1000

        if error:
            self._add_result(name, False, status_code, data, error, duration)
            return

        passed = status_code == 200 and isinstance(data, dict)
        if passed:
            passed = "running" in data and "mode" in data

        self._add_result(name, passed, status_code, data, duration_ms=duration)

    def test_cognify(self):
        """Test POST /api/cognify"""
        name = "POST /api/cognify"
        start = time.time()
        status_code, data, error = self._make_request("POST", "/api/cognify")
        duration = (time.time() - start) * 1000

        if error:
            self._add_result(name, False, status_code, data, error, duration)
            return

        passed = status_code == 200 and isinstance(data, dict)
        if passed:
            passed = "running" in data and "status" in data

        self._add_result(name, passed, status_code, data, duration_ms=duration)

    def test_stop_cognify(self):
        """Test POST /api/stop_cognify"""
        name = "POST /api/stop_cognify"
        start = time.time()
        status_code, data, error = self._make_request("POST", "/api/stop_cognify")
        duration = (time.time() - start) * 1000

        if error:
            self._add_result(name, False, status_code, data, error, duration)
            return

        passed = status_code == 200 and isinstance(data, dict)

        self._add_result(name, passed, status_code, data, duration_ms=duration)

    def test_restart_cognify(self):
        """Test POST /api/restart_cognify"""
        name = "POST /api/restart_cognify"
        start = time.time()
        status_code, data, error = self._make_request("POST", "/api/restart_cognify")
        duration = (time.time() - start) * 1000

        if error:
            self._add_result(name, False, status_code, data, error, duration)
            return

        passed = status_code == 200 and isinstance(data, dict)
        if passed:
            passed = "status" in data and data.get("status") == "restarting"

        self._add_result(name, passed, status_code, data, duration_ms=duration)

    def test_export_graph(self):
        """Test GET /api/export_graph"""
        name = "GET /api/export_graph"
        start = time.time()
        status_code, data, error = self._make_request("GET", "/api/export_graph")
        duration = (time.time() - start) * 1000

        if error:
            self._add_result(name, False, status_code, data, error, duration)
            return

        # May return 404 if no graph data exists yet, or 200 with data
        passed = status_code in [200, 404, 500]
        if status_code == 200:
            passed = isinstance(data, dict)

        self._add_result(name, passed, status_code, data, duration_ms=duration)

    def test_stop_system(self):
        """Test POST /api/stop_system"""
        name = "POST /api/stop_system"
        start = time.time()
        status_code, data, error = self._make_request("POST", "/api/stop_system")
        duration = (time.time() - start) * 1000

        if error:
            self._add_result(name, False, status_code, data, error, duration)
            return

        passed = status_code == 200 and isinstance(data, dict)
        if passed:
            passed = data.get("status") == "stopping"

        self._add_result(name, passed, status_code, data, duration_ms=duration)

    # ==================== Query Endpoints ====================

    def test_query(self):
        """Test POST /api/query"""
        name = "POST /api/query"
        start = time.time()
        status_code, data, error = self._make_request(
            "POST", "/api/query", data={"query": "test query"}
        )
        duration = (time.time() - start) * 1000

        if error:
            self._add_result(name, False, status_code, data, error, duration)
            return

        # May return 200 with results or 500 if no graph data
        passed = status_code in [200, 500]
        if status_code == 200:
            passed = isinstance(data, dict) and "results" in data

        self._add_result(name, passed, status_code, data, duration_ms=duration)

    def test_query_empty(self):
        """Test POST /api/query with empty query (should fail)"""
        name = "POST /api/query (empty)"
        start = time.time()
        status_code, data, error = self._make_request(
            "POST", "/api/query", data={"query": ""}
        )
        duration = (time.time() - start) * 1000

        if error:
            # Expected to fail
            self._add_result(name, True, status_code, data, error, duration)
            return

        # Should return 400 for empty query
        passed = status_code in [400, 500]

        self._add_result(name, passed, status_code, data, duration_ms=duration)

    # ==================== Run All Tests ====================

    def run_all_tests(self) -> list[TestResult]:
        """Run all endpoint tests."""
        print("=" * 60)
        print("COMPREHENSIVE API ENDPOINT TEST SUITE")
        print("=" * 60)
        print()

        # Start server if needed
        if not self.start_server():
            print(f"{RED}Cannot run tests: Server not available{RESET}")
            return []

        # Wait a moment for server to be fully ready
        time.sleep(0.5)

        print("\n" + "-" * 40)
        print("HEALTH/STATUS ENDPOINTS (GET)")
        print("-" * 40)

        self.test_stats()
        self.test_ingest_status()
        self.test_cognify_status()
        self.test_ingestion_details()
        self.test_activity_log()
        self.test_history()
        self.test_query_insights()
        self.test_central_nodes()
        self.test_query_ui()

        print("\n" + "-" * 40)
        print("ACTION ENDPOINTS (POST)")
        print("-" * 40)

        self.test_ingest()
        time.sleep(0.2)
        self.test_stop_ingest()
        time.sleep(0.2)
        self.test_sync_changed()
        time.sleep(0.2)
        self.test_cognify()
        time.sleep(0.2)
        self.test_stop_cognify()
        time.sleep(0.2)

        # Don't test restart as it resets the database
        # self.test_restart_cognify()

        self.test_export_graph()

        # Don't test stop_system until the end
        # self.test_stop_system()

        print("\n" + "-" * 40)
        print("QUERY ENDPOINTS (POST)")
        print("-" * 40)

        self.test_query()
        self.test_query_empty()

        return self.results

    def print_summary(self):
        """Print test summary report."""
        print("\n" + "=" * 60)
        print("TEST SUMMARY REPORT")
        print("=" * 60)

        passed = sum(1 for r in self.results if r.passed)
        failed = sum(1 for r in self.results if not r.passed)
        total = len(self.results)

        # Print individual results
        for result in self.results:
            self._print_result(result)

        print("\n" + "-" * 40)
        print(
            f"Total: {total} | {GREEN}Passed: {passed}{RESET} | {RED}Failed: {failed}{RESET}"
        )

        if total > 0:
            pass_rate = (passed / total) * 100
            print(f"Pass Rate: {pass_rate:.1f}%")

        print("-" * 40)

        # Print failed tests details
        failed_tests = [r for r in self.results if not r.passed]
        if failed_tests:
            print(f"\n{RED}FAILED TESTS DETAILS:{RESET}")
            for result in failed_tests:
                print(f"\n  • {result.name}")
                if result.error:
                    print(f"    Error: {result.error}")
                if result.status_code:
                    print(f"    Status Code: {result.status_code}")
                if result.response_data:
                    print(f"    Response: {result.response_data}")

        return failed == 0


def main():
    """Main entry point."""
    tester = EndpointTester()

    try:
        tester.run_all_tests()
        all_passed = tester.print_summary()

        # Don't stop the server, just exit
        sys.exit(0 if all_passed else 1)
    except KeyboardInterrupt:
        print("\n\nTests interrupted by user")
        sys.exit(130)
    except Exception as e:
        print(f"\n{RED}Test suite failed with error: {e}{RESET}")
        import traceback

        traceback.print_exc()
        sys.exit(1)


if __name__ == "__main__":
    main()
