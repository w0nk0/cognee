#!/usr/bin/env python3
"""
Cognee Knowledge Graph Query Application
A modern web application for querying the knowledge graph with glassmorphism design
"""

import os
import sys
import json
import sqlite3
import subprocess
import asyncio
import inspect
import threading
from pathlib import Path
from datetime import datetime
from flask import Flask, render_template, request, jsonify, send_from_directory

from runtime_env import load_project_env

app = Flask(__name__, static_folder=".", template_folder=".")
load_project_env()

# Configuration
DATA_DIR = Path(__file__).parent
VENV_PATH = DATA_DIR / ".venv" / "lib" / "python3.14" / "site-packages"
DB_PATH = VENV_PATH / "cognee" / ".cognee_system" / "databases" / "cognee_db"
GRAPH_DATA_FILE = DATA_DIR / "graph_data.json"

sys.path.insert(0, str(VENV_PATH))


def get_lance_stats():
    """Get current stats from LanceDB"""
    stats = {
        "documents": 0,
        "chunks": 0,
        "entities": 0,
        "entity_types": 0,
        "relationships": 0,
    }

    try:
        import lancedb

        db_path = (
            VENV_PATH / "cognee" / ".cognee_system" / "databases" / "cognee.lancedb"
        )
        if not db_path.exists():
            return stats

        db = lancedb.connect(str(db_path))

        try:
            tables = os.listdir(db_path)

            if "TextDocument_name.lance" in tables:
                stats["documents"] = db.open_table("TextDocument_name").count_rows()

            if "DocumentChunk_text.lance" in tables:
                stats["chunks"] = db.open_table("DocumentChunk_text").count_rows()

            if "Entity_name.lance" in tables:
                stats["entities"] = db.open_table("Entity_name").count_rows()

            if "EntityType_name.lance" in tables:
                stats["entity_types"] = db.open_table("EntityType_name").count_rows()

            if "EdgeType_relationship_name.lance" in tables:
                stats["relationships"] = db.open_table(
                    "EdgeType_relationship_name"
                ).count_rows()

        finally:
            del db

    except Exception as e:
        print(f"Error getting stats: {e}")

    return stats


def get_central_nodes():
    """Get nodes with most connections (central nodes) from graph data"""
    if not GRAPH_DATA_FILE.exists():
        return []

    try:
        with open(GRAPH_DATA_FILE, "r") as f:
            graph_data = json.load(f)

        nodes = graph_data.get("nodes")
        edges = graph_data.get("edges")
        if not isinstance(nodes, list):
            nodes = graph_data.get("entities", [])
        if not isinstance(edges, list):
            edges = graph_data.get("relationships", [])

        # Count connections for each node
        node_connections = {}

        # Count entity connections
        for entity in nodes:
            entity_id = entity.get("id")
            if not entity_id:
                continue
            node_connections[entity_id] = node_connections.get(entity_id, 0)

        # Count relationships (each relationship connects two entities)
        for rel in edges:
            source = rel.get("source")
            target = rel.get("target")
            if not source or not target:
                continue

            node_connections[source] = node_connections.get(source, 0) + 1
            node_connections[target] = node_connections.get(target, 0) + 1

        # Sort nodes by connections
        sorted_nodes = sorted(
            node_connections.items(), key=lambda x: x[1], reverse=True
        )

        # Get top 10 most connected nodes with their details
        top_nodes = []
        entity_map = {e.get("id"): e for e in nodes if e.get("id")}

        for node_id, connections in sorted_nodes[:10]:
            if node_id in entity_map:
                entity = entity_map[node_id]
                top_nodes.append(
                    {
                        "id": node_id,
                        "name": entity.get("name", node_id),
                        "type": entity.get("type", entity.get("entity_type", "Entity")),
                        "connections": connections,
                        "details": entity.get("summary", entity.get("description", ""))[
                            :150
                        ]
                        + "...",
                    }
                )

        return top_nodes

    except Exception as e:
        print(f"Error getting central nodes: {e}")
        return []


def execute_cognee_query(query_text):
    """Execute a query using Cognee's search functionality"""

    def _await_in_thread(awaitable):
        result_value = None
        result_error = None

        def _runner():
            nonlocal result_value, result_error
            loop = asyncio.new_event_loop()
            try:
                asyncio.set_event_loop(loop)
                result_value = loop.run_until_complete(awaitable)
            except Exception as exc:
                result_error = exc
            finally:
                loop.close()
                asyncio.set_event_loop(None)

        thread = threading.Thread(target=_runner, daemon=True)
        thread.start()
        thread.join()

        if result_error is not None:
            raise result_error
        return result_value

    try:
        import cognee
        from cognee import SearchType

        # Execute search
        results = cognee.search(query_text, query_type=SearchType.GRAPH_COMPLETION)
        if inspect.isawaitable(results):
            try:
                asyncio.get_running_loop()
            except RuntimeError:
                results = asyncio.run(results)
            else:
                results = _await_in_thread(results)

        if results is None:
            return []

        if isinstance(results, dict):
            iterable_results = [results]
        elif isinstance(results, (list, tuple)):
            iterable_results = list(results)
        else:
            try:
                iterable_results = list(results)
            except TypeError:
                iterable_results = [results]

        # Extract relevant information
        processed_results = []

        for result in iterable_results:
            if isinstance(result, dict):
                result_id = result.get("id", "")
                result_text = result.get("text", str(result))
                result_score = result.get("score", 0.0)
                result_type = result.get("type", "unknown")
            elif isinstance(result, tuple) and len(result) == 2:
                result_id, result_text = result
                result_score = 0.0
                result_type = "unknown"
            else:
                result_id = getattr(result, "id", "")
                result_text = getattr(result, "text", str(result))
                result_score = getattr(result, "score", 0.0)
                result_type = getattr(result, "type", "unknown")

            processed_results.append(
                {
                    "id": str(result_id),
                    "text": str(result_text),
                    "score": float(result_score),
                    "type": str(result_type),
                }
            )

        return processed_results

    except Exception as e:
        print(f"Error executing query: {e}")
        import traceback

        print(traceback.format_exc())
        return []


@app.route("/")
def index():
    """Main application endpoint"""
    stats = get_lance_stats()
    central_nodes = get_central_nodes()

    return render_template("query_app.html", stats=stats, central_nodes=central_nodes)


@app.route("/api/query", methods=["POST"])
def api_query():
    """API endpoint to execute queries"""
    try:
        data = request.json or {}
        query = data.get("query", "")

        if not query.strip():
            return jsonify({"results": [], "error": "Query cannot be empty"})

        results = execute_cognee_query(query)

        # Save to query history
        history_file = DATA_DIR / "query_history.json"
        history = []

        if history_file.exists():
            with open(history_file, "r") as f:
                history = json.load(f)

        history.append(
            {
                "query": query,
                "timestamp": datetime.now().isoformat(),
                "result_count": len(results),
            }
        )

        # Keep last 50 queries
        history = history[-50:]

        with open(history_file, "w") as f:
            json.dump(history, f)

        return jsonify({"results": results, "count": len(results)})

    except Exception as e:
        print(f"Query error: {e}")
        return jsonify({"results": [], "error": str(e)})


@app.route("/api/history")
def api_history():
    """API endpoint to get query history"""
    history_file = DATA_DIR / "query_history.json"
    history = []

    if history_file.exists():
        with open(history_file, "r") as f:
            history = json.load(f)

    return jsonify(history)


@app.route("/api/stats")
def api_stats():
    """API endpoint to get current statistics"""
    stats = get_lance_stats()
    if GRAPH_DATA_FILE.exists():
        try:
            graph_data = json.loads(GRAPH_DATA_FILE.read_text())
            nodes = graph_data.get("nodes")
            edges = graph_data.get("edges")
            if not isinstance(nodes, list):
                nodes = graph_data.get("entities", [])
            if not isinstance(edges, list):
                edges = graph_data.get("relationships", [])
            stats["nodes"] = len(nodes)
            stats["edges"] = len(edges)
        except Exception:
            stats.setdefault("nodes", 0)
            stats.setdefault("edges", 0)
    return jsonify(stats)


@app.route("/api/central_nodes")
def api_central_nodes():
    """API endpoint to get central nodes with most connections"""
    nodes = get_central_nodes()
    return jsonify(nodes)


@app.route("/api/export_graph")
def api_export_graph():
    """API endpoint to export graph data"""
    try:
        subprocess.run([sys.executable, "export_graph.py"], check=True, cwd=DATA_DIR)

        if GRAPH_DATA_FILE.exists():
            with open(GRAPH_DATA_FILE, "r") as f:
                graph_data = json.load(f)

            return jsonify(graph_data)
        else:
            return jsonify({"error": "Graph data file not found"})

    except subprocess.CalledProcessError as e:
        return jsonify({"error": f"Export failed: {e}"})
    except Exception as e:
        return jsonify({"error": f"Error: {e}"})


@app.route("/favicon.ico")
def favicon():
    """Serve favicon (empty for now)"""
    return "", 204


if __name__ == "__main__":
    print("==========================================")
    print("Cognee Knowledge Graph Query Application")
    print("==========================================")
    print()
    print("Starting application on http://localhost:5000")
    print()
    print("Features:")
    print("  • Live search with preview")
    print("  • Query history with results count")
    print("  • Central nodes (most connected entities)")
    print("  • Real-time statistics")
    print("  • Beautiful glassmorphism UI")
    print()
    print("Press Ctrl+C to stop the application")
    print("==========================================")

    app.run(debug=True, host="0.0.0.0", port=5000)
