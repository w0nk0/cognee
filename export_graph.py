#!/usr/bin/env python3
"""
Export Cognee knowledge graph to JSON for visualization.
Run this after cognify() has processed some data.
"""

import asyncio
import json
import sys
import time
from pathlib import Path

from runtime_env import load_project_env

sys.path.insert(0, str(Path(__file__).parent))


async def export_graph():
    from cognee.infrastructure.databases.graph import get_graph_engine

    load_project_env()
    print("Exporting knowledge graph...")

    # Get graph engine to directly query the database
    graph_engine = None
    last_error = None
    for _ in range(5):
        try:
            graph_engine = await get_graph_engine()
            break
        except Exception as exc:
            last_error = exc
            if "lock" not in str(exc).lower():
                raise
            time.sleep(0.6)
    if graph_engine is None:
        raise RuntimeError(f"Graph export lock timeout: {last_error}")

    # Get all nodes
    nodes_query = "MATCH (n:Node) RETURN n.id, n.name, n.type, n.properties"
    nodes_result = await graph_engine.query(nodes_query, {})

    # Get all edges
    edges_query = (
        "MATCH (n:Node)-[r:EDGE]->(m:Node) RETURN n.id, r.relationship_name, m.id"
    )
    edges_result = await graph_engine.query(edges_query, {})

    nodes = {}
    edges = []

    # Process nodes
    for row in nodes_result:
        node_id = row[0]
        name = row[1] if row[1] else node_id
        node_type = row[2] if row[2] else "Entity"
        properties_str = row[3] if row[3] else "{}"

        # Parse properties from JSON string
        try:
            properties = (
                json.loads(properties_str) if isinstance(properties_str, str) else {}
            )
        except json.JSONDecodeError:
            properties = {}

        nodes[node_id] = {
            "id": node_id,
            "name": name,
            "type": node_type,
            "description": properties.get("description", ""),
        }

    # Process edges
    for row in edges_result:
        source_id = row[0]
        rel_name = row[1] if row[1] else "related_to"
        target_id = row[2]

        if source_id and target_id:
            edges.append(
                {
                    "source": source_id,
                    "target": target_id,
                    "label": rel_name,
                }
            )

    data = {
        "nodes": list(nodes.values()),
        "edges": edges,
        "entities": list(nodes.values()),
        "relationships": edges,
    }

    output_file = Path(__file__).parent / "graph_data.json"
    tmp_output = output_file.with_suffix(".tmp")
    with open(tmp_output, "w") as f:
        json.dump(data, f, indent=2)
    tmp_output.replace(output_file)

    print(f"Exported {len(nodes)} nodes and {len(edges)} edges to {output_file}")
    return data


if __name__ == "__main__":
    asyncio.run(export_graph())
