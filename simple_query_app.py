#!/usr/bin/env python3
"""
Simple Cognee Knowledge Graph Query Application
A modern web application with glassmorphism design
"""

import os
import sys
import json
import sqlite3
import subprocess
from pathlib import Path
from datetime import datetime
from http.server import HTTPServer, SimpleHTTPRequestHandler
import socketserver
import threading
import webbrowser
from urllib.parse import parse_qs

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
        
        db_path = VENV_PATH / "cognee" / ".cognee_system" / "databases" / "cognee.lancedb"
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
                stats["relationships"] = db.open_table("EdgeType_relationship_name").count_rows()
                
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
        with open(GRAPH_DATA_FILE, 'r') as f:
            graph_data = json.load(f)
            
        node_connections = {}
        
        for entity in graph_data.get('entities', []):
            entity_id = entity['id']
            node_connections[entity_id] = node_connections.get(entity_id, 0)
            
        for rel in graph_data.get('relationships', []):
            source = rel['source']
            target = rel['target']
            
            node_connections[source] = node_connections.get(source, 0) + 1
            node_connections[target] = node_connections.get(target, 0) + 1
            
        sorted_nodes = sorted(node_connections.items(), key=lambda x: x[1], reverse=True)
        
        top_nodes = []
        entity_map = {e['id']: e for e in graph_data.get('entities', [])}
        
        for node_id, connections in sorted_nodes[:10]:
            if node_id in entity_map:
                entity = entity_map[node_id]
                top_nodes.append({
                    'id': node_id,
                    'name': entity['name'],
                    'type': entity['entity_type'],
                    'connections': connections,
                    'details': entity.get('summary', entity.get('description', ''))[:150] + '...'
                })
                
        return top_nodes
        
    except Exception as e:
        print(f"Error getting central nodes: {e}")
        return []

def execute_cognee_query(query_text):
    """Execute a query using Cognee's search functionality"""
    try:
        import cognee
        from cognee import SearchType
        
        results = cognee.search(query_text, query_type=SearchType.GRAPH_COMPLETION)
        
        processed_results = []
        
        for result in results:
            processed_results.append({
                'id': str(result.get('id', '')),
                'text': str(result.get('text', str(result))),
                'score': float(result.get('score', 0.0)),
                'type': str(result.get('type', 'unknown')),
            })
            
        return processed_results
        
    except Exception as e:
        print(f"Error executing query: {e}")
        import traceback
        print(traceback.format_exc())
        return []

class MyHTTPRequestHandler(SimpleHTTPRequestHandler):
    def do_GET(self):
        if self.path == '/':
            self.send_response(200)
            self.send_header('Content-type', 'text/html')
            self.end_headers()
            
            stats = get_lance_stats()
            central_nodes = get_central_nodes()
            
            with open('query_app.html', 'r') as f:
                html_content = f.read()
                
            html_content = html_content.replace('{{ stats.documents }}', str(stats['documents']))
            html_content = html_content.replace('{{ stats.chunks }}', str(stats['chunks']))
            html_content = html_content.replace('{{ stats.entities }}', str(stats['entities']))
            html_content = html_content.replace('{{ stats.relationships }}', str(stats['relationships']))
            
            node_html = ''
            if central_nodes:
                for node in central_nodes:
                    node_html += f'''
                        <div class="node-item" onclick="searchCentralNode('{node['name']}')">
                            <div class="node-header">
                                <div class="node-name">{node['name']}</div>
                                <div class="node-connections">{node['connections']} connections</div>
                            </div>
                            <div class="node-type">{node['type']}</div>
                            <div class="node-details">{node['details']}</div>
                        </div>
                    '''
            else:
                node_html = '''
                    <div class="empty-state">
                        <div class="empty-state-icon">⚡</div>
                        <p>No central nodes available. Build the knowledge graph first.</p>
                    </div>
                '''
                
            html_content = html_content.replace('{% for node in central_nodes %}{% endfor %}', node_html)
            
            self.wfile.write(html_content.encode('utf-8'))
        elif self.path.startswith('/api/'):
            self.handle_api_request()
        else:
            super().do_GET()
            
    def do_POST(self):
        if self.path == '/api/query':
            content_length = int(self.headers['Content-Length'])
            post_data = self.rfile.read(content_length)
            
            try:
                data = json.loads(post_data.decode('utf-8'))
                query = data.get('query', '')
                
                if not query.strip():
                    self.send_error(400, 'Query cannot be empty')
                    return
                    
                results = execute_cognee_query(query)
                
                history_file = DATA_DIR / 'query_history.json'
                history = []
                
                if history_file.exists():
                    with open(history_file, 'r') as f:
                        history = json.load(f)
                        
                history.append({
                    'query': query,
                    'timestamp': datetime.now().isoformat(),
                    'result_count': len(results)
                })
                
                history = history[-50:]
                
                with open(history_file, 'w') as f:
                    json.dump(history, f)
                    
                self.send_response(200)
                self.send_header('Content-type', 'application/json')
                self.end_headers()
                self.wfile.write(json.dumps({'results': results, 'count': len(results)}).encode('utf-8'))
                
            except Exception as e:
                print(f"Query error: {e}")
                self.send_error(500, str(e))
        else:
            self.send_error(404, 'Not Found')
            
    def handle_api_request(self):
        if self.path == '/api/history':
            history_file = DATA_DIR / 'query_history.json'
            history = []
            
            if history_file.exists():
                with open(history_file, 'r') as f:
                    history = json.load(f)
                    
            self.send_response(200)
            self.send_header('Content-type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps(history).encode('utf-8'))
            
        elif self.path == '/api/stats':
            stats = get_lance_stats()
            self.send_response(200)
            self.send_header('Content-type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps(stats).encode('utf-8'))
            
        elif self.path == '/api/central_nodes':
            nodes = get_central_nodes()
            self.send_response(200)
            self.send_header('Content-type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps(nodes).encode('utf-8'))
            
        elif self.path == '/api/export_graph':
            try:
                subprocess.run([sys.executable, 'export_graph.py'], check=True, cwd=DATA_DIR)
                
                if GRAPH_DATA_FILE.exists():
                    with open(GRAPH_DATA_FILE, 'r') as f:
                        graph_data = json.load(f)
                        
                    self.send_response(200)
                    self.send_header('Content-type', 'application/json')
                    self.end_headers()
                    self.wfile.write(json.dumps(graph_data).encode('utf-8'))
                else:
                    self.send_error(404, 'Graph data file not found')
                    
            except subprocess.CalledProcessError as e:
                self.send_error(500, f'Export failed: {e}')
            except Exception as e:
                self.send_error(500, str(e))
        else:
            self.send_error(404, 'Not Found')
            
    def end_headers(self):
        self.send_header('Access-Control-Allow-Origin', '*')
        self.send_header('Access-Control-Allow-Methods', 'GET, POST, OPTIONS')
        self.send_header('Access-Control-Allow-Headers', 'Content-Type')
        super().end_headers()

def start_server(port=5000):
    os.chdir(DATA_DIR)
    
    try:
        with socketserver.TCPServer(("", port), MyHTTPRequestHandler) as httpd:
            print("==========================================")
            print("Cognee Knowledge Graph Query Application")
            print("==========================================")
            print()
            print(f"Server running on http://localhost:{port}")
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
            
            webbrowser.open(f'http://localhost:{port}')
            
            httpd.serve_forever()
            
    except KeyboardInterrupt:
        print("\n\nServer stopped.")
    except Exception as e:
        print(f"\nError: {e}")
        if port == 5000:
            print("Trying port 8088...")
            start_server(8088)

if __name__ == "__main__":
    start_server()
