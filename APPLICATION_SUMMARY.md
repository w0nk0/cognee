# Cognee Knowledge Graph - Comprehensive Application

## Overview

A beautiful, modern web application that brings together all Cognee functionalities into a single interface with real-time search capabilities while building the knowledge graph.

## Features

### 🏗️ Complete Pipeline Integration

1. **📥 Ingestion**: 
   - One-click ingestion from ObsidiMax vault
   - Real-time status monitoring
   - Progress tracking with animated progress bar
   - Stop functionality

2. **🧠 Knowledge Graph Building (Cognify)**:
   - Automatic cognify process execution
   - Real-time progress monitoring
   - Stop functionality
   - Status indicators (running, completed, error)

3. **🔍 Real-time Search**:
   - Live search with preview results
   - Search as you type functionality
   - Query history tracking with timestamps and result counts
   - Search from central nodes
   - Results with relevance scores

4. **📊 Real-time Statistics**:
   - Document count
   - Chunk count
   - Entity count
   - Relationship count
   - Dynamic updating every 2 seconds

5. **⚡ Central Nodes**:
   - Most connected nodes visualization
   - Node type and connection count
   - Click to search directly from central nodes

6. **🎨 Beautiful UI**:
   - Glassmorphism design with gradient backgrounds
   - Smooth animations and transitions
   - Responsive layout for all screen sizes
   - Dark theme with accent colors

## Architecture

### Frontend
- HTML5/CSS3 with glassmorphism design
- JavaScript for dynamic functionality
- Real-time API communication
- Responsive grid layout

### Backend
- Python 3.14 with built-in HTTP server
- Direct integration with Cognee
- Background process management
- API endpoints for all operations

### Data Management
- LanceDB for vector storage
- Cognee's built-in database system
- JSON-based query history
- Graph data export functionality

## API Endpoints

- `/api/stats` - Get current statistics
- `/api/ingest` - Start ingestion process
- `/api/ingest_status` - Get ingestion status
- `/api/stop_ingest` - Stop ingestion
- `/api/cognify` - Start cognify process
- `/api/cognify_status` - Get cognify status
- `/api/stop_cognify` - Stop cognify
- `/api/query` - Execute search query
- `/api/history` - Get query history
- `/api/central_nodes` - Get most connected nodes
- `/api/export_graph` - Export graph data

## Usage

### Startup
```bash
# Run from application directory
cd /home/nico/cognee-obsidimax
./run_app.sh
```

### Access
- Open browser at http://localhost:5000
- Application will open automatically

### Navigation

#### System Status Panel (Left)
- **Ingestion**: Start/stop ingestion process with real-time status
- **Cognify**: Start/stop knowledge graph building with real-time status  
- **Export**: Export graph data to JSON file

#### Statistics Panel (Middle)
- Real-time count of documents, chunks, entities, relationships
- Central nodes with most connections

#### Search Panel (Right)
- Live search input with preview
- Query history
- Search results display

## Technical Details

### Requirements
- Python 3.14+
- Virtual environment with Cognee installed
- Modern web browser (Chrome, Firefox, Safari, Edge)

### Performance
- Status updates every 2 seconds
- Search debounced at 300ms
- Optimized for real-time operation
- Background process management

### Data Persistence
- Query history saved to `query_history.json`
- Graph data exported to `graph_data.json`
- Cognee database in .venv directory

## Development

### Project Structure
```
/home/nico/cognee-obsidimax/
├── comprehensive_app.py          # Main application server
├── comprehensive_app.html        # Frontend interface
├── run_app.sh                    # Startup script
├── test_app.sh                   # Test script
└── query_history.json            # Query history storage
```

### Customization
- Modify colors in CSS variables (`:root`)
- Adjust update interval in JavaScript (`statusUpdateInterval`)
- Customize endpoint paths in `comprehensive_app.py`

