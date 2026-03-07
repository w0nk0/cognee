#!/bin/bash
# Cognee Knowledge Graph - Comprehensive Application Startup

# Kill any existing instances
pkill -f "python.*comprehensive_app" 2>/dev/null || true
pkill -f "python.*simple_query" 2>/dev/null || true

# Navigate to application directory
cd "$(dirname "$0")"

# Check if virtual environment exists
if [ ! -d ".venv" ]; then
    echo "Error: Virtual environment not found. Please run 'uv venv' to create one first."
    exit 1
fi

# Activate virtual environment and install dependencies (if needed)
if ! uv pip list | grep -q "flask\|werkzeug"; then
    echo "Installing required dependencies..."
    uv pip install flask werkzeug
fi

# Start the comprehensive application
echo "Starting Cognee Knowledge Graph Application..."
uv run python comprehensive_app.py > /dev/null 2>&1 &
PID=$!

# Wait for server to start
echo "Waiting for server to initialize..."
sleep 3

# Check if server is running
if curl -s http://localhost:5000 > /dev/null; then
    echo "✅ Application started successfully!"
    echo "📍 Server address: http://localhost:5000"
    echo "⏱ PID: $PID"
    echo ""
    echo "Features available:"
    echo "  • 📥 Ingest documents from ObsidiMax vault"
    echo "  • 🧠 Build knowledge graph (cognify)"
    echo "  • 🔍 Real-time search with preview"
    echo "  • 📜 Query history tracking"
    echo "  • ⚡ Central nodes with most connections"
    echo "  • 📊 Real-time statistics"
    echo "  • 🎨 Beautiful glassmorphism UI"
    echo "  • 🚀 Search while building the database!"
    echo ""
    echo "Press Ctrl+C to stop the application"
    
    # Open browser automatically if available
    if command -v xdg-open > /dev/null; then
        xdg-open http://localhost:5000 2>/dev/null
    elif command -v open > /dev/null; then
        open http://localhost:5000 2>/dev/null
    elif command -v start > /dev/null; then
        start http://localhost:5000 2>/dev/null
    fi
    
    # Wait for user to press Ctrl+C
    trap 'echo "Stopping application..."; kill $PID 2>/dev/null; wait $PID 2>/dev/null; echo "Application stopped."' EXIT
    read -p ""
else
    echo "❌ Failed to start application"
    exit 1
fi
