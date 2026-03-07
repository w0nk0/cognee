#!/bin/bash
# Cognee Knowledge Graph Query Application - Startup Script

# Kill any existing server on port 5000
pkill -f "python.*simple_query_app" 2>/dev/null || true
rm -f server.log

echo "=========================================="
echo "Cognee Knowledge Graph Query Application"
echo "=========================================="
echo ""

# Check if virtual environment exists
if [ ! -d ".venv" ]; then
    echo "Error: Virtual environment not found. Please run ingest_smart.py first."
    exit 1
fi

# Check if Flask is installed
if ! ./venv/bin/pip list | grep -q Flask; then
    echo "Installing dependencies..."
    uv pip install Flask Werkzeug
fi

# Start the application
echo "Starting application on http://localhost:5000"
uv run python simple_query_app.py > server.log 2>&1 &
PID=$!

echo "PID: $PID"
echo ""

# Wait for server to start
echo "Waiting for server to start..."
for i in {1..5}; do
    if curl -s http://localhost:5000 > /dev/null; then
        echo "Server is running!"
        break
    fi
    sleep 1
done

# Open in browser
echo ""
echo "Opening in browser..."
if command -v xdg-open > /dev/null; then
    xdg-open http://localhost:5000
elif command -v open > /dev/null; then
    open http://localhost:5000
elif command -v start > /dev/null; then
    start http://localhost:5000
else
    echo "Please open http://localhost:5000 in your browser"
fi

echo ""
echo "Press Ctrl+C to stop the application"
echo "=========================================="

# Wait for user to press Ctrl+C
trap 'echo ""; echo "Stopping server..."; pkill -f "python.*simple_query_app"' EXIT
read -r -d '' _ </dev/tty
