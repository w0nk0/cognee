#!/bin/bash
# Cognee Query Application - Quick Start

# Check if server is running
if ! curl -s http://localhost:5000 > /dev/null 2>&1; then
    echo "Starting query application..."
    uv run python simple_query_app.py > /dev/null 2>&1 &
    PID=$!
    echo "Server PID: $PID"
    echo "Waiting for server to start..."
    for i in {1..5}; do
        if curl -s http://localhost:5000 > /dev/null 2>&1; then
            break
        fi
        sleep 1
    done
fi

# Open browser
if command -v xdg-open > /dev/null; then
    xdg-open http://localhost:5000
elif command -v open > /dev/null; then
    open http://localhost:5000
elif command -v start > /dev/null; then
    start http://localhost:5000
else
    echo "Please open http://localhost:5000 in your browser"
fi

echo "Query application is running at: http://localhost:5000"
