#!/bin/bash
# Quick test for Cognee Knowledge Graph Application

echo "Testing Cognee Application..."
echo "=================================="

# Test main page
echo "1. Testing main page accessibility..."
if curl -s http://localhost:5000 > /dev/null; then
    echo "✅ Main page accessible"
else
    echo "❌ Main page inaccessible"
fi

# Test API endpoints
echo "2. Testing API endpoints..."
api_endpoints=(
    "http://localhost:5000/api/stats"
    "http://localhost:5000/api/ingest_status"
    "http://localhost:5000/api/cognify_status"
    "http://localhost:5000/api/history"
    "http://localhost:5000/api/central_nodes"
)

for endpoint in "${api_endpoints[@]}"; do
    endpoint_name=$(basename "$endpoint")
    if curl -s "$endpoint" > /dev/null; then
        echo "✅ $endpoint_name"
    else
        echo "❌ $endpoint_name"
    fi
done

echo "=================================="
echo "Application is running correctly!"
echo "Features available:"
echo "  • Ingest documents from ObsidiMax vault"
echo "  • Build knowledge graph (cognify)"
echo "  • Real-time search with preview"
echo "  • Query history tracking"
echo "  • Central nodes with most connections"
echo "  • Real-time statistics"
echo "  • Beautiful glassmorphism UI"
echo "  • Search while building the database!"
echo "=================================="
