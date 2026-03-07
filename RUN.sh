#!/bin/bash
# RUN.sh - Single command to start the entire Knowledge Graph application
# =======================================================================

set -e

# Colors for output
GREEN='\033[0;32m'
BLUE='\033[0;34m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

echo -e "${BLUE}==========================================${NC}"
echo -e "${BLUE}  Cognee Knowledge Graph - Launcher${NC}"
echo -e "${BLUE}==========================================${NC}"
echo ""

# Get the directory where this script is located
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

# Check if virtual environment exists
if [ ! -d ".venv" ]; then
    echo -e "${YELLOW}Warning: .venv directory not found!${NC}"
    echo "Please ensure the virtual environment is set up."
    exit 1
fi

# Use venv Python directly (no activation needed)
PYTHON="$SCRIPT_DIR/.venv/bin/python"

if [ ! -f "$PYTHON" ]; then
    echo -e "${YELLOW}Error: Python not found in .venv/bin/${NC}"
    exit 1
fi

echo -e "${GREEN}✓ Using Python: $PYTHON${NC}"
echo ""

# Parse command line arguments
APP_PORT="${1:-5000}"
FALLBACK_PORT="${2:-8088}"

echo -e "${BLUE}Starting application...${NC}"
echo -e "  Primary port: $APP_PORT"
echo -e "  Fallback port: $FALLBACK_PORT"
echo ""

# Run the launcher
exec "$PYTHON" run_all.py --app-port "$APP_PORT" --fallback-port "$FALLBACK_PORT"
