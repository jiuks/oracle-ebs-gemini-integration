#!/bin/bash
# Setup script for Oracle EBS Gemini integration

set -e

echo "=== Oracle EBS + Gemini Enterprise Setup ==="

# Colors
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Check prerequisites
echo -e "${YELLOW}Checking prerequisites...${NC}"

# Check Python version
PYTHON_VERSION=$(python3 --version 2>&1 | awk '{print $2}')
REQUIRED_VERSION="3.10"

if [ "$(printf '%s\n' "$REQUIRED_VERSION" "$PYTHON_VERSION" | sort -V | head -n1)" != "$REQUIRED_VERSION" ]; then
    echo -e "${RED}Error: Python $REQUIRED_VERSION or higher required (found $PYTHON_VERSION)${NC}"
    exit 1
fi

echo -e "${GREEN}✓ Python $PYTHON_VERSION${NC}"

# Check for required tools
command -v gcloud >/dev/null 2>&1 || {
    echo -e "${RED}Error: gcloud CLI not found. Install from https://cloud.google.com/sdk${NC}"
    exit 1
}
echo -e "${GREEN}✓ gcloud CLI${NC}"

# Check for Oracle Instant Client (for thick mode)
if [ -n "$ORACLE_CLIENT_LIB_DIR" ]; then
    if [ ! -d "$ORACLE_CLIENT_LIB_DIR" ]; then
        echo -e "${YELLOW}Warning: ORACLE_CLIENT_LIB_DIR set but directory not found${NC}"
    else
        echo -e "${GREEN}✓ Oracle Instant Client at $ORACLE_CLIENT_LIB_DIR${NC}"
    fi
fi

# Create virtual environment
echo -e "\n${YELLOW}Creating virtual environment...${NC}"
python3 -m venv venv
source venv/bin/activate

echo -e "${GREEN}✓ Virtual environment created${NC}"

# Upgrade pip
echo -e "\n${YELLOW}Upgrading pip...${NC}"
pip install --upgrade pip

# Install dependencies
echo -e "\n${YELLOW}Installing dependencies...${NC}"
pip install -r requirements.txt

echo -e "${GREEN}✓ Dependencies installed${NC}"

# Install package in development mode
echo -e "\n${YELLOW}Installing package...${NC}"
pip install -e .

echo -e "${GREEN}✓ Package installed${NC}"

# Create configuration directory
echo -e "\n${YELLOW}Setting up configuration...${NC}"
mkdir -p config
mkdir -p logs

if [ ! -f "config/config.yaml" ]; then
    cp config/config.yaml.template config/config.yaml
    echo -e "${GREEN}✓ Created config/config.yaml${NC}"
    echo -e "${YELLOW}  Please edit config/config.yaml with your settings${NC}"
fi

if [ ! -f ".env" ]; then
    cp .env.template .env
    echo -e "${GREEN}✓ Created .env${NC}"
    echo -e "${YELLOW}  Please edit .env with your credentials${NC}"
fi

# Setup GCP authentication
echo -e "\n${YELLOW}Checking GCP authentication...${NC}"
if gcloud auth application-default print-access-token >/dev/null 2>&1; then
    echo -e "${GREEN}✓ GCP authenticated${NC}"
else
    echo -e "${YELLOW}GCP not authenticated. Running authentication...${NC}"
    gcloud auth application-default login
fi

# Test Oracle connection (if configured)
if [ -f ".env" ]; then
    source .env
    if [ -n "$ORACLE_HOST" ]; then
        echo -e "\n${YELLOW}Testing Oracle connection...${NC}"
        python3 scripts/test_connection.py || {
            echo -e "${RED}Warning: Oracle connection test failed${NC}"
            echo -e "${YELLOW}Please check your Oracle configuration in .env${NC}"
        }
    fi
fi

echo -e "\n${GREEN}=== Setup Complete ===${NC}"
echo -e "\nNext steps:"
echo -e "1. Edit ${YELLOW}config/config.yaml${NC} with your configuration"
echo -e "2. Edit ${YELLOW}.env${NC} with your credentials"
echo -e "3. Run ${YELLOW}python scripts/extract_schema.py${NC} to extract schema metadata"
echo -e "4. Run ${YELLOW}python scripts/populate_rag.py${NC} to populate RAG datastore"
echo -e "5. Run ${YELLOW}python scripts/deploy_agent.py${NC} to deploy the agent"
echo -e "\nFor help, see ${YELLOW}docs/SETUP.md${NC}"
