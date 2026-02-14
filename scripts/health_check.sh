#!/bin/bash
# Health check script for monitoring

set -e

# Check if virtual environment exists
if [ ! -d "venv" ]; then
    echo "Error: Virtual environment not found. Run setup.sh first."
    exit 1
fi

source venv/bin/activate

# Run health check
python3 -c "
import asyncio
from src.connector.oracle_connector import OracleEBSConnector, ConnectionConfig

async def check():
    config = ConnectionConfig.from_env()
    async with OracleEBSConnector(config) as connector:
        health = await connector.health_check()
        if health['healthy']:
            print('HEALTHY')
            exit(0)
        else:
            print(f\"UNHEALTHY: {health.get('message')}\")
            exit(1)

asyncio.run(check())
"

exit $?
