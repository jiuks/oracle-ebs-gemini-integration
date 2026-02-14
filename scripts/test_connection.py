#!/usr/bin/env python3
"""
Test Oracle database connection
"""

import asyncio
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from src.connector.oracle_connector import OracleEBSConnector, ConnectionConfig

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


async def main():
    logger.info("=== Oracle Connection Test ===")
    
    try:
        # Load configuration from environment
        config = ConnectionConfig.from_env()
        
        logger.info(f"Host: {config.host}:{config.port}")
        logger.info(f"Service: {config.service_name or config.sid}")
        logger.info(f"User: {config.user}")
        logger.info(f"Mode: {config.mode.value}")
        
        # Create connector
        logger.info("\nInitializing connector...")
        async with OracleEBSConnector(config) as connector:
            
            # Run health check
            logger.info("\nRunning health check...")
            health = await connector.health_check()
            
            if health['healthy']:
                logger.info("✓ Connection successful!")
                logger.info(f"\nPool status:")
                logger.info(f"  Opened: {health['pool']['opened']}")
                logger.info(f"  Busy: {health['pool']['busy']}")
                logger.info(f"  Available: {health['pool']['available']}")
                
                # Test a simple query
                logger.info("\nTesting query execution...")
                result = await connector.execute_query(
                    "SELECT SYSDATE as current_date FROM DUAL",
                    description="test_query"
                )
                
                if result.success:
                    logger.info(f"✓ Query successful!")
                    logger.info(f"  Current date: {result.rows[0]['CURRENT_DATE']}")
                    logger.info(f"  Execution time: {result.execution_time_ms:.1f}ms")
                else:
                    logger.error(f"✗ Query failed: {result.error}")
                    return 1
                
                return 0
            else:
                logger.error(f"✗ Health check failed: {health.get('message')}")
                return 1
    
    except Exception as e:
        logger.error(f"✗ Connection failed: {e}", exc_info=True)
        return 1


if __name__ == '__main__':
    exit_code = asyncio.run(main())
    sys.exit(exit_code)
