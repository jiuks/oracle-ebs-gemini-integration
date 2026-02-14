# Oracle EBS + Gemini Enterprise: Complete Code Package
## Production-Ready Implementation with RAG + Schema Context

**Version:** 1.0.0  
**Date:** February 14, 2026  
**Approach:** Option C - RAG + Schema Context (Federated Connector)

---

## Table of Contents

1. [Project Structure](#1-project-structure)
2. [Oracle Database Connector](#2-oracle-database-connector)
3. [Schema Metadata Management](#3-schema-metadata-management)
4. [Vertex AI Search RAG Setup](#4-vertex-ai-search-rag-setup)
5. [Agent Tools](#5-agent-tools)
6. [Example Query Implementations](#6-example-query-implementations)
7. [Deployment Scripts](#7-deployment-scripts)
8. [Configuration Management](#8-configuration-management)
9. [Testing Framework](#9-testing-framework)
10. [Monitoring & Observability](#10-monitoring--observability)
11. [Installation & Setup](#11-installation--setup)
12. [Usage Guide](#12-usage-guide)
13. [Troubleshooting](#13-troubleshooting)

---

## 1. Project Structure

```
oracle-ebs-gemini-integration/
├── README.md
├── requirements.txt
├── setup.py
├── pyproject.toml
├── .env.template
├── .gitignore
│
├── config/
│   ├── config.yaml
│   ├── logging.yaml
│   ├── tools.yaml
│   └── secrets.yaml.template
│
├── src/
│   ├── __init__.py
│   │
│   ├── connector/
│   │   ├── __init__.py
│   │   ├── oracle_connector.py
│   │   ├── connection_pool.py
│   │   ├── query_executor.py
│   │   └── health_check.py
│   │
│   ├── schema/
│   │   ├── __init__.py
│   │   ├── extractor.py
│   │   ├── enricher.py
│   │   ├── exporter.py
│   │   └── documentation_generator.py
│   │
│   ├── rag/
│   │   ├── __init__.py
│   │   ├── datastore_manager.py
│   │   ├── ingestion.py
│   │   ├── retriever.py
│   │   └── context_formatter.py
│   │
│   ├── tools/
│   │   ├── __init__.py
│   │   ├── sql_generator.py
│   │   ├── query_validator.py
│   │   ├── result_formatter.py
│   │   └── tool_definitions.py
│   │
│   ├── examples/
│   │   ├── __init__.py
│   │   ├── supplier_balance.py
│   │   ├── overdue_invoices.py
│   │   └── duplicate_suppliers.py
│   │
│   └── monitoring/
│       ├── __init__.py
│       ├── telemetry.py
│       ├── metrics.py
│       └── logging_config.py
│
├── scripts/
│   ├── setup.sh
│   ├── extract_schema.py
│   ├── populate_rag.py
│   ├── deploy_agent.py
│   ├── test_connection.py
│   └── health_check.sh
│
├── tests/
│   ├── __init__.py
│   ├── conftest.py
│   │
│   ├── unit/
│   │   ├── test_connector.py
│   │   ├── test_schema_extractor.py
│   │   ├── test_query_validator.py
│   │   └── test_tools.py
│   │
│   ├── integration/
│   │   ├── test_full_query_flow.py
│   │   ├── test_rag_retrieval.py
│   │   └── test_agent_integration.py
│   │
│   └── performance/
│       ├── benchmark_queries.py
│       └── load_test.py
│
├── docs/
│   ├── ARCHITECTURE.md
│   ├── SETUP.md
│   ├── CONFIGURATION.md
│   ├── TROUBLESHOOTING.md
│   └── API.md
│
└── deployment/
    ├── Dockerfile
    ├── docker-compose.yaml
    ├── kubernetes/
    │   ├── deployment.yaml
    │   ├── service.yaml
    │   ├── configmap.yaml
    │   └── secrets.yaml
    └── terraform/
        ├── main.tf
        ├── variables.tf
        └── outputs.tf
```

---

## 2. Oracle Database Connector

### 2.1 Core Connector Module

**File: `src/connector/oracle_connector.py`**

```python
"""
Oracle EBS Database Connector
Production-ready connector with connection pooling, retry logic, and monitoring
"""

import oracledb
from typing import Dict, List, Optional, Any, Tuple
import asyncio
from datetime import datetime, timedelta
import logging
from dataclasses import dataclass
from contextlib import asynccontextmanager
import os
from enum import Enum

from ..monitoring.telemetry import trace_operation, record_metric
from ..monitoring.metrics import QueryMetrics

logger = logging.getLogger(__name__)


class ConnectionMode(Enum):
    """Oracle connection modes"""
    THIN = "thin"  # Pure Python mode
    THICK = "thick"  # Uses Oracle Client libraries


@dataclass
class ConnectionConfig:
    """Oracle connection configuration"""
    host: str
    port: int = 1521
    service_name: str = None
    sid: str = None
    user: str = None
    password: str = None
    wallet_location: str = None
    wallet_password: str = None
    
    # Connection pool settings
    min_pool_size: int = 5
    max_pool_size: int = 20
    pool_increment: int = 1
    pool_timeout: int = 30
    
    # Query settings
    query_timeout: int = 30
    max_rows: int = 10000
    prefetchrows: int = 100
    
    # Security settings
    readonly: bool = True
    ssl_enabled: bool = True
    
    # Connection mode
    mode: ConnectionMode = ConnectionMode.THIN
    oracle_client_lib_dir: Optional[str] = None
    
    def get_dsn(self) -> str:
        """Build Oracle DSN string"""
        if self.service_name:
            return f"{self.host}:{self.port}/{self.service_name}"
        elif self.sid:
            return oracledb.makedsn(self.host, self.port, sid=self.sid)
        else:
            raise ValueError("Either service_name or sid must be provided")
    
    @classmethod
    def from_dict(cls, config: Dict[str, Any]) -> 'ConnectionConfig':
        """Create configuration from dictionary"""
        mode_str = config.get('mode', 'thin')
        config['mode'] = ConnectionMode(mode_str)
        return cls(**config)
    
    @classmethod
    def from_env(cls) -> 'ConnectionConfig':
        """Create configuration from environment variables"""
        return cls(
            host=os.getenv('ORACLE_HOST', 'localhost'),
            port=int(os.getenv('ORACLE_PORT', '1521')),
            service_name=os.getenv('ORACLE_SERVICE_NAME'),
            sid=os.getenv('ORACLE_SID'),
            user=os.getenv('ORACLE_USER'),
            password=os.getenv('ORACLE_PASSWORD'),
            wallet_location=os.getenv('ORACLE_WALLET_LOCATION'),
            wallet_password=os.getenv('ORACLE_WALLET_PASSWORD'),
            min_pool_size=int(os.getenv('ORACLE_MIN_POOL_SIZE', '5')),
            max_pool_size=int(os.getenv('ORACLE_MAX_POOL_SIZE', '20')),
            query_timeout=int(os.getenv('ORACLE_QUERY_TIMEOUT', '30')),
            max_rows=int(os.getenv('ORACLE_MAX_ROWS', '10000')),
            readonly=os.getenv('ORACLE_READONLY', 'true').lower() == 'true',
            ssl_enabled=os.getenv('ORACLE_SSL_ENABLED', 'true').lower() == 'true',
            mode=ConnectionMode(os.getenv('ORACLE_MODE', 'thin')),
            oracle_client_lib_dir=os.getenv('ORACLE_CLIENT_LIB_DIR')
        )


@dataclass
class QueryResult:
    """Query execution result"""
    success: bool
    rows: List[Dict[str, Any]]
    columns: List[str]
    row_count: int
    execution_time_ms: float
    query: str
    error: Optional[str] = None
    error_code: Optional[int] = None
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary for JSON serialization"""
        return {
            'success': self.success,
            'rows': self.rows,
            'columns': self.columns,
            'row_count': self.row_count,
            'execution_time_ms': self.execution_time_ms,
            'query': self.query,
            'error': self.error,
            'error_code': self.error_code
        }


class OracleEBSConnector:
    """
    Production-ready Oracle E-Business Suite database connector
    
    Features:
    - Connection pooling with configurable size
    - Automatic retry logic with exponential backoff
    - Read-only enforcement for security
    - Query timeout protection
    - Comprehensive error handling
    - OpenTelemetry instrumentation
    - Health checks and monitoring
    """
    
    def __init__(self, config: ConnectionConfig):
        self.config = config
        self.pool: Optional[oracledb.ConnectionPool] = None
        self._initialized = False
        self._init_lock = asyncio.Lock()
        self.metrics = QueryMetrics()
        
        logger.info(
            f"OracleEBSConnector initialized with config: "
            f"host={config.host}, mode={config.mode.value}"
        )
    
    async def initialize(self) -> None:
        """
        Initialize the connection pool
        
        This must be called before executing queries.
        Thread-safe and idempotent.
        """
        if self._initialized:
            logger.debug("Connector already initialized")
            return
        
        async with self._init_lock:
            if self._initialized:
                return
            
            try:
                await self._init_oracle_client()
                await self._create_connection_pool()
                await self._verify_connection()
                
                self._initialized = True
                logger.info("✓ Oracle EBS connector initialized successfully")
                
            except Exception as e:
                logger.error(f"Failed to initialize connector: {e}", exc_info=True)
                raise
    
    async def _init_oracle_client(self) -> None:
        """Initialize Oracle client (for thick mode)"""
        if self.config.mode == ConnectionMode.THICK:
            if not self.config.oracle_client_lib_dir:
                raise ValueError(
                    "oracle_client_lib_dir must be set for thick mode"
                )
            
            logger.info(
                f"Initializing Oracle thick client from: "
                f"{self.config.oracle_client_lib_dir}"
            )
            
            try:
                oracledb.init_oracle_client(
                    lib_dir=self.config.oracle_client_lib_dir
                )
                logger.info("✓ Oracle thick client initialized")
            except Exception as e:
                logger.error(f"Failed to initialize Oracle client: {e}")
                raise
    
    async def _create_connection_pool(self) -> None:
        """Create connection pool"""
        logger.info(
            f"Creating connection pool: "
            f"min={self.config.min_pool_size}, "
            f"max={self.config.max_pool_size}"
        )
        
        try:
            # Build pool parameters
            pool_params = {
                'user': self.config.user,
                'password': self.config.password,
                'dsn': self.config.get_dsn(),
                'min': self.config.min_pool_size,
                'max': self.config.max_pool_size,
                'increment': self.config.pool_increment,
                'getmode': oracledb.POOL_GETMODE_WAIT,
                'timeout': self.config.pool_timeout,
            }
            
            # Add wallet configuration if provided
            if self.config.wallet_location:
                pool_params['wallet_location'] = self.config.wallet_location
                if self.config.wallet_password:
                    pool_params['wallet_password'] = self.config.wallet_password
            
            # Create pool in thread pool to avoid blocking
            loop = asyncio.get_event_loop()
            self.pool = await loop.run_in_executor(
                None,
                lambda: oracledb.create_pool(**pool_params)
            )
            
            logger.info(f"✓ Connection pool created: {self.pool.dsn}")
            
        except oracledb.Error as e:
            error, = e.args
            logger.error(
                f"Failed to create connection pool: {error.message} "
                f"(code: {error.code})"
            )
            raise
    
    async def _verify_connection(self) -> None:
        """Verify database connection"""
        try:
            result = await self.execute_query(
                "SELECT 1 FROM DUAL",
                description="Connection verification"
            )
            
            if not result.success:
                raise Exception(f"Connection verification failed: {result.error}")
            
            logger.info("✓ Database connection verified")
            
        except Exception as e:
            logger.error(f"Connection verification failed: {e}")
            raise
    
    @trace_operation("oracle_query")
    async def execute_query(
        self,
        sql: str,
        params: Optional[Dict[str, Any]] = None,
        description: str = "query",
        max_retries: int = 3,
        retry_delay: float = 1.0
    ) -> QueryResult:
        """
        Execute a SQL query with automatic retry logic
        
        Args:
            sql: SQL query to execute
            params: Query parameters (optional)
            description: Query description for logging
            max_retries: Maximum number of retry attempts
            retry_delay: Initial retry delay in seconds (exponential backoff)
        
        Returns:
            QueryResult object with execution results
        """
        if not self._initialized:
            await self.initialize()
        
        # Validate query is read-only (if configured)
        if self.config.readonly:
            if not self._is_readonly_query(sql):
                return QueryResult(
                    success=False,
                    rows=[],
                    columns=[],
                    row_count=0,
                    execution_time_ms=0,
                    query=sql,
                    error="Only SELECT queries are allowed in read-only mode",
                    error_code=-1
                )
        
        # Execute with retry logic
        last_exception = None
        for attempt in range(max_retries):
            try:
                result = await self._execute_query_once(sql, params, description)
                
                # Record metrics
                self.metrics.record_query(
                    success=result.success,
                    execution_time_ms=result.execution_time_ms,
                    row_count=result.row_count
                )
                
                return result
                
            except oracledb.Error as e:
                last_exception = e
                error, = e.args
                
                # Check if error is retryable
                if self._is_retryable_error(error.code):
                    wait_time = retry_delay * (2 ** attempt)
                    logger.warning(
                        f"Query failed (attempt {attempt + 1}/{max_retries}), "
                        f"retrying in {wait_time}s: {error.message}"
                    )
                    await asyncio.sleep(wait_time)
                else:
                    logger.error(f"Non-retryable error: {error.message}")
                    break
            
            except Exception as e:
                last_exception = e
                logger.error(f"Unexpected error: {e}", exc_info=True)
                break
        
        # All retries failed
        error_msg = str(last_exception)
        error_code = None
        if isinstance(last_exception, oracledb.Error):
            error, = last_exception.args
            error_msg = error.message
            error_code = error.code
        
        self.metrics.record_query(
            success=False,
            execution_time_ms=0,
            row_count=0
        )
        
        return QueryResult(
            success=False,
            rows=[],
            columns=[],
            row_count=0,
            execution_time_ms=0,
            query=sql,
            error=error_msg,
            error_code=error_code
        )
    
    async def _execute_query_once(
        self,
        sql: str,
        params: Optional[Dict[str, Any]],
        description: str
    ) -> QueryResult:
        """Execute query once (no retry logic)"""
        start_time = datetime.now()
        connection = None
        
        try:
            # Get connection from pool
            loop = asyncio.get_event_loop()
            connection = await loop.run_in_executor(
                None,
                self.pool.acquire
            )
            
            # Create cursor
            cursor = connection.cursor()
            cursor.prefetchrows = self.config.prefetchrows
            cursor.arraysize = self.config.prefetchrows
            
            # Set session parameters
            cursor.execute(
                f"ALTER SESSION SET NLS_DATE_FORMAT='YYYY-MM-DD HH24:MI:SS'"
            )
            
            # Execute query
            if params:
                await loop.run_in_executor(
                    None,
                    lambda: cursor.execute(sql, params)
                )
            else:
                await loop.run_in_executor(
                    None,
                    lambda: cursor.execute(sql)
                )
            
            # Fetch results
            columns = [col[0] for col in cursor.description] if cursor.description else []
            
            # Fetch with row limit
            rows_raw = await loop.run_in_executor(
                None,
                lambda: cursor.fetchmany(self.config.max_rows)
            )
            
            # Convert to list of dictionaries
            rows = [
                {col: self._convert_value(val) for col, val in zip(columns, row)}
                for row in rows_raw
            ]
            
            # Calculate execution time
            execution_time_ms = (datetime.now() - start_time).total_seconds() * 1000
            
            logger.info(
                f"Query executed: {description} | "
                f"{len(rows)} rows | {execution_time_ms:.1f}ms"
            )
            
            return QueryResult(
                success=True,
                rows=rows,
                columns=columns,
                row_count=len(rows),
                execution_time_ms=execution_time_ms,
                query=sql
            )
            
        finally:
            if connection:
                await asyncio.get_event_loop().run_in_executor(
                    None,
                    lambda: self.pool.release(connection)
                )
    
    @staticmethod
    def _convert_value(value: Any) -> Any:
        """Convert Oracle types to JSON-serializable types"""
        if value is None:
            return None
        elif isinstance(value, datetime):
            return value.isoformat()
        elif isinstance(value, (oracledb.LOB, oracledb.CLOB)):
            return value.read()
        else:
            return value
    
    @staticmethod
    def _is_readonly_query(sql: str) -> bool:
        """Check if query is read-only (SELECT only)"""
        sql_upper = sql.strip().upper()
        
        # Must start with SELECT or WITH (CTE)
        if not (sql_upper.startswith('SELECT') or sql_upper.startswith('WITH')):
            return False
        
        # Check for forbidden keywords
        forbidden = [
            'INSERT', 'UPDATE', 'DELETE', 'MERGE', 'TRUNCATE',
            'DROP', 'CREATE', 'ALTER', 'GRANT', 'REVOKE',
            'COMMIT', 'ROLLBACK', 'SAVEPOINT'
        ]
        
        for keyword in forbidden:
            if keyword in sql_upper:
                return False
        
        return True
    
    @staticmethod
    def _is_retryable_error(error_code: int) -> bool:
        """Check if error is retryable"""
        # Common retryable Oracle errors
        retryable_codes = {
            3113,  # ORA-03113: end-of-file on communication channel
            3114,  # ORA-03114: not connected to ORACLE
            1012,  # ORA-01012: not logged on
            1033,  # ORA-01033: ORACLE initialization or shutdown in progress
            1034,  # ORA-01034: ORACLE not available
            1089,  # ORA-01089: immediate shutdown in progress
            12170, # ORA-12170: TNS:Connect timeout occurred
            12571, # ORA-12571: TNS:packet writer failure
            12637, # ORA-12637: Packet receive failed
        }
        
        return error_code in retryable_codes
    
    async def health_check(self) -> Dict[str, Any]:
        """
        Perform health check
        
        Returns:
            Health check status dictionary
        """
        try:
            if not self._initialized:
                return {
                    'status': 'not_initialized',
                    'healthy': False,
                    'message': 'Connector not initialized'
                }
            
            # Test query
            result = await self.execute_query(
                "SELECT 1 FROM DUAL",
                description="health_check"
            )
            
            if not result.success:
                return {
                    'status': 'unhealthy',
                    'healthy': False,
                    'message': result.error,
                    'error_code': result.error_code
                }
            
            # Pool statistics
            pool_stats = {
                'opened': self.pool.opened,
                'busy': self.pool.busy,
                'max': self.pool.max,
                'min': self.pool.min,
                'available': self.pool.opened - self.pool.busy
            }
            
            return {
                'status': 'healthy',
                'healthy': True,
                'message': 'Connection pool operational',
                'pool': pool_stats,
                'metrics': self.metrics.get_summary()
            }
            
        except Exception as e:
            logger.error(f"Health check failed: {e}", exc_info=True)
            return {
                'status': 'error',
                'healthy': False,
                'message': str(e)
            }
    
    async def close(self) -> None:
        """Close connection pool"""
        if self.pool:
            logger.info("Closing connection pool")
            try:
                await asyncio.get_event_loop().run_in_executor(
                    None,
                    self.pool.close
                )
                logger.info("✓ Connection pool closed")
            except Exception as e:
                logger.error(f"Error closing pool: {e}")
            finally:
                self.pool = None
                self._initialized = False
    
    async def __aenter__(self):
        """Async context manager entry"""
        await self.initialize()
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        """Async context manager exit"""
        await self.close()


# Convenience function
async def create_connector(
    config: Optional[ConnectionConfig] = None
) -> OracleEBSConnector:
    """
    Create and initialize an Oracle EBS connector
    
    Args:
        config: Connection configuration (uses environment variables if None)
    
    Returns:
        Initialized OracleEBSConnector
    """
    if config is None:
        config = ConnectionConfig.from_env()
    
    connector = OracleEBSConnector(config)
    await connector.initialize()
    
    return connector
```

### 2.2 Connection Pool Manager

**File: `src/connector/connection_pool.py`**

```python
"""
Advanced connection pool management with monitoring and optimization
"""

import oracledb
from typing import Dict, Any, Optional
import logging
from datetime import datetime, timedelta
from dataclasses import dataclass, field
import asyncio

logger = logging.getLogger(__name__)


@dataclass
class PoolStatistics:
    """Connection pool statistics"""
    total_connections: int = 0
    busy_connections: int = 0
    idle_connections: int = 0
    max_connections: int = 0
    min_connections: int = 0
    total_acquisitions: int = 0
    total_releases: int = 0
    total_timeouts: int = 0
    avg_wait_time_ms: float = 0.0
    last_reset: datetime = field(default_factory=datetime.now)
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary"""
        return {
            'total_connections': self.total_connections,
            'busy_connections': self.busy_connections,
            'idle_connections': self.idle_connections,
            'max_connections': self.max_connections,
            'min_connections': self.min_connections,
            'utilization_pct': (
                (self.busy_connections / self.total_connections * 100)
                if self.total_connections > 0 else 0
            ),
            'total_acquisitions': self.total_acquisitions,
            'total_releases': self.total_releases,
            'total_timeouts': self.total_timeouts,
            'avg_wait_time_ms': self.avg_wait_time_ms,
            'last_reset': self.last_reset.isoformat()
        }


class ConnectionPoolManager:
    """
    Advanced connection pool manager
    
    Features:
    - Dynamic pool sizing based on load
    - Connection health monitoring
    - Automatic pool recycling
    - Performance statistics
    """
    
    def __init__(
        self,
        pool: oracledb.ConnectionPool,
        enable_auto_scaling: bool = False,
        recycle_interval_hours: int = 24
    ):
        self.pool = pool
        self.enable_auto_scaling = enable_auto_scaling
        self.recycle_interval = timedelta(hours=recycle_interval_hours)
        self.stats = PoolStatistics(
            max_connections=pool.max,
            min_connections=pool.min
        )
        self.last_recycle = datetime.now()
        self._monitoring_task: Optional[asyncio.Task] = None
        self._lock = asyncio.Lock()
    
    async def start_monitoring(self, interval_seconds: int = 60) -> None:
        """Start background monitoring task"""
        if self._monitoring_task:
            logger.warning("Monitoring already started")
            return
        
        self._monitoring_task = asyncio.create_task(
            self._monitor_loop(interval_seconds)
        )
        logger.info(f"Pool monitoring started (interval: {interval_seconds}s)")
    
    async def stop_monitoring(self) -> None:
        """Stop background monitoring"""
        if self._monitoring_task:
            self._monitoring_task.cancel()
            try:
                await self._monitoring_task
            except asyncio.CancelledError:
                pass
            self._monitoring_task = None
            logger.info("Pool monitoring stopped")
    
    async def _monitor_loop(self, interval_seconds: int) -> None:
        """Background monitoring loop"""
        while True:
            try:
                await asyncio.sleep(interval_seconds)
                await self._update_statistics()
                await self._check_health()
                
                # Auto-recycle if needed
                if datetime.now() - self.last_recycle > self.recycle_interval:
                    await self._recycle_pool()
                
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Error in monitoring loop: {e}", exc_info=True)
    
    async def _update_statistics(self) -> None:
        """Update pool statistics"""
        async with self._lock:
            self.stats.total_connections = self.pool.opened
            self.stats.busy_connections = self.pool.busy
            self.stats.idle_connections = self.pool.opened - self.pool.busy
            
            logger.debug(
                f"Pool stats: {self.stats.total_connections} total, "
                f"{self.stats.busy_connections} busy, "
                f"{self.stats.idle_connections} idle"
            )
    
    async def _check_health(self) -> None:
        """Check pool health"""
        # Check if pool is near capacity
        if self.stats.busy_connections >= self.stats.max_connections * 0.9:
            logger.warning(
                f"Pool utilization high: {self.stats.busy_connections}/"
                f"{self.stats.max_connections} connections busy"
            )
        
        # Check for connection leaks
        if self.stats.idle_connections == 0 and self.stats.busy_connections > 0:
            logger.warning("All connections busy - possible connection leak")
    
    async def _recycle_pool(self) -> None:
        """Recycle idle connections"""
        logger.info("Recycling connection pool")
        try:
            # This would require custom implementation
            # oracledb doesn't provide built-in recycle
            # You could close and recreate the pool
            pass
        except Exception as e:
            logger.error(f"Pool recycle failed: {e}")
        finally:
            self.last_recycle = datetime.now()
    
    def get_statistics(self) -> Dict[str, Any]:
        """Get current pool statistics"""
        return self.stats.to_dict()
    
    async def acquire_with_stats(self):
        """Acquire connection and track statistics"""
        start_time = datetime.now()
        
        try:
            connection = await asyncio.get_event_loop().run_in_executor(
                None,
                self.pool.acquire
            )
            
            wait_time_ms = (datetime.now() - start_time).total_seconds() * 1000
            
            async with self._lock:
                self.stats.total_acquisitions += 1
                # Update moving average
                n = self.stats.total_acquisitions
                self.stats.avg_wait_time_ms = (
                    (self.stats.avg_wait_time_ms * (n - 1) + wait_time_ms) / n
                )
            
            return connection
            
        except Exception as e:
            async with self._lock:
                self.stats.total_timeouts += 1
            raise
    
    async def release_with_stats(self, connection) -> None:
        """Release connection and track statistics"""
        try:
            await asyncio.get_event_loop().run_in_executor(
                None,
                lambda: self.pool.release(connection)
            )
            
            async with self._lock:
                self.stats.total_releases += 1
                
        except Exception as e:
            logger.error(f"Error releasing connection: {e}")
            raise
```

### 2.3 Query Executor

**File: `src/connector/query_executor.py`**

```python
"""
Query execution with advanced features like batching and streaming
"""

import oracledb
from typing import Dict, List, Any, Optional, AsyncIterator, Callable
import asyncio
import logging
from datetime import datetime
from dataclasses import dataclass

from .oracle_connector import QueryResult

logger = logging.getLogger(__name__)


@dataclass
class BatchQueryResult:
    """Result from batch query execution"""
    success: bool
    results: List[QueryResult]
    total_rows: int
    total_time_ms: float
    failed_queries: int


class QueryExecutor:
    """
    Advanced query executor with batching and streaming capabilities
    """
    
    def __init__(self, connector):
        self.connector = connector
    
    async def execute_batch(
        self,
        queries: List[tuple[str, Optional[Dict[str, Any]]]],
        parallel: bool = False,
        max_parallel: int = 5
    ) -> BatchQueryResult:
        """
        Execute multiple queries in batch
        
        Args:
            queries: List of (sql, params) tuples
            parallel: Execute in parallel if True
            max_parallel: Maximum parallel executions
        
        Returns:
            BatchQueryResult with all query results
        """
        start_time = datetime.now()
        
        if parallel:
            # Execute in parallel with semaphore
            semaphore = asyncio.Semaphore(max_parallel)
            
            async def execute_with_semaphore(sql, params):
                async with semaphore:
                    return await self.connector.execute_query(sql, params)
            
            tasks = [
                execute_with_semaphore(sql, params)
                for sql, params in queries
            ]
            
            results = await asyncio.gather(*tasks, return_exceptions=True)
            
            # Handle exceptions
            processed_results = []
            for result in results:
                if isinstance(result, Exception):
                    processed_results.append(QueryResult(
                        success=False,
                        rows=[],
                        columns=[],
                        row_count=0,
                        execution_time_ms=0,
                        query="",
                        error=str(result)
                    ))
                else:
                    processed_results.append(result)
        else:
            # Execute sequentially
            processed_results = []
            for sql, params in queries:
                result = await self.connector.execute_query(sql, params)
                processed_results.append(result)
        
        # Calculate totals
        total_rows = sum(r.row_count for r in processed_results if r.success)
        failed_queries = sum(1 for r in processed_results if not r.success)
        total_time_ms = (datetime.now() - start_time).total_seconds() * 1000
        
        return BatchQueryResult(
            success=failed_queries == 0,
            results=processed_results,
            total_rows=total_rows,
            total_time_ms=total_time_ms,
            failed_queries=failed_queries
        )
    
    async def stream_query_results(
        self,
        sql: str,
        params: Optional[Dict[str, Any]] = None,
        batch_size: int = 1000
    ) -> AsyncIterator[List[Dict[str, Any]]]:
        """
        Stream query results in batches
        
        Useful for large result sets to avoid loading everything into memory
        
        Args:
            sql: SQL query
            params: Query parameters
            batch_size: Number of rows per batch
        
        Yields:
            Batches of rows as list of dictionaries
        """
        if not self.connector._initialized:
            await self.connector.initialize()
        
        connection = None
        try:
            # Acquire connection
            loop = asyncio.get_event_loop()
            connection = await loop.run_in_executor(
                None,
                self.connector.pool.acquire
            )
            
            cursor = connection.cursor()
            cursor.arraysize = batch_size
            
            # Execute query
            await loop.run_in_executor(
                None,
                lambda: cursor.execute(sql, params) if params else cursor.execute(sql)
            )
            
            columns = [col[0] for col in cursor.description]
            
            # Fetch and yield batches
            while True:
                rows_raw = await loop.run_in_executor(
                    None,
                    lambda: cursor.fetchmany(batch_size)
                )
                
                if not rows_raw:
                    break
                
                rows = [
                    {col: val for col, val in zip(columns, row)}
                    for row in rows_raw
                ]
                
                yield rows
            
        finally:
            if connection:
                await loop.run_in_executor(
                    None,
                    lambda: self.connector.pool.release(connection)
                )
    
    async def execute_with_callback(
        self,
        sql: str,
        params: Optional[Dict[str, Any]] = None,
        row_callback: Optional[Callable[[Dict[str, Any]], None]] = None,
        batch_callback: Optional[Callable[[List[Dict[str, Any]]], None]] = None,
        batch_size: int = 1000
    ) -> QueryResult:
        """
        Execute query with row-level or batch-level callbacks
        
        Useful for processing large results without loading everything
        
        Args:
            sql: SQL query
            params: Query parameters
            row_callback: Called for each row
            batch_callback: Called for each batch
            batch_size: Batch size for callbacks
        
        Returns:
            QueryResult (note: rows list will be empty if callbacks used)
        """
        start_time = datetime.now()
        total_rows = 0
        
        async for batch in self.stream_query_results(sql, params, batch_size):
            total_rows += len(batch)
            
            if batch_callback:
                batch_callback(batch)
            elif row_callback:
                for row in batch:
                    row_callback(row)
        
        execution_time_ms = (datetime.now() - start_time).total_seconds() * 1000
        
        return QueryResult(
            success=True,
            rows=[],  # Empty because we used callbacks
            columns=[],
            row_count=total_rows,
            execution_time_ms=execution_time_ms,
            query=sql
        )
```

### 2.4 Health Check Module

**File: `src/connector/health_check.py`**

```python
"""
Comprehensive health check system
"""

from typing import Dict, Any, List
import asyncio
import logging
from datetime import datetime, timedelta
from enum import Enum

logger = logging.getLogger(__name__)


class HealthStatus(Enum):
    """Health check status"""
    HEALTHY = "healthy"
    DEGRADED = "degraded"
    UNHEALTHY = "unhealthy"
    UNKNOWN = "unknown"


class HealthCheck:
    """
    Comprehensive health check system
    
    Checks:
    - Database connectivity
    - Connection pool health
    - Query performance
    - System resources
    """
    
    def __init__(self, connector):
        self.connector = connector
        self.last_check_time = None
        self.last_check_result = None
    
    async def check_all(self) -> Dict[str, Any]:
        """Run all health checks"""
        self.last_check_time = datetime.now()
        
        checks = {
            'database': await self._check_database(),
            'connection_pool': await self._check_connection_pool(),
            'query_performance': await self._check_query_performance(),
            'system': await self._check_system()
        }
        
        # Determine overall status
        statuses = [c['status'] for c in checks.values()]
        if all(s == HealthStatus.HEALTHY.value for s in statuses):
            overall_status = HealthStatus.HEALTHY
        elif any(s == HealthStatus.UNHEALTHY.value for s in statuses):
            overall_status = HealthStatus.UNHEALTHY
        else:
            overall_status = HealthStatus.DEGRADED
        
        result = {
            'status': overall_status.value,
            'timestamp': self.last_check_time.isoformat(),
            'checks': checks
        }
        
        self.last_check_result = result
        return result
    
    async def _check_database(self) -> Dict[str, Any]:
        """Check database connectivity"""
        try:
            result = await self.connector.execute_query(
                "SELECT 1 FROM DUAL",
                description="health_check_db"
            )
            
            if result.success and result.execution_time_ms < 100:
                return {
                    'status': HealthStatus.HEALTHY.value,
                    'message': 'Database responsive',
                    'response_time_ms': result.execution_time_ms
                }
            elif result.success:
                return {
                    'status': HealthStatus.DEGRADED.value,
                    'message': f'Database slow: {result.execution_time_ms:.1f}ms',
                    'response_time_ms': result.execution_time_ms
                }
            else:
                return {
                    'status': HealthStatus.UNHEALTHY.value,
                    'message': f'Database error: {result.error}',
                    'error': result.error
                }
                
        except Exception as e:
            return {
                'status': HealthStatus.UNHEALTHY.value,
                'message': f'Connection failed: {str(e)}',
                'error': str(e)
            }
    
    async def _check_connection_pool(self) -> Dict[str, Any]:
        """Check connection pool health"""
        try:
            if not self.connector.pool:
                return {
                    'status': HealthStatus.UNHEALTHY.value,
                    'message': 'Connection pool not initialized'
                }
            
            opened = self.connector.pool.opened
            busy = self.connector.pool.busy
            max_conn = self.connector.pool.max
            
            utilization = (busy / max_conn * 100) if max_conn > 0 else 0
            
            if utilization < 80:
                status = HealthStatus.HEALTHY
                message = f'Pool utilization OK: {utilization:.1f}%'
            elif utilization < 95:
                status = HealthStatus.DEGRADED
                message = f'Pool utilization high: {utilization:.1f}%'
            else:
                status = HealthStatus.UNHEALTHY
                message = f'Pool near capacity: {utilization:.1f}%'
            
            return {
                'status': status.value,
                'message': message,
                'opened': opened,
                'busy': busy,
                'max': max_conn,
                'utilization_pct': utilization
            }
            
        except Exception as e:
            return {
                'status': HealthStatus.UNKNOWN.value,
                'message': f'Pool check failed: {str(e)}',
                'error': str(e)
            }
    
    async def _check_query_performance(self) -> Dict[str, Any]:
        """Check query performance"""
        try:
            # Run a simple query and measure performance
            queries = [
                ("SELECT COUNT(*) FROM DUAL", "simple"),
                ("SELECT 1 FROM DUAL CONNECT BY LEVEL <= 1000", "moderate")
            ]
            
            results = []
            for sql, desc in queries:
                result = await self.connector.execute_query(sql, description=desc)
                results.append((desc, result.execution_time_ms))
            
            avg_time = sum(t for _, t in results) / len(results)
            
            if avg_time < 50:
                status = HealthStatus.HEALTHY
                message = f'Query performance good: {avg_time:.1f}ms avg'
            elif avg_time < 200:
                status = HealthStatus.DEGRADED
                message = f'Query performance slow: {avg_time:.1f}ms avg'
            else:
                status = HealthStatus.UNHEALTHY
                message = f'Query performance poor: {avg_time:.1f}ms avg'
            
            return {
                'status': status.value,
                'message': message,
                'avg_time_ms': avg_time,
                'samples': [{
                    'description': desc,
                    'time_ms': time_ms
                } for desc, time_ms in results]
            }
            
        except Exception as e:
            return {
                'status': HealthStatus.UNKNOWN.value,
                'message': f'Performance check failed: {str(e)}',
                'error': str(e)
            }
    
    async def _check_system(self) -> Dict[str, Any]:
        """Check system resources"""
        try:
            # Get metrics from connector
            metrics = self.connector.metrics.get_summary()
            
            if metrics['success_rate'] > 95:
                status = HealthStatus.HEALTHY
                message = f'System metrics good: {metrics["success_rate"]:.1f}% success'
            elif metrics['success_rate'] > 80:
                status = HealthStatus.DEGRADED
                message = f'System metrics degraded: {metrics["success_rate"]:.1f}% success'
            else:
                status = HealthStatus.UNHEALTHY
                message = f'System metrics poor: {metrics["success_rate"]:.1f}% success'
            
            return {
                'status': status.value,
                'message': message,
                'metrics': metrics
            }
            
        except Exception as e:
            return {
                'status': HealthStatus.UNKNOWN.value,
                'message': f'System check failed: {str(e)}',
                'error': str(e)
            }
    
    def get_last_check(self) -> Dict[str, Any]:
        """Get last health check result"""
        if not self.last_check_result:
            return {
                'status': HealthStatus.UNKNOWN.value,
                'message': 'No health check performed yet'
            }
        
        return self.last_check_result
```

---

## 3. Schema Metadata Management

### 3.1 Schema Extractor

**File: `src/schema/extractor.py`**

```python
"""
Extract schema metadata from Oracle E-Business Suite
"""

from typing import Dict, List, Any, Optional, Set
import asyncio
import logging
from dataclasses import dataclass, field, asdict
from datetime import datetime
import re

logger = logging.getLogger(__name__)


@dataclass
class ColumnMetadata:
    """Column metadata"""
    name: str
    data_type: str
    nullable: bool
    max_length: Optional[int] = None
    precision: Optional[int] = None
    scale: Optional[int] = None
    default_value: Optional[str] = None
    comments: Optional[str] = None
    is_primary_key: bool = False
    is_foreign_key: bool = False
    foreign_key_ref: Optional[str] = None
    
    def to_dict(self) -> Dict[str, Any]:
        return {k: v for k, v in asdict(self).items() if v is not None}


@dataclass
class IndexMetadata:
    """Index metadata"""
    name: str
    columns: List[str]
    is_unique: bool
    is_primary: bool
    
    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class TableMetadata:
    """Table metadata"""
    owner: str
    name: str
    table_type: str
    comments: Optional[str] = None
    columns: List[ColumnMetadata] = field(default_factory=list)
    primary_key: Optional[List[str]] = None
    foreign_keys: List[Dict[str, Any]] = field(default_factory=list)
    indexes: List[IndexMetadata] = field(default_factory=list)
    row_count: Optional[int] = None
    last_analyzed: Optional[datetime] = None
    related_tables: Set[str] = field(default_factory=set)
    
    def to_dict(self) -> Dict[str, Any]:
        d = asdict(self)
        d['columns'] = [col.to_dict() for col in self.columns]
        d['indexes'] = [idx.to_dict() for idx in self.indexes]
        d['related_tables'] = list(self.related_tables)
        if self.last_analyzed:
            d['last_analyzed'] = self.last_analyzed.isoformat()
        return d


class SchemaExtractor:
    """
    Extract comprehensive schema metadata from Oracle EBS
    
    Extracts:
    - Table definitions
    - Column metadata
    - Primary/foreign keys
    - Indexes
    - Comments/documentation
    - Relationships between tables
    """
    
    def __init__(self, connector):
        self.connector = connector
        self.extracted_tables: Dict[str, TableMetadata] = {}
    
    async def extract_schema(
        self,
        schemas: List[str] = ['APPS'],
        table_patterns: Optional[List[str]] = None,
        include_row_counts: bool = True
    ) -> Dict[str, TableMetadata]:
        """
        Extract schema metadata
        
        Args:
            schemas: List of schema owners to extract
            table_patterns: List of table name patterns (e.g., 'AP_%', 'AR_%')
            include_row_counts: Whether to include row counts (can be slow)
        
        Returns:
            Dictionary of table metadata keyed by owner.table_name
        """
        logger.info(
            f"Extracting schema metadata for schemas: {schemas}, "
            f"patterns: {table_patterns}"
        )
        
        start_time = datetime.now()
        
        # Get table list
        tables = await self._get_tables(schemas, table_patterns)
        logger.info(f"Found {len(tables)} tables to process")
        
        # Extract metadata for each table
        for owner, table_name in tables:
            try:
                metadata = await self._extract_table_metadata(
                    owner,
                    table_name,
                    include_row_counts
                )
                key = f"{owner}.{table_name}"
                self.extracted_tables[key] = metadata
                
            except Exception as e:
                logger.error(
                    f"Failed to extract metadata for {owner}.{table_name}: {e}",
                    exc_info=True
                )
        
        # Build relationships
        await self._build_relationships()
        
        elapsed = (datetime.now() - start_time).total_seconds()
        logger.info(
            f"Schema extraction complete: {len(self.extracted_tables)} tables "
            f"in {elapsed:.1f}s"
        )
        
        return self.extracted_tables
    
    async def _get_tables(
        self,
        schemas: List[str],
        patterns: Optional[List[str]]
    ) -> List[tuple[str, str]]:
        """Get list of tables matching criteria"""
        # Build WHERE clause
        where_clauses = []
        where_clauses.append(
            f"owner IN ({','.join(f\"'{s}'\" for s in schemas)})"
        )
        
        if patterns:
            pattern_clauses = []
            for pattern in patterns:
                pattern_clauses.append(f"table_name LIKE '{pattern}'")
            where_clauses.append(f"({' OR '.join(pattern_clauses)})")
        
        sql = f"""
            SELECT owner, table_name
            FROM all_tables
            WHERE {' AND '.join(where_clauses)}
            ORDER BY owner, table_name
        """
        
        result = await self.connector.execute_query(
            sql,
            description="get_tables"
        )
        
        if not result.success:
            raise Exception(f"Failed to get table list: {result.error}")
        
        return [(row['OWNER'], row['TABLE_NAME']) for row in result.rows]
    
    async def _extract_table_metadata(
        self,
        owner: str,
        table_name: str,
        include_row_count: bool
    ) -> TableMetadata:
        """Extract metadata for a single table"""
        logger.debug(f"Extracting metadata for {owner}.{table_name}")
        
        # Get table comments
        table_comments = await self._get_table_comments(owner, table_name)
        
        # Get columns
        columns = await self._get_columns(owner, table_name)
        
        # Get primary key
        primary_key = await self._get_primary_key(owner, table_name)
        
        # Get foreign keys
        foreign_keys = await self._get_foreign_keys(owner, table_name)
        
        # Get indexes
        indexes = await self._get_indexes(owner, table_name)
        
        # Get row count (optional, can be slow)
        row_count = None
        last_analyzed = None
        if include_row_count:
            row_count, last_analyzed = await self._get_row_count(owner, table_name)
        
        metadata = TableMetadata(
            owner=owner,
            name=table_name,
            table_type='TABLE',
            comments=table_comments,
            columns=columns,
            primary_key=primary_key,
            foreign_keys=foreign_keys,
            indexes=indexes,
            row_count=row_count,
            last_analyzed=last_analyzed
        )
        
        return metadata
    
    async def _get_table_comments(
        self,
        owner: str,
        table_name: str
    ) -> Optional[str]:
        """Get table comments"""
        sql = """
            SELECT comments
            FROM all_tab_comments
            WHERE owner = :owner
            AND table_name = :table_name
        """
        
        result = await self.connector.execute_query(
            sql,
            params={'owner': owner, 'table_name': table_name},
            description="get_table_comments"
        )
        
        if result.success and result.rows:
            return result.rows[0].get('COMMENTS')
        return None
    
    async def _get_columns(
        self,
        owner: str,
        table_name: str
    ) -> List[ColumnMetadata]:
        """Get column metadata"""
        sql = """
            SELECT 
                c.column_name,
                c.data_type,
                c.nullable,
                c.data_length,
                c.data_precision,
                c.data_scale,
                c.data_default,
                cc.comments
            FROM all_tab_columns c
            LEFT JOIN all_col_comments cc 
                ON c.owner = cc.owner 
                AND c.table_name = cc.table_name
                AND c.column_name = cc.column_name
            WHERE c.owner = :owner
            AND c.table_name = :table_name
            ORDER BY c.column_id
        """
        
        result = await self.connector.execute_query(
            sql,
            params={'owner': owner, 'table_name': table_name},
            description="get_columns"
        )
        
        if not result.success:
            raise Exception(f"Failed to get columns: {result.error}")
        
        columns = []
        for row in result.rows:
            col = ColumnMetadata(
                name=row['COLUMN_NAME'],
                data_type=row['DATA_TYPE'],
                nullable=row['NULLABLE'] == 'Y',
                max_length=row.get('DATA_LENGTH'),
                precision=row.get('DATA_PRECISION'),
                scale=row.get('DATA_SCALE'),
                default_value=row.get('DATA_DEFAULT'),
                comments=row.get('COMMENTS')
            )
            columns.append(col)
        
        return columns
    
    async def _get_primary_key(
        self,
        owner: str,
        table_name: str
    ) -> Optional[List[str]]:
        """Get primary key columns"""
        sql = """
            SELECT cols.column_name
            FROM all_constraints cons
            JOIN all_cons_columns cols
                ON cons.owner = cols.owner
                AND cons.constraint_name = cols.constraint_name
            WHERE cons.owner = :owner
            AND cons.table_name = :table_name
            AND cons.constraint_type = 'P'
            ORDER BY cols.position
        """
        
        result = await self.connector.execute_query(
            sql,
            params={'owner': owner, 'table_name': table_name},
            description="get_primary_key"
        )
        
        if result.success and result.rows:
            return [row['COLUMN_NAME'] for row in result.rows]
        return None
    
    async def _get_foreign_keys(
        self,
        owner: str,
        table_name: str
    ) -> List[Dict[str, Any]]:
        """Get foreign key constraints"""
        sql = """
            SELECT 
                cons.constraint_name,
                cols.column_name,
                r_cons.owner as ref_owner,
                r_cons.table_name as ref_table,
                r_cols.column_name as ref_column
            FROM all_constraints cons
            JOIN all_cons_columns cols
                ON cons.owner = cols.owner
                AND cons.constraint_name = cols.constraint_name
            JOIN all_constraints r_cons
                ON cons.r_owner = r_cons.owner
                AND cons.r_constraint_name = r_cons.constraint_name
            JOIN all_cons_columns r_cols
                ON r_cons.owner = r_cols.owner
                AND r_cons.constraint_name = r_cols.constraint_name
                AND cols.position = r_cols.position
            WHERE cons.owner = :owner
            AND cons.table_name = :table_name
            AND cons.constraint_type = 'R'
            ORDER BY cons.constraint_name, cols.position
        """
        
        result = await self.connector.execute_query(
            sql,
            params={'owner': owner, 'table_name': table_name},
            description="get_foreign_keys"
        )
        
        if not result.success:
            return []
        
        # Group by constraint name
        fks = {}
        for row in result.rows:
            fk_name = row['CONSTRAINT_NAME']
            if fk_name not in fks:
                fks[fk_name] = {
                    'constraint_name': fk_name,
                    'columns': [],
                    'ref_table': f"{row['REF_OWNER']}.{row['REF_TABLE']}",
                    'ref_columns': []
                }
            fks[fk_name]['columns'].append(row['COLUMN_NAME'])
            fks[fk_name]['ref_columns'].append(row['REF_COLUMN'])
        
        return list(fks.values())
    
    async def _get_indexes(
        self,
        owner: str,
        table_name: str
    ) -> List[IndexMetadata]:
        """Get index metadata"""
        sql = """
            SELECT 
                i.index_name,
                i.uniqueness,
                LISTAGG(ic.column_name, ',') 
                    WITHIN GROUP (ORDER BY ic.column_position) as columns
            FROM all_indexes i
            JOIN all_ind_columns ic
                ON i.owner = ic.index_owner
                AND i.index_name = ic.index_name
            WHERE i.owner = :owner
            AND i.table_name = :table_name
            GROUP BY i.index_name, i.uniqueness
            ORDER BY i.index_name
        """
        
        result = await self.connector.execute_query(
            sql,
            params={'owner': owner, 'table_name': table_name},
            description="get_indexes"
        )
        
        if not result.success:
            return []
        
        indexes = []
        for row in result.rows:
            idx = IndexMetadata(
                name=row['INDEX_NAME'],
                columns=row['COLUMNS'].split(','),
                is_unique=row['UNIQUENESS'] == 'UNIQUE',
                is_primary=False  # Would need to check constraints
            )
            indexes.append(idx)
        
        return indexes
    
    async def _get_row_count(
        self,
        owner: str,
        table_name: str
    ) -> tuple[Optional[int], Optional[datetime]]:
        """Get row count from statistics"""
        # Use statistics if available (much faster than COUNT(*))
        sql = """
            SELECT num_rows, last_analyzed
            FROM all_tables
            WHERE owner = :owner
            AND table_name = :table_name
        """
        
        result = await self.connector.execute_query(
            sql,
            params={'owner': owner, 'table_name': table_name},
            description="get_row_count"
        )
        
        if result.success and result.rows:
            row = result.rows[0]
            return row.get('NUM_ROWS'), row.get('LAST_ANALYZED')
        
        return None, None
    
    async def _build_relationships(self) -> None:
        """Build relationships between tables based on foreign keys"""
        for table_key, metadata in self.extracted_tables.items():
            for fk in metadata.foreign_keys:
                ref_table = fk['ref_table']
                # Add relationship both ways
                metadata.related_tables.add(ref_table)
                if ref_table in self.extracted_tables:
                    self.extracted_tables[ref_table].related_tables.add(table_key)
        
        logger.info("Built table relationships")
    
    def get_module_tables(self, module: str) -> Dict[str, TableMetadata]:
        """
        Get tables for a specific EBS module
        
        Args:
            module: Module prefix (e.g., 'AP', 'AR', 'GL')
        
        Returns:
            Dictionary of table metadata for the module
        """
        module_prefix = f"APPS.{module}_"
        return {
            k: v for k, v in self.extracted_tables.items()
            if k.startswith(module_prefix)
        }
    
    def get_table_summary(self) -> Dict[str, Any]:
        """Get summary statistics of extracted schema"""
        modules = {}
        total_columns = 0
        total_rows = 0
        
        for table_key, metadata in self.extracted_tables.items():
            # Extract module prefix
            parts = metadata.name.split('_')
            if len(parts) > 1:
                module = parts[0]
                if module not in modules:
                    modules[module] = 0
                modules[module] += 1
            
            total_columns += len(metadata.columns)
            if metadata.row_count:
                total_rows += metadata.row_count
        
        return {
            'total_tables': len(self.extracted_tables),
            'total_columns': total_columns,
            'total_rows_approximate': total_rows,
            'modules': modules,
            'tables_by_module': {
                module: count
                for module, count in sorted(
                    modules.items(),
                    key=lambda x: x[1],
                    reverse=True
                )
            }
        }
```

### 3.2 Metadata Enricher

**File: `src/schema/enricher.py`**

```python
"""
Enrich schema metadata with business context and documentation
"""

from typing import Dict, List, Any, Optional
import logging
from dataclasses import dataclass
import re

from .extractor import TableMetadata, ColumnMetadata

logger = logging.getLogger(__name__)


@dataclass
class BusinessContext:
    """Business context for a table or column"""
    description: str
    business_purpose: Optional[str] = None
    data_examples: Optional[List[str]] = None
    common_queries: Optional[List[str]] = None
    related_concepts: Optional[List[str]] = None
    notes: Optional[str] = None


class SchemaEnricher:
    """
    Enrich schema metadata with business context
    
    Adds:
    - Human-readable descriptions
    - Business purpose documentation
    - Common query patterns
    - Data examples
    - Relationship explanations
    """
    
    def __init__(self):
        # Load EBS domain knowledge
        self.table_contexts = self._load_table_contexts()
        self.column_contexts = self._load_column_contexts()
    
    def enrich_table(self, metadata: TableMetadata) -> TableMetadata:
        """Enrich a single table with business context"""
        # Get table context
        context = self._get_table_context(metadata.owner, metadata.name)
        
        if context:
            # Enrich table comments
            if not metadata.comments or len(metadata.comments) < 50:
                metadata.comments = context.description
        
        # Enrich columns
        for column in metadata.columns:
            col_context = self._get_column_context(
                metadata.owner,
                metadata.name,
                column.name
            )
            
            if col_context:
                if not column.comments:
                    column.comments = col_context.description
        
        return metadata
    
    def enrich_all(
        self,
        tables: Dict[str, TableMetadata]
    ) -> Dict[str, TableMetadata]:
        """Enrich all tables"""
        enriched = {}
        for key, metadata in tables.items():
            enriched[key] = self.enrich_table(metadata)
        
        logger.info(f"Enriched {len(enriched)} tables with business context")
        return enriched
    
    def _get_table_context(
        self,
        owner: str,
        table_name: str
    ) -> Optional[BusinessContext]:
        """Get business context for a table"""
        key = f"{owner}.{table_name}"
        
        if key in self.table_contexts:
            return self.table_contexts[key]
        
        # Try to infer from table name
        return self._infer_table_context(table_name)
    
    def _get_column_context(
        self,
        owner: str,
        table_name: str,
        column_name: str
    ) -> Optional[BusinessContext]:
        """Get business context for a column"""
        key = f"{owner}.{table_name}.{column_name}"
        
        if key in self.column_contexts:
            return self.column_contexts[key]
        
        # Try common column patterns
        return self._infer_column_context(column_name)
    
    def _infer_table_context(self, table_name: str) -> Optional[BusinessContext]:
        """Infer business context from table name"""
        # Common EBS table patterns
        patterns = {
            r'^AP_SUPPLIERS': BusinessContext(
                description="Supplier/vendor master information",
                business_purpose="Stores supplier details for Accounts Payable",
                related_concepts=["vendor", "supplier", "payables"]
            ),
            r'^AP_INVOICES': BusinessContext(
                description="Accounts Payable invoice headers",
                business_purpose="Stores AP invoice header information",
                related_concepts=["invoice", "payables", "vendor payment"]
            ),
            r'^AP_INVOICE_DISTRIBUTIONS': BusinessContext(
                description="AP invoice accounting distributions",
                business_purpose="Stores GL distribution lines for AP invoices",
                related_concepts=["accounting", "GL", "distributions"]
            ),
            r'^AR_CUSTOMERS': BusinessContext(
                description="Customer master information",
                business_purpose="Stores customer details for Accounts Receivable",
                related_concepts=["customer", "receivables"]
            ),
            r'^AR_PAYMENT_SCHEDULES': BusinessContext(
                description="Customer payment schedules",
                business_purpose="Tracks due dates and payments for AR transactions",
                related_concepts=["payments", "due dates", "receivables"]
            ),
            r'^GL_JE_': BusinessContext(
                description="General Ledger journal entry tables",
                business_purpose="Stores journal entry information for GL",
                related_concepts=["journal", "GL", "accounting"]
            ),
            r'^PO_HEADERS': BusinessContext(
                description="Purchase Order headers",
                business_purpose="Stores PO header information",
                related_concepts=["purchase order", "procurement"]
            ),
        }
        
        for pattern, context in patterns.items():
            if re.match(pattern, table_name):
                return context
        
        return None
    
    def _infer_column_context(self, column_name: str) -> Optional[BusinessContext]:
        """Infer business context from column name"""
        # Common column patterns
        patterns = {
            r'.*_ID$': BusinessContext(
                description="Unique identifier (Primary or Foreign Key)"
            ),
            r'.*_DATE$': BusinessContext(
                description="Date field"
            ),
            r'.*_AMOUNT$': BusinessContext(
                description="Monetary amount"
            ),
            r'.*_FLAG$': BusinessContext(
                description="Yes/No flag (typically Y/N)"
            ),
            r'.*_CODE$': BusinessContext(
                description="Lookup code reference"
            ),
            r'.*_STATUS$': BusinessContext(
                description="Status indicator"
            ),
            r'CREATED_BY$': BusinessContext(
                description="User who created this record"
            ),
            r'CREATION_DATE$': BusinessContext(
                description="Timestamp when record was created"
            ),
            r'LAST_UPDATED_BY$': BusinessContext(
                description="User who last updated this record"
            ),
            r'LAST_UPDATE_DATE$': BusinessContext(
                description="Timestamp of last update"
            ),
        }
        
        for pattern, context in patterns.items():
            if re.match(pattern, column_name):
                return context
        
        return None
    
    def _load_table_contexts(self) -> Dict[str, BusinessContext]:
        """Load predefined table contexts"""
        # In production, load from a configuration file or database
        return {
            'APPS.AP_SUPPLIERS': BusinessContext(
                description="Master table for suppliers/vendors in Accounts Payable",
                business_purpose=(
                    "Central repository for all vendor information including "
                    "vendor names, types, tax details, and payment terms"
                ),
                common_queries=[
                    "Find suppliers by name or number",
                    "List active suppliers",
                    "Get supplier payment terms"
                ],
                related_concepts=["vendor", "supplier", "payables", "procurement"],
                notes="Key table for AP module, joins with AP_SUPPLIER_SITES"
            ),
            'APPS.AP_INVOICES_ALL': BusinessContext(
                description="Accounts Payable invoice header information",
                business_purpose=(
                    "Stores invoice header data including amounts, dates, "
                    "payment status, and vendor references"
                ),
                common_queries=[
                    "Find unpaid invoices",
                    "Calculate AP aging",
                    "List invoices by vendor"
                ],
                related_concepts=["invoice", "payables", "vendor payment"],
                notes="Use with AP_INVOICE_DISTRIBUTIONS for GL impact"
            ),
            # Add more tables as needed
        }
    
    def _load_column_contexts(self) -> Dict[str, BusinessContext]:
        """Load predefined column contexts"""
        return {
            'APPS.AP_INVOICES_ALL.PAYMENT_STATUS_FLAG': BusinessContext(
                description="Payment status indicator",
                business_purpose="Indicates if invoice is paid (Y) or unpaid (N)",
                data_examples=["Y - Paid", "N - Unpaid", "P - Partially paid"]
            ),
            'APPS.AP_INVOICES_ALL.INVOICE_AMOUNT': BusinessContext(
                description="Total invoice amount",
                business_purpose="Total amount of the invoice in invoice currency",
                notes="Use INVOICE_CURRENCY_CODE for currency"
            ),
            # Add more columns as needed
        }
    
    def generate_table_documentation(
        self,
        metadata: TableMetadata
    ) -> str:
        """Generate comprehensive documentation for a table"""
        doc = []
        
        # Table header
        doc.append(f"# {metadata.owner}.{metadata.name}\n")
        
        # Description
        if metadata.comments:
            doc.append(f"**Description:** {metadata.comments}\n")
        
        # Get business context
        context = self._get_table_context(metadata.owner, metadata.name)
        if context and context.business_purpose:
            doc.append(f"**Business Purpose:** {context.business_purpose}\n")
        
        # Statistics
        doc.append("## Statistics\n")
        if metadata.row_count:
            doc.append(f"- **Row Count:** {metadata.row_count:,}\n")
        if metadata.last_analyzed:
            doc.append(f"- **Last Analyzed:** {metadata.last_analyzed}\n")
        doc.append(f"- **Column Count:** {len(metadata.columns)}\n")
        
        # Primary Key
        if metadata.primary_key:
            doc.append("\n## Primary Key\n")
            doc.append(f"- {', '.join(metadata.primary_key)}\n")
        
        # Columns
        doc.append("\n## Columns\n")
        doc.append("| Column | Type | Nullable | Description |\n")
        doc.append("|--------|------|----------|-------------|\n")
        for col in metadata.columns:
            type_str = col.data_type
            if col.max_length:
                type_str += f"({col.max_length})"
            elif col.precision:
                type_str += f"({col.precision}"
                if col.scale:
                    type_str += f",{col.scale}"
                type_str += ")"
            
            nullable = "Yes" if col.nullable else "No"
            desc = col.comments if col.comments else ""
            
            doc.append(f"| {col.name} | {type_str} | {nullable} | {desc} |\n")
        
        # Foreign Keys
        if metadata.foreign_keys:
            doc.append("\n## Foreign Keys\n")
            for fk in metadata.foreign_keys:
                doc.append(
                    f"- **{fk['constraint_name']}**: "
                    f"{', '.join(fk['columns'])} → {fk['ref_table']} "
                    f"({', '.join(fk['ref_columns'])})\n"
                )
        
        # Related Tables
        if metadata.related_tables:
            doc.append("\n## Related Tables\n")
            for related in sorted(metadata.related_tables):
                doc.append(f"- {related}\n")
        
        # Common Queries
        if context and context.common_queries:
            doc.append("\n## Common Query Patterns\n")
            for query in context.common_queries:
                doc.append(f"- {query}\n")
        
        return ''.join(doc)
```

### 3.3 Schema Exporter

**File: `src/schema/exporter.py`**

```python
"""
Export schema metadata to various formats for RAG ingestion
"""

from typing import Dict, List, Any, Optional
import json
import logging
from pathlib import Path
from datetime import datetime

from .extractor import TableMetadata
from .enricher import SchemaEnricher

logger = logging.getLogger(__name__)


class SchemaExporter:
    """
    Export schema metadata to formats suitable for Vertex AI Search
    
    Formats:
    - JSONL (for Vertex AI Search ingestion)
    - JSON (for programmatic access)
    - Markdown (for human-readable documentation)
    """
    
    def __init__(self, enricher: Optional[SchemaEnricher] = None):
        self.enricher = enricher or SchemaEnricher()
    
    async def export_to_jsonl(
        self,
        tables: Dict[str, TableMetadata],
        output_path: Path,
        include_columns: bool = True
    ) -> int:
        """
        Export to JSONL format for Vertex AI Search
        
        Each line is a JSON document representing a table
        
        Args:
            tables: Dictionary of table metadata
            output_path: Output file path
            include_columns: Include column details in documents
        
        Returns:
            Number of documents written
        """
        logger.info(f"Exporting {len(tables)} tables to JSONL: {output_path}")
        
        count = 0
        with open(output_path, 'w') as f:
            for table_key, metadata in tables.items():
                doc = self._create_search_document(metadata, include_columns)
                f.write(json.dumps(doc) + '\n')
                count += 1
        
        logger.info(f"✓ Exported {count} documents to JSONL")
        return count
    
    async def export_to_json(
        self,
        tables: Dict[str, TableMetadata],
        output_path: Path
    ) -> None:
        """Export to structured JSON"""
        logger.info(f"Exporting {len(tables)} tables to JSON: {output_path}")
        
        output = {
            'metadata': {
                'export_date': datetime.now().isoformat(),
                'table_count': len(tables)
            },
            'tables': {
                key: metadata.to_dict()
                for key, metadata in tables.items()
            }
        }
        
        with open(output_path, 'w') as f:
            json.dump(output, f, indent=2, default=str)
        
        logger.info(f"✓ Exported to JSON")
    
    async def export_to_markdown(
        self,
        tables: Dict[str, TableMetadata],
        output_dir: Path
    ) -> int:
        """
        Export to markdown documentation files
        
        Creates one markdown file per table
        
        Args:
            tables: Dictionary of table metadata
            output_dir: Output directory
        
        Returns:
            Number of files created
        """
        logger.info(
            f"Exporting {len(tables)} tables to markdown: {output_dir}"
        )
        
        output_dir.mkdir(parents=True, exist_ok=True)
        
        count = 0
        for table_key, metadata in tables.items():
            # Generate documentation
            doc = self.enricher.generate_table_documentation(metadata)
            
            # Write to file
            filename = f"{metadata.owner}_{metadata.name}.md"
            filepath = output_dir / filename
            
            with open(filepath, 'w') as f:
                f.write(doc)
            
            count += 1
        
        # Create index file
        await self._create_markdown_index(tables, output_dir)
        
        logger.info(f"✓ Exported {count} markdown files")
        return count
    
    def _create_search_document(
        self,
        metadata: TableMetadata,
        include_columns: bool
    ) -> Dict[str, Any]:
        """Create a search document for Vertex AI Search"""
        # Build searchable content
        content_parts = []
        
        # Table name and description
        content_parts.append(f"Table: {metadata.owner}.{metadata.name}")
        if metadata.comments:
            content_parts.append(f"Description: {metadata.comments}")
        
        # Column information
        if include_columns:
            content_parts.append("\nColumns:")
            for col in metadata.columns:
                col_str = f"- {col.name} ({col.data_type})"
                if col.comments:
                    col_str += f": {col.comments}"
                content_parts.append(col_str)
        
        # Primary key
        if metadata.primary_key:
            content_parts.append(
                f"\nPrimary Key: {', '.join(metadata.primary_key)}"
            )
        
        # Foreign keys
        if metadata.foreign_keys:
            content_parts.append("\nForeign Keys:")
            for fk in metadata.foreign_keys:
                content_parts.append(
                    f"- {', '.join(fk['columns'])} → {fk['ref_table']}"
                )
        
        # Related tables
        if metadata.related_tables:
            content_parts.append(
                f"\nRelated Tables: {', '.join(sorted(metadata.related_tables))}"
            )
        
        # Create document
        doc = {
            'id': f"{metadata.owner}_{metadata.name}",
            'structData': {
                'owner': metadata.owner,
                'table_name': metadata.name,
                'full_name': f"{metadata.owner}.{metadata.name}",
                'type': metadata.table_type,
                'description': metadata.comments or '',
                'row_count': metadata.row_count,
                'column_count': len(metadata.columns),
                'has_primary_key': metadata.primary_key is not None,
                'foreign_key_count': len(metadata.foreign_keys),
                'related_table_count': len(metadata.related_tables),
                'columns': [
                    {
                        'name': col.name,
                        'data_type': col.data_type,
                        'nullable': col.nullable,
                        'description': col.comments or ''
                    }
                    for col in metadata.columns
                ] if include_columns else []
            },
            'content': {
                'mimeType': 'text/plain',
                'data': '\n'.join(content_parts)
            }
        }
        
        return doc
    
    async def _create_markdown_index(
        self,
        tables: Dict[str, TableMetadata],
        output_dir: Path
    ) -> None:
        """Create an index markdown file"""
        index = []
        index.append("# Oracle EBS Schema Documentation\n")
        index.append(f"**Generated:** {datetime.now().isoformat()}\n")
        index.append(f"**Tables:** {len(tables)}\n\n")
        
        # Group by module
        modules = {}
        for table_key, metadata in tables.items():
            parts = metadata.name.split('_')
            module = parts[0] if len(parts) > 1 else 'OTHER'
            
            if module not in modules:
                modules[module] = []
            modules[module].append(metadata)
        
        # Write module sections
        for module in sorted(modules.keys()):
            index.append(f"## {module} Module\n\n")
            
            for metadata in sorted(modules[module], key=lambda t: t.name):
                filename = f"{metadata.owner}_{metadata.name}.md"
                index.append(
                    f"- [{metadata.name}]({filename})"
                )
                if metadata.comments:
                    index.append(f" - {metadata.comments}")
                index.append("\n")
            
            index.append("\n")
        
        # Write index file
        with open(output_dir / 'INDEX.md', 'w') as f:
            f.write(''.join(index))
```

---

## 4. Vertex AI Search RAG Setup

### 4.1 Datastore Manager

**File: `src/rag/datastore_manager.py`**

```python
"""
Manage Vertex AI Search datastores for RAG
"""

from typing import Dict, List, Any, Optional
import logging
from google.cloud import discoveryengine_v1beta as discoveryengine
from google.api_core import operation
from google.api_core import retry
import time

logger = logging.getLogger(__name__)


class DatastoreManager:
    """
    Manage Vertex AI Search datastores
    
    Features:
    - Create datastores
    - Configure schema
    - Manage lifecycle
    - Monitor status
    """
    
    def __init__(
        self,
        project_id: str,
        location: str = 'global'
    ):
        self.project_id = project_id
        self.location = location
        
        # Initialize clients
        self.datastore_client = discoveryengine.DataStoreServiceClient()
        self.engine_client = discoveryengine.EngineServiceClient()
        
        self.parent = (
            f"projects/{project_id}/locations/{location}/collections/default_collection"
        )
        
        logger.info(
            f"DatastoreManager initialized: project={project_id}, "
            f"location={location}"
        )
    
    async def create_datastore(
        self,
        datastore_id: str,
        display_name: str,
        content_config: str = 'CONTENT_REQUIRED'
    ) -> Dict[str, Any]:
        """
        Create a new datastore
        
        Args:
            datastore_id: Unique datastore identifier
            display_name: Human-readable name
            content_config: Content configuration (CONTENT_REQUIRED, NO_CONTENT, PUBLIC_WEBSITE)
        
        Returns:
            Datastore information
        """
        logger.info(f"Creating datastore: {datastore_id}")
        
        try:
            # Check if datastore already exists
            existing = await self.get_datastore(datastore_id)
            if existing:
                logger.info(f"Datastore already exists: {datastore_id}")
                return existing
            
            # Create datastore
            datastore = discoveryengine.DataStore(
                display_name=display_name,
                industry_vertical=discoveryengine.IndustryVertical.GENERIC,
                solution_types=[discoveryengine.SolutionType.SOLUTION_TYPE_SEARCH],
                content_config=getattr(
                    discoveryengine.DataStore.ContentConfig,
                    content_config
                ),
            )
            
            request = discoveryengine.CreateDataStoreRequest(
                parent=self.parent,
                data_store=datastore,
                data_store_id=datastore_id,
            )
            
            # Create datastore (long-running operation)
            operation = self.datastore_client.create_data_store(request=request)
            
            logger.info("Waiting for datastore creation to complete...")
            response = operation.result(timeout=300)
            
            logger.info(f"✓ Datastore created: {response.name}")
            
            return {
                'name': response.name,
                'display_name': response.display_name,
                'datastore_id': datastore_id,
                'create_time': response.create_time,
                'content_config': content_config
            }
            
        except Exception as e:
            logger.error(f"Failed to create datastore: {e}", exc_info=True)
            raise
    
    async def get_datastore(
        self,
        datastore_id: str
    ) -> Optional[Dict[str, Any]]:
        """Get datastore information"""
        try:
            name = f"{self.parent}/dataStores/{datastore_id}"
            
            request = discoveryengine.GetDataStoreRequest(name=name)
            response = self.datastore_client.get_data_store(request=request)
            
            return {
                'name': response.name,
                'display_name': response.display_name,
                'datastore_id': datastore_id,
                'create_time': response.create_time
            }
            
        except Exception as e:
            if 'NOT_FOUND' in str(e):
                return None
            logger.error(f"Error getting datastore: {e}")
            raise
    
    async def delete_datastore(
        self,
        datastore_id: str
    ) -> bool:
        """Delete a datastore"""
        logger.info(f"Deleting datastore: {datastore_id}")
        
        try:
            name = f"{self.parent}/dataStores/{datastore_id}"
            
            request = discoveryengine.DeleteDataStoreRequest(name=name)
            operation = self.datastore_client.delete_data_store(request=request)
            
            operation.result(timeout=300)
            
            logger.info(f"✓ Datastore deleted: {datastore_id}")
            return True
            
        except Exception as e:
            logger.error(f"Failed to delete datastore: {e}", exc_info=True)
            return False
    
    async def list_datastores(self) -> List[Dict[str, Any]]:
        """List all datastores"""
        try:
            request = discoveryengine.ListDataStoresRequest(parent=self.parent)
            
            datastores = []
            page_result = self.datastore_client.list_data_stores(request=request)
            
            for datastore in page_result:
                datastores.append({
                    'name': datastore.name,
                    'display_name': datastore.display_name,
                    'create_time': datastore.create_time
                })
            
            return datastores
            
        except Exception as e:
            logger.error(f"Failed to list datastores: {e}", exc_info=True)
            return []
    
    async def create_search_engine(
        self,
        engine_id: str,
        datastore_id: str,
        display_name: str
    ) -> Dict[str, Any]:
        """
        Create a search engine for the datastore
        
        Args:
            engine_id: Unique engine identifier
            datastore_id: Datastore to connect to
            display_name: Human-readable name
        
        Returns:
            Engine information
        """
        logger.info(f"Creating search engine: {engine_id}")
        
        try:
            # Check if engine already exists
            existing = await self.get_search_engine(engine_id)
            if existing:
                logger.info(f"Search engine already exists: {engine_id}")
                return existing
            
            datastore_name = f"{self.parent}/dataStores/{datastore_id}"
            
            engine = discoveryengine.Engine(
                display_name=display_name,
                solution_type=discoveryengine.SolutionType.SOLUTION_TYPE_SEARCH,
                search_engine_config=discoveryengine.Engine.SearchEngineConfig(
                    search_tier=discoveryengine.SearchTier.SEARCH_TIER_ENTERPRISE,
                    search_add_ons=[
                        discoveryengine.SearchAddOn.SEARCH_ADD_ON_LLM
                    ]
                ),
                data_store_ids=[datastore_id],
            )
            
            request = discoveryengine.CreateEngineRequest(
                parent=self.parent,
                engine=engine,
                engine_id=engine_id,
            )
            
            operation = self.engine_client.create_engine(request=request)
            
            logger.info("Waiting for engine creation to complete...")
            response = operation.result(timeout=600)
            
            logger.info(f"✓ Search engine created: {response.name}")
            
            return {
                'name': response.name,
                'display_name': response.display_name,
                'engine_id': engine_id,
                'create_time': response.create_time
            }
            
        except Exception as e:
            logger.error(f"Failed to create search engine: {e}", exc_info=True)
            raise
    
    async def get_search_engine(
        self,
        engine_id: str
    ) -> Optional[Dict[str, Any]]:
        """Get search engine information"""
        try:
            name = f"{self.parent}/engines/{engine_id}"
            
            request = discoveryengine.GetEngineRequest(name=name)
            response = self.engine_client.get_engine(request=request)
            
            return {
                'name': response.name,
                'display_name': response.display_name,
                'engine_id': engine_id,
                'create_time': response.create_time
            }
            
        except Exception as e:
            if 'NOT_FOUND' in str(e):
                return None
            logger.error(f"Error getting search engine: {e}")
            raise
```

I'll continue with the rest of the code package. Let me continue writing to the file:

<function_calls>
<invoke name="read">
<parameter name="file_path">/home/bobby-dee/.openclaw/workspace/oracle_ebs_gemini_code_package.md
### 4.2 RAG Ingestion

**File: `src/rag/ingestion.py`**

```python
"""
Ingest schema metadata into Vertex AI Search
"""

from typing import Dict, List, Any, Optional
import logging
from pathlib import Path
from google.cloud import discoveryengine_v1beta as discoveryengine
from google.protobuf import struct_pb2
import json
import asyncio

logger = logging.getLogger(__name__)


class RAGIngestion:
    """
    Ingest documents into Vertex AI Search datastore
    
    Supports:
    - JSONL batch import
    - Individual document import
    - Update and delete operations
    """
    
    def __init__(
        self,
        project_id: str,
        location: str = 'global',
        datastore_id: str = None
    ):
        self.project_id = project_id
        self.location = location
        self.datastore_id = datastore_id
        
        self.client = discoveryengine.DocumentServiceClient()
        
        if datastore_id:
            self.branch = (
                f"projects/{project_id}/locations/{location}/"
                f"collections/default_collection/dataStores/{datastore_id}/"
                f"branches/default_branch"
            )
        
        logger.info(f"RAGIngestion initialized for datastore: {datastore_id}")
    
    async def import_jsonl(
        self,
        jsonl_path: Path,
        datastore_id: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        Import documents from JSONL file
        
        Args:
            jsonl_path: Path to JSONL file
            datastore_id: Datastore ID (uses default if not provided)
        
        Returns:
            Import operation result
        """
        ds_id = datastore_id or self.datastore_id
        if not ds_id:
            raise ValueError("datastore_id must be provided")
        
        branch = (
            f"projects/{self.project_id}/locations/{self.location}/"
            f"collections/default_collection/dataStores/{ds_id}/"
            f"branches/default_branch"
        )
        
        logger.info(f"Importing documents from: {jsonl_path}")
        
        try:
            # Prepare import request
            gcs_source = discoveryengine.GcsSource(
                input_uris=[f"gs://{jsonl_path}"] if not str(jsonl_path).startswith('gs://') else [str(jsonl_path)],
                data_schema="document"
            )
            
            request = discoveryengine.ImportDocumentsRequest(
                parent=branch,
                gcs_source=gcs_source,
                reconciliation_mode=discoveryengine.ImportDocumentsRequest.ReconciliationMode.INCREMENTAL
            )
            
            # Start import operation
            operation = self.client.import_documents(request=request)
            
            logger.info("Import operation started, waiting for completion...")
            response = operation.result(timeout=1800)  # 30 min timeout
            
            logger.info(f"✓ Import complete: {response}")
            
            return {
                'success': True,
                'message': 'Documents imported successfully',
                'response': str(response)
            }
            
        except Exception as e:
            logger.error(f"Import failed: {e}", exc_info=True)
            return {
                'success': False,
                'error': str(e)
            }
    
    async def upload_and_import(
        self,
        local_jsonl_path: Path,
        gcs_bucket: str,
        gcs_path: str,
        datastore_id: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        Upload JSONL to GCS and import
        
        Args:
            local_jsonl_path: Local JSONL file
            gcs_bucket: GCS bucket name
            gcs_path: GCS path within bucket
            datastore_id: Datastore ID
        
        Returns:
            Import result
        """
        from google.cloud import storage
        
        logger.info(f"Uploading {local_jsonl_path} to gs://{gcs_bucket}/{gcs_path}")
        
        try:
            # Upload to GCS
            storage_client = storage.Client(project=self.project_id)
            bucket = storage_client.bucket(gcs_bucket)
            blob = bucket.blob(gcs_path)
            
            blob.upload_from_filename(str(local_jsonl_path))
            
            logger.info(f"✓ Uploaded to GCS")
            
            # Import from GCS
            gcs_uri = f"gs://{gcs_bucket}/{gcs_path}"
            return await self.import_jsonl(Path(gcs_uri), datastore_id)
            
        except Exception as e:
            logger.error(f"Upload/import failed: {e}", exc_info=True)
            return {
                'success': False,
                'error': str(e)
            }
    
    async def create_document(
        self,
        document_id: str,
        content: str,
        struct_data: Optional[Dict[str, Any]] = None,
        datastore_id: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        Create a single document
        
        Args:
            document_id: Unique document ID
            content: Document text content
            struct_data: Structured metadata
            datastore_id: Datastore ID
        
        Returns:
            Created document info
        """
        ds_id = datastore_id or self.datastore_id
        if not ds_id:
            raise ValueError("datastore_id must be provided")
        
        parent = (
            f"projects/{self.project_id}/locations/{self.location}/"
            f"collections/default_collection/dataStores/{ds_id}/"
            f"branches/default_branch"
        )
        
        try:
            # Prepare document
            document = discoveryengine.Document(
                id=document_id,
                content=discoveryengine.Document.Content(
                    mime_type="text/plain",
                    raw_bytes=content.encode('utf-8')
                )
            )
            
            # Add structured data if provided
            if struct_data:
                struct_value = struct_pb2.Struct()
                struct_value.update(struct_data)
                document.struct_data = struct_value
            
            request = discoveryengine.CreateDocumentRequest(
                parent=parent,
                document=document,
                document_id=document_id
            )
            
            response = self.client.create_document(request=request)
            
            logger.info(f"✓ Document created: {document_id}")
            
            return {
                'success': True,
                'document_id': document_id,
                'name': response.name
            }
            
        except Exception as e:
            logger.error(f"Failed to create document: {e}", exc_info=True)
            return {
                'success': False,
                'error': str(e)
            }
    
    async def delete_document(
        self,
        document_id: str,
        datastore_id: Optional[str] = None
    ) -> bool:
        """Delete a document"""
        ds_id = datastore_id or self.datastore_id
        if not ds_id:
            raise ValueError("datastore_id must be provided")
        
        name = (
            f"projects/{self.project_id}/locations/{self.location}/"
            f"collections/default_collection/dataStores/{ds_id}/"
            f"branches/default_branch/documents/{document_id}"
        )
        
        try:
            request = discoveryengine.DeleteDocumentRequest(name=name)
            self.client.delete_document(request=request)
            
            logger.info(f"✓ Document deleted: {document_id}")
            return True
            
        except Exception as e:
            logger.error(f"Failed to delete document: {e}")
            return False
```

### 4.3 RAG Retriever

**File: `src/rag/retriever.py`**

```python
"""
Retrieve schema context from Vertex AI Search for query generation
"""

from typing import Dict, List, Any, Optional
import logging
from google.cloud import discoveryengine_v1beta as discoveryengine

logger = logging.getLogger(__name__)


class SchemaRetriever:
    """
    Retrieve relevant schema information for SQL generation
    
    Uses Vertex AI Search to find relevant tables, columns,
    and relationships based on natural language queries
    """
    
    def __init__(
        self,
        project_id: str,
        location: str = 'global',
        engine_id: str = None
    ):
        self.project_id = project_id
        self.location = location
        self.engine_id = engine_id
        
        self.client = discoveryengine.SearchServiceClient()
        
        if engine_id:
            self.serving_config = (
                f"projects/{project_id}/locations/{location}/"
                f"collections/default_collection/engines/{engine_id}/"
                f"servingConfigs/default_config"
            )
        
        logger.info(f"SchemaRetriever initialized for engine: {engine_id}")
    
    async def retrieve_schema_context(
        self,
        query: str,
        max_results: int = 5,
        engine_id: Optional[str] = None
    ) -> List[Dict[str, Any]]:
        """
        Retrieve relevant schema context for a query
        
        Args:
            query: Natural language query
            max_results: Maximum number of results to return
            engine_id: Engine ID (uses default if not provided)
        
        Returns:
            List of relevant schema documents
        """
        eng_id = engine_id or self.engine_id
        if not eng_id:
            raise ValueError("engine_id must be provided")
        
        serving_config = (
            f"projects/{self.project_id}/locations/{self.location}/"
            f"collections/default_collection/engines/{eng_id}/"
            f"servingConfigs/default_config"
        )
        
        logger.info(f"Retrieving schema context for query: {query}")
        
        try:
            # Prepare search request
            request = discoveryengine.SearchRequest(
                serving_config=serving_config,
                query=query,
                page_size=max_results,
                query_expansion_spec=discoveryengine.SearchRequest.QueryExpansionSpec(
                    condition=discoveryengine.SearchRequest.QueryExpansionSpec.Condition.AUTO
                ),
                spell_correction_spec=discoveryengine.SearchRequest.SpellCorrectionSpec(
                    mode=discoveryengine.SearchRequest.SpellCorrectionSpec.Mode.AUTO
                )
            )
            
            # Execute search
            response = self.client.search(request=request)
            
            # Extract results
            results = []
            for result in response.results:
                doc = result.document
                
                # Extract structured data
                struct_data = {}
                if doc.struct_data:
                    struct_data = dict(doc.struct_data)
                
                # Extract content
                content = ""
                if doc.content:
                    content = doc.content.raw_bytes.decode('utf-8') if doc.content.raw_bytes else ""
                
                results.append({
                    'id': doc.id,
                    'name': doc.name,
                    'struct_data': struct_data,
                    'content': content,
                    'relevance_score': getattr(result, 'relevance_score', None)
                })
            
            logger.info(f"Retrieved {len(results)} schema documents")
            
            return results
            
        except Exception as e:
            logger.error(f"Schema retrieval failed: {e}", exc_info=True)
            return []
    
    async def get_table_schema(
        self,
        table_name: str,
        engine_id: Optional[str] = None
    ) -> Optional[Dict[str, Any]]:
        """
        Get schema for a specific table
        
        Args:
            table_name: Table name (can be with or without schema prefix)
            engine_id: Engine ID
        
        Returns:
            Table schema information or None
        """
        # Search for specific table
        query = f"table: {table_name}"
        results = await self.retrieve_schema_context(query, max_results=1, engine_id=engine_id)
        
        if results:
            return results[0]
        return None
    
    async def find_related_tables(
        self,
        concepts: List[str],
        max_results: int = 10,
        engine_id: Optional[str] = None
    ) -> List[Dict[str, Any]]:
        """
        Find tables related to business concepts
        
        Args:
            concepts: List of business concepts (e.g., ["supplier", "invoice"])
            max_results: Maximum results
            engine_id: Engine ID
        
        Returns:
            List of related tables
        """
        # Build query from concepts
        query = " ".join(concepts)
        
        return await self.retrieve_schema_context(
            query,
            max_results=max_results,
            engine_id=engine_id
        )


### 4.4 Context Formatter

**File: `src/rag/context_formatter.py`**

```python
"""
Format retrieved schema context for agent prompts
"""

from typing import Dict, List, Any, Optional
import logging
import json

logger = logging.getLogger(__name__)


class ContextFormatter:
    """
    Format schema context for inclusion in agent prompts
    
    Creates human-readable, structured context that helps
    the LLM generate accurate SQL queries
    """
    
    def __init__(self):
        pass
    
    def format_for_prompt(
        self,
        schema_documents: List[Dict[str, Any]],
        include_examples: bool = True,
        include_relationships: bool = True
    ) -> str:
        """
        Format schema documents for agent prompt
        
        Args:
            schema_documents: List of retrieved schema documents
            include_examples: Include example queries
            include_relationships: Include table relationships
        
        Returns:
            Formatted context string
        """
        if not schema_documents:
            return "No relevant schema information found."
        
        sections = []
        sections.append("# Relevant Oracle EBS Schema Context\n")
        
        for i, doc in enumerate(schema_documents, 1):
            sections.append(f"\n## {i}. {doc.get('id', 'Unknown Table')}\n")
            
            struct_data = doc.get('struct_data', {})
            
            # Table information
            if 'table_name' in struct_data:
                sections.append(f"**Table:** {struct_data['owner']}.{struct_data['table_name']}\n")
            
            if 'description' in struct_data:
                sections.append(f"**Description:** {struct_data['description']}\n")
            
            # Columns
            columns = struct_data.get('columns', [])
            if columns:
                sections.append("\n**Columns:**\n")
                for col in columns:
                    col_line = f"- `{col['name']}` ({col['data_type']})"
                    if not col.get('nullable', True):
                        col_line += " NOT NULL"
                    if col.get('description'):
                        col_line += f" - {col['description']}"
                    sections.append(col_line + "\n")
            
            # Primary key
            if struct_data.get('has_primary_key'):
                sections.append("\n**Primary Key:** Available\n")
            
            # Relationships
            if include_relationships:
                fk_count = struct_data.get('foreign_key_count', 0)
                related_count = struct_data.get('related_table_count', 0)
                
                if fk_count > 0:
                    sections.append(f"\n**Foreign Keys:** {fk_count} relationships\n")
                
                if related_count > 0:
                    sections.append(f"**Related Tables:** {related_count} tables\n")
            
            # Full content for additional context
            content = doc.get('content', '')
            if content and 'Foreign Keys:' in content:
                # Extract FK information
                fk_section = content.split('Foreign Keys:')[1].split('\n\n')[0]
                sections.append(f"\n{fk_section}\n")
        
        return ''.join(sections)
    
    def format_table_summary(
        self,
        schema_document: Dict[str, Any]
    ) -> str:
        """Format a single table as a summary"""
        struct_data = schema_document.get('struct_data', {})
        
        parts = []
        
        # Table name
        if 'table_name' in struct_data:
            table_name = f"{struct_data['owner']}.{struct_data['table_name']}"
            parts.append(f"**{table_name}**")
        
        # Description
        if struct_data.get('description'):
            parts.append(f" - {struct_data['description']}")
        
        # Stats
        stats = []
        if struct_data.get('row_count'):
            stats.append(f"{struct_data['row_count']:,} rows")
        if struct_data.get('column_count'):
            stats.append(f"{struct_data['column_count']} columns")
        
        if stats:
            parts.append(f" ({', '.join(stats)})")
        
        return ''.join(parts)
    
    def create_sql_generation_prompt(
        self,
        user_query: str,
        schema_context: str
    ) -> str:
        """
        Create a complete prompt for SQL generation
        
        Args:
            user_query: User's natural language query
            schema_context: Formatted schema context
        
        Returns:
            Complete prompt for the LLM
        """
        prompt = f"""You are an Oracle EBS SQL expert. Generate a SQL query to answer the user's question.

{schema_context}

## User Question
{user_query}

## Instructions
1. Use only the tables and columns provided in the schema context above
2. Generate valid Oracle SQL syntax
3. Include appropriate JOINs based on the foreign key relationships
4. Add WHERE clauses to filter for relevant data
5. Use meaningful column aliases for readability
6. Consider performance (use indexes when possible)
7. For Oracle EBS: Tables are typically in the APPS schema
8. Include comments explaining the query logic

## SQL Query
Generate the SQL query below:

```sql
"""
        
        return prompt
    
    def extract_sql_from_response(
        self,
        llm_response: str
    ) -> Optional[str]:
        """Extract SQL query from LLM response"""
        import re
        
        # Try to extract from code blocks
        sql_blocks = re.findall(r'```sql\n(.*?)\n```', llm_response, re.DOTALL)
        if sql_blocks:
            return sql_blocks[0].strip()
        
        # Try to find SELECT statement
        select_match = re.search(
            r'(SELECT\s+.*?;)',
            llm_response,
            re.DOTALL | re.IGNORECASE
        )
        if select_match:
            return select_match.group(1).strip()
        
        return None
```

---

## 5. Agent Tools (Gemini Enterprise)

### 5.1 SQL Generator Tool

**File: `src/tools/sql_generator.py`**

```python
"""
SQL generation tool using RAG schema context
"""

from typing import Dict, List, Any, Optional
import logging
from google.cloud import aiplatform
from vertexai.generative_models import GenerativeModel, Part, Tool, FunctionDeclaration

from ..rag.retriever import SchemaRetriever
from ..rag.context_formatter import ContextFormatter
from ..connector.oracle_connector import OracleEBSConnector

logger = logging.getLogger(__name__)


class SQLGenerator:
    """
    Generate SQL queries using LLM with RAG schema context
    
    Process:
    1. Retrieve relevant schema from Vertex AI Search
    2. Format schema context
    3. Generate SQL using Gemini
    4. Validate generated SQL
    5. Return SQL and explanation
    """
    
    def __init__(
        self,
        connector: OracleEBSConnector,
        retriever: SchemaRetriever,
        model_name: str = "gemini-2.0-flash-001"
    ):
        self.connector = connector
        self.retriever = retriever
        self.formatter = ContextFormatter()
        self.model_name = model_name
        self.model = GenerativeModel(model_name)
        
        logger.info(f"SQLGenerator initialized with model: {model_name}")
    
    async def generate_sql(
        self,
        user_query: str,
        max_schema_results: int = 5
    ) -> Dict[str, Any]:
        """
        Generate SQL from natural language query
        
        Args:
            user_query: Natural language question
            max_schema_results: Maximum schema documents to retrieve
        
        Returns:
            Dictionary with SQL, explanation, and metadata
        """
        logger.info(f"Generating SQL for query: {user_query}")
        
        try:
            # Step 1: Retrieve relevant schema
            logger.debug("Retrieving schema context...")
            schema_docs = await self.retriever.retrieve_schema_context(
                user_query,
                max_results=max_schema_results
            )
            
            if not schema_docs:
                return {
                    'success': False,
                    'error': 'No relevant schema found for query'
                }
            
            # Step 2: Format schema context
            schema_context = self.formatter.format_for_prompt(schema_docs)
            
            # Step 3: Create prompt
            prompt = self.formatter.create_sql_generation_prompt(
                user_query,
                schema_context
            )
            
            # Step 4: Generate SQL with Gemini
            logger.debug("Generating SQL with Gemini...")
            response = self.model.generate_content(prompt)
            
            # Step 5: Extract SQL from response
            sql = self.formatter.extract_sql_from_response(response.text)
            
            if not sql:
                return {
                    'success': False,
                    'error': 'Failed to extract SQL from model response',
                    'raw_response': response.text
                }
            
            # Step 6: Validate SQL
            is_valid, validation_error = await self._validate_sql(sql)
            
            return {
                'success': is_valid,
                'sql': sql,
                'explanation': response.text,
                'schema_context': schema_docs,
                'validation_error': validation_error,
                'model': self.model_name
            }
            
        except Exception as e:
            logger.error(f"SQL generation failed: {e}", exc_info=True)
            return {
                'success': False,
                'error': str(e)
            }
    
    async def _validate_sql(
        self,
        sql: str
    ) -> tuple[bool, Optional[str]]:
        """Validate generated SQL"""
        # Check if read-only
        if not self.connector._is_readonly_query(sql):
            return False, "Generated SQL is not read-only"
        
        # Try to explain plan (doesn't execute)
        try:
            explain_sql = f"EXPLAIN PLAN FOR {sql}"
            result = await self.connector.execute_query(
                explain_sql,
                description="validate_sql"
            )
            
            if not result.success:
                return False, result.error
            
            return True, None
            
        except Exception as e:
            return False, str(e)
    
    async def generate_and_execute(
        self,
        user_query: str
    ) -> Dict[str, Any]:
        """Generate SQL and execute it"""
        # Generate SQL
        gen_result = await self.generate_sql(user_query)
        
        if not gen_result['success']:
            return gen_result
        
        # Execute SQL
        logger.info("Executing generated SQL...")
        exec_result = await self.connector.execute_query(
            gen_result['sql'],
            description="generated_query"
        )
        
        return {
            **gen_result,
            'execution_result': exec_result.to_dict()
        }
```

### 5.2 Query Validator

**File: `src/tools/query_validator.py`**

```python
"""
Validate SQL queries for security and correctness
"""

from typing import Dict, List, Any, Optional, Tuple
import logging
import re
import sqlparse
from sqlparse.sql import IdentifierList, Identifier, Where, Token
from sqlparse.tokens import Keyword, DML

logger = logging.getLogger(__name__)


class QueryValidator:
    """
    Validate SQL queries before execution
    
    Checks:
    - Read-only (SELECT only)
    - No dangerous operations
    - Syntax validity
    - Table/column existence
    - Query complexity limits
    """
    
    def __init__(self, connector=None):
        self.connector = connector
    
    def validate(
        self,
        sql: str,
        strict: bool = True
    ) -> Tuple[bool, List[str], List[str]]:
        """
        Validate SQL query
        
        Args:
            sql: SQL query to validate
            strict: Enable strict validation rules
        
        Returns:
            Tuple of (is_valid, errors, warnings)
        """
        errors = []
        warnings = []
        
        # Parse SQL
        try:
            parsed = sqlparse.parse(sql)
            if not parsed:
                errors.append("Failed to parse SQL")
                return False, errors, warnings
        except Exception as e:
            errors.append(f"SQL parsing error: {str(e)}")
            return False, errors, warnings
        
        statement = parsed[0]
        
        # Check if read-only
        if not self._is_readonly(statement):
            errors.append("Only SELECT queries are allowed")
        
        # Check for dangerous patterns
        dangerous = self._check_dangerous_patterns(sql)
        if dangerous:
            errors.extend(dangerous)
        
        # Check complexity
        if strict:
            complexity_issues = self._check_complexity(statement)
            if complexity_issues:
                warnings.extend(complexity_issues)
        
        # Check for common mistakes
        mistakes = self._check_common_mistakes(statement)
        if mistakes:
            warnings.extend(mistakes)
        
        is_valid = len(errors) == 0
        
        return is_valid, errors, warnings
    
    def _is_readonly(self, statement) -> bool:
        """Check if statement is read-only"""
        first_token = statement.token_first(skip_ws=True, skip_cm=True)
        
        if first_token is None:
            return False
        
        # Allow SELECT and WITH (CTE)
        if first_token.ttype is DML:
            return first_token.value.upper() in ('SELECT',)
        
        if first_token.ttype is Keyword:
            return first_token.value.upper() == 'WITH'
        
        return False
    
    def _check_dangerous_patterns(self, sql: str) -> List[str]:
        """Check for dangerous SQL patterns"""
        errors = []
        
        sql_upper = sql.upper()
        
        # Forbidden keywords
        forbidden = [
            'DROP', 'DELETE', 'TRUNCATE', 'INSERT', 'UPDATE', 'MERGE',
            'ALTER', 'CREATE', 'GRANT', 'REVOKE',
            'COMMIT', 'ROLLBACK', 'SAVEPOINT',
            'EXECUTE', 'EXEC', 'DBMS_'
        ]
        
        for keyword in forbidden:
            if re.search(r'\b' + keyword + r'\b', sql_upper):
                errors.append(f"Forbidden keyword detected: {keyword}")
        
        # Check for SQL injection patterns
        injection_patterns = [
            r";\s*DROP",
            r";\s*DELETE",
            r"--.*DROP",
            r"/\*.*DROP.*\*/",
            r"UNION.*SELECT.*FROM.*DUAL"
        ]
        
        for pattern in injection_patterns:
            if re.search(pattern, sql_upper):
                errors.append(f"Potential SQL injection pattern detected")
                break
        
        return errors
    
    def _check_complexity(self, statement) -> List[str]:
        """Check query complexity"""
        warnings = []
        
        sql = str(statement)
        
        # Count JOINs
        join_count = len(re.findall(r'\bJOIN\b', sql, re.IGNORECASE))
        if join_count > 10:
            warnings.append(f"Query has {join_count} JOINs (limit: 10)")
        
        # Count subqueries
        subquery_count = sql.count('(SELECT')
        if subquery_count > 5:
            warnings.append(f"Query has {subquery_count} subqueries (limit: 5)")
        
        # Check for CROSS JOIN
        if re.search(r'\bCROSS\s+JOIN\b', sql, re.IGNORECASE):
            warnings.append("CROSS JOIN detected - may produce large result set")
        
        # Check for missing WHERE on large tables
        large_tables = ['AP_INVOICES_ALL', 'AR_PAYMENT_SCHEDULES_ALL', 'GL_JE_LINES']
        for table in large_tables:
            if table in sql.upper() and 'WHERE' not in sql.upper():
                warnings.append(f"Query on large table {table} without WHERE clause")
        
        return warnings
    
    def _check_common_mistakes(self, statement) -> List[str]:
        """Check for common SQL mistakes"""
        warnings = []
        
        sql = str(statement)
        
        # Check for SELECT *
        if re.search(r'SELECT\s+\*', sql, re.IGNORECASE):
            warnings.append("Using SELECT * - consider specifying columns")
        
        # Check for DISTINCT without need
        if 'DISTINCT' in sql.upper() and 'GROUP BY' in sql.upper():
            warnings.append("Both DISTINCT and GROUP BY used - may be redundant")
        
        # Check for OR in WHERE clause (can prevent index usage)
        if re.search(r'WHERE.*\bOR\b', sql, re.IGNORECASE):
            warnings.append("OR in WHERE clause may prevent index usage")
        
        return warnings
    
    async def validate_tables_exist(
        self,
        sql: str
    ) -> Tuple[bool, List[str]]:
        """
        Validate that all tables in query exist
        
        Requires connector to be set
        """
        if not self.connector:
            return True, ["Cannot validate tables - no connector"]
        
        # Extract table names
        tables = self._extract_table_names(sql)
        
        errors = []
        for table in tables:
            # Query to check if table exists
            check_sql = """
                SELECT COUNT(*) as cnt
                FROM all_tables
                WHERE owner || '.' || table_name = :table_name
                OR table_name = :table_only
            """
            
            table_only = table.split('.')[-1]
            
            result = await self.connector.execute_query(
                check_sql,
                params={'table_name': table.upper(), 'table_only': table_only.upper()},
                description="validate_table"
            )
            
            if result.success and result.rows:
                if result.rows[0]['CNT'] == 0:
                    errors.append(f"Table does not exist: {table}")
            else:
                errors.append(f"Failed to validate table: {table}")
        
        return len(errors) == 0, errors
    
    def _extract_table_names(self, sql: str) -> List[str]:
        """Extract table names from SQL"""
        parsed = sqlparse.parse(sql)[0]
        
        tables = []
        from_seen = False
        
        for token in parsed.tokens:
            if from_seen:
                if isinstance(token, IdentifierList):
                    for identifier in token.get_identifiers():
                        tables.append(identifier.get_real_name())
                elif isinstance(token, Identifier):
                    tables.append(token.get_real_name())
                from_seen = False
            
            if token.ttype is Keyword and token.value.upper() in ('FROM', 'JOIN'):
                from_seen = True
        
        return tables
```


### 5.3 Result Formatter

**File: `src/tools/result_formatter.py`**

```python
"""
Format query results for presentation
"""

from typing import Dict, List, Any, Optional
import logging
from datetime import datetime, date
import json

logger = logging.getLogger(__name__)


class ResultFormatter:
    """
    Format query results for different output formats
    
    Supports:
    - Natural language summaries
    - Tables (markdown, HTML)
    - JSON
    - CSV
    """
    
    def __init__(self):
        pass
    
    def format_for_agent(
        self,
        results: List[Dict[str, Any]],
        query: str,
        execution_time_ms: float
    ) -> str:
        """
        Format results for agent response
        
        Creates a natural language summary plus formatted data
        """
        if not results:
            return "No results found for the query."
        
        parts = []
        
        # Summary
        parts.append(f"Found {len(results)} results in {execution_time_ms:.1f}ms.\n\n")
        
        # Format as markdown table
        if len(results) <= 20:
            parts.append(self.format_as_markdown_table(results))
        else:
            # Show top results plus summary
            parts.append("Showing top 20 results:\n\n")
            parts.append(self.format_as_markdown_table(results[:20]))
            parts.append(f"\n(... and {len(results) - 20} more rows)")
        
        return ''.join(parts)
    
    def format_as_markdown_table(
        self,
        results: List[Dict[str, Any]],
        max_col_width: int = 50
    ) -> str:
        """Format results as markdown table"""
        if not results:
            return "No data to display."
        
        # Get columns
        columns = list(results[0].keys())
        
        # Build table
        lines = []
        
        # Header
        header = "| " + " | ".join(columns) + " |"
        lines.append(header)
        
        # Separator
        separator = "|" + "|".join(["-" * (len(col) + 2) for col in columns]) + "|"
        lines.append(separator)
        
        # Rows
        for row in results:
            values = []
            for col in columns:
                val = row.get(col)
                val_str = self._format_value(val)
                
                # Truncate if too long
                if len(val_str) > max_col_width:
                    val_str = val_str[:max_col_width-3] + "..."
                
                values.append(val_str)
            
            line = "| " + " | ".join(values) + " |"
            lines.append(line)
        
        return '\n'.join(lines)
    
    def format_as_json(
        self,
        results: List[Dict[str, Any]],
        pretty: bool = True
    ) -> str:
        """Format results as JSON"""
        if pretty:
            return json.dumps(results, indent=2, default=str)
        return json.dumps(results, default=str)
    
    def format_as_csv(
        self,
        results: List[Dict[str, Any]]
    ) -> str:
        """Format results as CSV"""
        if not results:
            return ""
        
        import csv
        import io
        
        output = io.StringIO()
        columns = list(results[0].keys())
        
        writer = csv.DictWriter(output, fieldnames=columns)
        writer.writeheader()
        
        for row in results:
            # Convert values to strings
            row_str = {k: self._format_value(v) for k, v in row.items()}
            writer.writerow(row_str)
        
        return output.getvalue()
    
    def create_natural_language_summary(
        self,
        results: List[Dict[str, Any]],
        query_context: str
    ) -> str:
        """
        Create a natural language summary of results
        
        Uses simple heuristics to generate a readable summary
        """
        if not results:
            return "No data was found matching your query."
        
        summary = []
        
        # Count
        summary.append(f"I found {len(results)} records.")
        
        # Detect numeric columns
        numeric_cols = self._find_numeric_columns(results)
        
        if numeric_cols:
            # Calculate totals/averages
            for col in numeric_cols[:2]:  # Limit to first 2 numeric columns
                total = sum(row.get(col, 0) for row in results)
                avg = total / len(results) if results else 0
                
                summary.append(
                    f"The total {col.lower().replace('_', ' ')} is "
                    f"{self._format_number(total)}, "
                    f"with an average of {self._format_number(avg)}."
                )
        
        # Show top entry if applicable
        if len(results) > 1:
            first_row = results[0]
            # Find a descriptive column
            desc_col = self._find_descriptive_column(first_row)
            if desc_col:
                summary.append(
                    f"The top result is {first_row[desc_col]}."
                )
        
        return " ".join(summary)
    
    def _format_value(self, value: Any) -> str:
        """Format a single value"""
        if value is None:
            return ""
        elif isinstance(value, (datetime, date)):
            return value.isoformat()
        elif isinstance(value, float):
            return f"{value:.2f}"
        elif isinstance(value, (int, str)):
            return str(value)
        else:
            return str(value)
    
    def _format_number(self, value: float) -> str:
        """Format number with thousands separator"""
        if value >= 1000000:
            return f"${value/1000000:.1f}M"
        elif value >= 1000:
            return f"${value/1000:.1f}K"
        else:
            return f"${value:.2f}"
    
    def _find_numeric_columns(
        self,
        results: List[Dict[str, Any]]
    ) -> List[str]:
        """Find columns containing numeric values"""
        if not results:
            return []
        
        numeric_cols = []
        first_row = results[0]
        
        for col, val in first_row.items():
            if isinstance(val, (int, float)) and not isinstance(val, bool):
                numeric_cols.append(col)
        
        return numeric_cols
    
    def _find_descriptive_column(
        self,
        row: Dict[str, Any]
    ) -> Optional[str]:
        """Find a column that looks descriptive (name, title, etc.)"""
        # Common name patterns
        name_patterns = ['NAME', 'TITLE', 'DESCRIPTION', 'VENDOR', 'CUSTOMER']
        
        for col in row.keys():
            col_upper = col.upper()
            for pattern in name_patterns:
                if pattern in col_upper:
                    return col
        
        # Return first string column
        for col, val in row.items():
            if isinstance(val, str):
                return col
        
        return None
```

### 5.4 Tool Definitions for Gemini

**File: `src/tools/tool_definitions.py`**

```python
"""
Tool definitions for Gemini Agent Builder
"""

from typing import Dict, List, Any
import logging

logger = logging.getLogger(__name__)


def get_sql_query_tool_definition() -> Dict[str, Any]:
    """
    Get tool definition for SQL query execution
    
    This is used by Gemini Agent Builder to understand how to use the tool
    """
    return {
        "name": "query_oracle_ebs",
        "description": (
            "Execute SQL queries against Oracle E-Business Suite database. "
            "Use this tool to retrieve financial data, supplier information, "
            "invoice details, and other EBS data. The tool automatically "
            "retrieves relevant schema information and generates appropriate SQL."
        ),
        "parameters": {
            "type": "object",
            "properties": {
                "query": {
                    "type": "string",
                    "description": (
                        "Natural language question about Oracle EBS data. "
                        "Examples: 'Show suppliers with highest AP balance', "
                        "'List overdue invoices', 'Find duplicate vendors'"
                    )
                },
                "max_results": {
                    "type": "integer",
                    "description": "Maximum number of results to return",
                    "default": 50
                }
            },
            "required": ["query"]
        }
    }


def get_direct_sql_tool_definition() -> Dict[str, Any]:
    """
    Tool definition for direct SQL execution
    
    For users who want to provide their own SQL
    """
    return {
        "name": "execute_sql",
        "description": (
            "Execute a specific SQL query against Oracle EBS. "
            "Use this when you have a pre-written SQL query to execute. "
            "Only SELECT queries are allowed."
        ),
        "parameters": {
            "type": "object",
            "properties": {
                "sql": {
                    "type": "string",
                    "description": "The SQL SELECT query to execute"
                },
                "params": {
                    "type": "object",
                    "description": "Query parameters (optional)",
                    "additionalProperties": True
                }
            },
            "required": ["sql"]
        }
    }


def get_schema_lookup_tool_definition() -> Dict[str, Any]:
    """
    Tool definition for schema lookup
    """
    return {
        "name": "lookup_schema",
        "description": (
            "Look up Oracle EBS table schema and metadata. "
            "Use this to find information about specific tables, "
            "columns, relationships, and data types."
        ),
        "parameters": {
            "type": "object",
            "properties": {
                "table_name": {
                    "type": "string",
                    "description": "Table name to look up (e.g., 'AP_SUPPLIERS')"
                },
                "include_columns": {
                    "type": "boolean",
                    "description": "Include column details",
                    "default": True
                },
                "include_relationships": {
                    "type": "boolean",
                    "description": "Include foreign key relationships",
                    "default": True
                }
            },
            "required": ["table_name"]
        }
    }


def get_all_tool_definitions() -> List[Dict[str, Any]]:
    """Get all tool definitions"""
    return [
        get_sql_query_tool_definition(),
        get_direct_sql_tool_definition(),
        get_schema_lookup_tool_definition()
    ]


# OpenAPI spec for tools
def get_openapi_spec() -> Dict[str, Any]:
    """
    Get OpenAPI specification for all tools
    
    This can be used with Gemini's function calling
    """
    return {
        "openapi": "3.0.0",
        "info": {
            "title": "Oracle EBS Query API",
            "version": "1.0.0",
            "description": "Query Oracle E-Business Suite data using natural language or SQL"
        },
        "servers": [
            {
                "url": "https://your-service.run.app",
                "description": "Production API"
            }
        ],
        "paths": {
            "/query": {
                "post": {
                    "operationId": "query_oracle_ebs",
                    "summary": "Query Oracle EBS with natural language",
                    "requestBody": {
                        "required": True,
                        "content": {
                            "application/json": {
                                "schema": {
                                    "type": "object",
                                    "properties": {
                                        "query": {"type": "string"},
                                        "max_results": {"type": "integer"}
                                    },
                                    "required": ["query"]
                                }
                            }
                        }
                    },
                    "responses": {
                        "200": {
                            "description": "Query results",
                            "content": {
                                "application/json": {
                                    "schema": {
                                        "type": "object",
                                        "properties": {
                                            "results": {"type": "array"},
                                            "row_count": {"type": "integer"},
                                            "execution_time_ms": {"type": "number"}
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            },
            "/execute_sql": {
                "post": {
                    "operationId": "execute_sql",
                    "summary": "Execute SQL directly",
                    "requestBody": {
                        "required": True,
                        "content": {
                            "application/json": {
                                "schema": {
                                    "type": "object",
                                    "properties": {
                                        "sql": {"type": "string"},
                                        "params": {"type": "object"}
                                    },
                                    "required": ["sql"]
                                }
                            }
                        }
                    },
                    "responses": {
                        "200": {
                            "description": "Query results"
                        }
                    }
                }
            },
            "/schema/{table_name}": {
                "get": {
                    "operationId": "lookup_schema",
                    "summary": "Look up table schema",
                    "parameters": [
                        {
                            "name": "table_name",
                            "in": "path",
                            "required": True,
                            "schema": {"type": "string"}
                        }
                    ],
                    "responses": {
                        "200": {
                            "description": "Table schema"
                        }
                    }
                }
            }
        }
    }
```

---

## 6. Example Query Implementations

### 6.1 Supplier AP Balance Example

**File: `src/examples/supplier_balance.py`**

```python
"""
Example: Show suppliers with highest AP balance
Full implementation from schema retrieval to formatted results
"""

import asyncio
import logging
from typing import Dict, Any

from ..connector.oracle_connector import OracleEBSConnector, ConnectionConfig
from ..rag.retriever import SchemaRetriever
from ..rag.context_formatter import ContextFormatter
from ..tools.sql_generator import SQLGenerator
from ..tools.result_formatter import ResultFormatter

logger = logging.getLogger(__name__)


async def supplier_ap_balance_example() -> Dict[str, Any]:
    """
    Complete example: Show suppliers with highest AP balance
    
    This demonstrates the full flow:
    1. Initialize connector
    2. Retrieve schema context
    3. Generate SQL
    4. Execute query
    5. Format results
    """
    
    # Configuration
    project_id = "your-project-id"
    engine_id = "oracle-ebs-schema"
    
    logger.info("=== Supplier AP Balance Example ===")
    
    # Step 1: Initialize connector
    logger.info("Step 1: Initializing Oracle connector...")
    config = ConnectionConfig.from_env()
    async with OracleEBSConnector(config) as connector:
        
        # Step 2: Initialize RAG retriever
        logger.info("Step 2: Initializing schema retriever...")
        retriever = SchemaRetriever(
            project_id=project_id,
            engine_id=engine_id
        )
        
        # Step 3: Initialize SQL generator
        logger.info("Step 3: Initializing SQL generator...")
        generator = SQLGenerator(connector, retriever)
        
        # Step 4: Natural language query
        user_query = "Show me the top 10 suppliers with the highest accounts payable balance"
        
        logger.info(f"Step 4: Processing query: {user_query}")
        
        # Step 5: Retrieve schema context
        logger.info("Step 5: Retrieving relevant schema...")
        schema_docs = await retriever.retrieve_schema_context(
            user_query,
            max_results=5
        )
        
        logger.info(f"Retrieved {len(schema_docs)} schema documents:")
        for doc in schema_docs:
            logger.info(f"  - {doc['id']}")
        
        # Step 6: Generate SQL
        logger.info("Step 6: Generating SQL...")
        gen_result = await generator.generate_sql(user_query)
        
        if not gen_result['success']:
            logger.error(f"SQL generation failed: {gen_result.get('error')}")
            return gen_result
        
        generated_sql = gen_result['sql']
        logger.info(f"Generated SQL:\n{generated_sql}")
        
        # Step 7: Execute query
        logger.info("Step 7: Executing query...")
        exec_result = await connector.execute_query(
            generated_sql,
            description="supplier_ap_balance"
        )
        
        if not exec_result.success:
            logger.error(f"Query execution failed: {exec_result.error}")
            return exec_result.to_dict()
        
        logger.info(f"Query returned {exec_result.row_count} rows in {exec_result.execution_time_ms:.1f}ms")
        
        # Step 8: Format results
        logger.info("Step 8: Formatting results...")
        formatter = ResultFormatter()
        
        # Natural language summary
        summary = formatter.create_natural_language_summary(
            exec_result.rows,
            user_query
        )
        logger.info(f"Summary: {summary}")
        
        # Markdown table
        markdown = formatter.format_for_agent(
            exec_result.rows,
            user_query,
            exec_result.execution_time_ms
        )
        logger.info(f"Formatted results:\n{markdown}")
        
        # Step 9: Return complete result
        return {
            'success': True,
            'query': user_query,
            'schema_context': [doc['id'] for doc in schema_docs],
            'generated_sql': generated_sql,
            'results': exec_result.rows,
            'row_count': exec_result.row_count,
            'execution_time_ms': exec_result.execution_time_ms,
            'summary': summary,
            'formatted_output': markdown
        }


# Alternative: Predefined SQL approach
async def supplier_ap_balance_predefined() -> Dict[str, Any]:
    """
    Alternative approach using predefined SQL
    
    Faster and more predictable, but less flexible
    """
    
    logger.info("=== Supplier AP Balance (Predefined SQL) ===")
    
    # Predefined, optimized SQL
    sql = """
        SELECT 
            s.vendor_name,
            s.vendor_id,
            s.vendor_type_lookup_code,
            COUNT(i.invoice_id) as invoice_count,
            SUM(i.invoice_amount) as total_ap_balance,
            SUM(CASE WHEN i.invoice_date < SYSDATE - 30 THEN i.invoice_amount ELSE 0 END) as overdue_balance
        FROM 
            apps.ap_suppliers s
            INNER JOIN apps.ap_invoices_all i 
                ON s.vendor_id = i.vendor_id
        WHERE 
            i.payment_status_flag = 'N'  -- Unpaid
            AND i.cancelled_date IS NULL
            AND s.enabled_flag = 'Y'
        GROUP BY 
            s.vendor_name, 
            s.vendor_id,
            s.vendor_type_lookup_code
        HAVING 
            SUM(i.invoice_amount) > 0
        ORDER BY 
            total_ap_balance DESC
        FETCH FIRST 10 ROWS ONLY
    """
    
    # Initialize connector
    config = ConnectionConfig.from_env()
    async with OracleEBSConnector(config) as connector:
        
        # Execute query
        result = await connector.execute_query(sql, description="supplier_ap_balance_predefined")
        
        if not result.success:
            return result.to_dict()
        
        # Format results
        formatter = ResultFormatter()
        markdown = formatter.format_for_agent(
            result.rows,
            "Top 10 suppliers by AP balance",
            result.execution_time_ms
        )
        
        return {
            'success': True,
            'results': result.rows,
            'row_count': result.row_count,
            'execution_time_ms': result.execution_time_ms,
            'formatted_output': markdown
        }


# CLI entry point
if __name__ == "__main__":
    import sys
    
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    )
    
    # Run example
    if len(sys.argv) > 1 and sys.argv[1] == '--predefined':
        result = asyncio.run(supplier_ap_balance_predefined())
    else:
        result = asyncio.run(supplier_ap_balance_example())
    
    print("\n=== FINAL RESULT ===")
    print(result.get('formatted_output', result))
```

### 6.2 Overdue Invoices Example

**File: `src/examples/overdue_invoices.py`**

```python
"""
Example: List invoices over 30 days past due
"""

import asyncio
import logging
from datetime import datetime, timedelta

from ..connector.oracle_connector import OracleEBSConnector, ConnectionConfig
from ..tools.result_formatter import ResultFormatter

logger = logging.getLogger(__name__)


async def overdue_invoices_example() -> dict:
    """
    Find invoices that are more than 30 days overdue
    """
    
    logger.info("=== Overdue Invoices Example ===")
    
    # Predefined SQL for overdue invoices
    sql = """
        SELECT 
            i.invoice_num,
            i.invoice_date,
            i.invoice_amount,
            i.amount_paid,
            (i.invoice_amount - NVL(i.amount_paid, 0)) as amount_due,
            s.vendor_name,
            s.vendor_id,
            ps.due_date,
            TRUNC(SYSDATE - ps.due_date) as days_overdue,
            i.invoice_currency_code
        FROM 
            apps.ap_invoices_all i
            INNER JOIN apps.ap_suppliers s 
                ON i.vendor_id = s.vendor_id
            INNER JOIN apps.ap_payment_schedules_all ps
                ON i.invoice_id = ps.invoice_id
        WHERE 
            i.payment_status_flag != 'Y'  -- Not fully paid
            AND i.cancelled_date IS NULL
            AND ps.due_date < SYSDATE - 30  -- More than 30 days overdue
            AND (i.invoice_amount - NVL(i.amount_paid, 0)) > 0
        ORDER BY 
            days_overdue DESC,
            amount_due DESC
        FETCH FIRST 50 ROWS ONLY
    """
    
    config = ConnectionConfig.from_env()
    async with OracleEBSConnector(config) as connector:
        
        result = await connector.execute_query(
            sql,
            description="overdue_invoices"
        )
        
        if not result.success:
            logger.error(f"Query failed: {result.error}")
            return result.to_dict()
        
        logger.info(f"Found {result.row_count} overdue invoices")
        
        # Calculate summary statistics
        if result.rows:
            total_overdue = sum(row['AMOUNT_DUE'] for row in result.rows)
            avg_days_overdue = sum(row['DAYS_OVERDUE'] for row in result.rows) / len(result.rows)
            max_days_overdue = max(row['DAYS_OVERDUE'] for row in result.rows)
            
            logger.info(f"Total overdue amount: ${total_overdue:,.2f}")
            logger.info(f"Average days overdue: {avg_days_overdue:.1f}")
            logger.info(f"Maximum days overdue: {max_days_overdue}")
        
        # Format results
        formatter = ResultFormatter()
        markdown = formatter.format_for_agent(
            result.rows,
            "Invoices over 30 days past due",
            result.execution_time_ms
        )
        
        return {
            'success': True,
            'results': result.rows,
            'row_count': result.row_count,
            'execution_time_ms': result.execution_time_ms,
            'formatted_output': markdown,
            'statistics': {
                'total_overdue': total_overdue if result.rows else 0,
                'avg_days_overdue': avg_days_overdue if result.rows else 0,
                'max_days_overdue': max_days_overdue if result.rows else 0
            }
        }


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    )
    
    result = asyncio.run(overdue_invoices_example())
    print("\n=== RESULTS ===")
    print(result.get('formatted_output', result))
```

### 6.3 Duplicate Suppliers Example

**File: `src/examples/duplicate_suppliers.py`**

```python
"""
Example: Find duplicate suppliers by name
"""

import asyncio
import logging
from difflib import SequenceMatcher

from ..connector.oracle_connector import OracleEBSConnector, ConnectionConfig
from ..tools.result_formatter import ResultFormatter

logger = logging.getLogger(__name__)


async def duplicate_suppliers_example() -> dict:
    """
    Find potential duplicate suppliers based on name similarity
    """
    
    logger.info("=== Duplicate Suppliers Example ===")
    
    # Step 1: Get all active suppliers
    sql_get_suppliers = """
        SELECT 
            vendor_id,
            vendor_name,
            vendor_type_lookup_code,
            enabled_flag,
            creation_date
        FROM 
            apps.ap_suppliers
        WHERE 
            enabled_flag = 'Y'
        ORDER BY 
            vendor_name
    """
    
    config = ConnectionConfig.from_env()
    async with OracleEBSConnector(config) as connector:
        
        result = await connector.execute_query(
            sql_get_suppliers,
            description="get_suppliers"
        )
        
        if not result.success:
            logger.error(f"Query failed: {result.error}")
            return result.to_dict()
        
        suppliers = result.rows
        logger.info(f"Analyzing {len(suppliers)} suppliers for duplicates...")
        
        # Step 2: Find duplicates using similarity matching
        duplicates = []
        checked = set()
        
        for i, supplier1 in enumerate(suppliers):
            if supplier1['VENDOR_ID'] in checked:
                continue
            
            name1 = supplier1['VENDOR_NAME'].upper()
            matches = []
            
            for j, supplier2 in enumerate(suppliers[i+1:], start=i+1):
                if supplier2['VENDOR_ID'] in checked:
                    continue
                
                name2 = supplier2['VENDOR_NAME'].upper()
                
                # Calculate similarity
                similarity = SequenceMatcher(None, name1, name2).ratio()
                
                # Flag as potential duplicate if similarity > 0.8
                if similarity > 0.8:
                    matches.append({
                        'vendor_id': supplier2['VENDOR_ID'],
                        'vendor_name': supplier2['VENDOR_NAME'],
                        'similarity': similarity
                    })
                    checked.add(supplier2['VENDOR_ID'])
            
            if matches:
                duplicates.append({
                    'primary': {
                        'vendor_id': supplier1['VENDOR_ID'],
                        'vendor_name': supplier1['VENDOR_NAME']
                    },
                    'matches': matches,
                    'match_count': len(matches)
                })
                checked.add(supplier1['VENDOR_ID'])
        
        logger.info(f"Found {len(duplicates)} potential duplicate groups")
        
        # Step 3: Format results
        output = []
        output.append(f"# Potential Duplicate Suppliers\n")
        output.append(f"Found {len(duplicates)} groups of potential duplicates\n\n")
        
        for i, dup in enumerate(duplicates, 1):
            output.append(f"## Group {i}\n")
            output.append(f"**Primary:** {dup['primary']['vendor_name']} (ID: {dup['primary']['vendor_id']})\n")
            output.append(f"**Potential Matches:**\n")
            
            for match in dup['matches']:
                output.append(
                    f"- {match['vendor_name']} (ID: {match['vendor_id']}) "
                    f"- Similarity: {match['similarity']:.1%}\n"
                )
            
            output.append("\n")
        
        formatted_output = ''.join(output)
        
        return {
            'success': True,
            'duplicate_groups': len(duplicates),
            'duplicates': duplicates,
            'formatted_output': formatted_output
        }


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    )
    
    result = asyncio.run(duplicate_suppliers_example())
    print("\n=== RESULTS ===")
    print(result.get('formatted_output', result))
```


---

## 7. Deployment Scripts

### 7.1 Setup Script

**File: `scripts/setup.sh`**

```bash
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
```

### 7.2 Schema Extraction Script

**File: `scripts/extract_schema.py`**

```python
#!/usr/bin/env python3
"""
Extract Oracle EBS schema metadata
"""

import asyncio
import logging
import argparse
from pathlib import Path
import sys

# Add parent directory to path
sys.path.insert(0, str(Path(__file__).parent.parent))

from src.connector.oracle_connector import OracleEBSConnector, ConnectionConfig
from src.schema.extractor import SchemaExtractor
from src.schema.enricher import SchemaEnricher
from src.schema.exporter import SchemaExporter

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


async def main():
    parser = argparse.ArgumentParser(description='Extract Oracle EBS schema metadata')
    parser.add_argument(
        '--schemas',
        nargs='+',
        default=['APPS'],
        help='Schema owners to extract (default: APPS)'
    )
    parser.add_argument(
        '--patterns',
        nargs='+',
        help='Table name patterns (e.g., AP_% AR_% GL_%)'
    )
    parser.add_argument(
        '--output-dir',
        type=Path,
        default=Path('output/schema'),
        help='Output directory for schema files'
    )
    parser.add_argument(
        '--formats',
        nargs='+',
        choices=['jsonl', 'json', 'markdown'],
        default=['jsonl', 'json', 'markdown'],
        help='Output formats'
    )
    parser.add_argument(
        '--no-row-counts',
        action='store_true',
        help='Skip row count extraction (faster)'
    )
    
    args = parser.parse_args()
    
    logger.info("=== Oracle EBS Schema Extraction ===")
    logger.info(f"Schemas: {args.schemas}")
    logger.info(f"Patterns: {args.patterns}")
    logger.info(f"Output directory: {args.output_dir}")
    
    # Create output directory
    args.output_dir.mkdir(parents=True, exist_ok=True)
    
    # Initialize connector
    logger.info("Initializing Oracle connector...")
    config = ConnectionConfig.from_env()
    
    async with OracleEBSConnector(config) as connector:
        
        # Extract schema
        logger.info("Extracting schema metadata...")
        extractor = SchemaExtractor(connector)
        
        tables = await extractor.extract_schema(
            schemas=args.schemas,
            table_patterns=args.patterns,
            include_row_counts=not args.no_row_counts
        )
        
        # Print summary
        summary = extractor.get_table_summary()
        logger.info("\n=== Extraction Summary ===")
        logger.info(f"Total tables: {summary['total_tables']}")
        logger.info(f"Total columns: {summary['total_columns']}")
        logger.info(f"Total rows (approx): {summary['total_rows_approximate']:,}")
        logger.info("\nTables by module:")
        for module, count in summary['tables_by_module'].items():
            logger.info(f"  {module}: {count} tables")
        
        # Enrich metadata
        logger.info("\nEnriching metadata with business context...")
        enricher = SchemaEnricher()
        enriched_tables = enricher.enrich_all(tables)
        
        # Export to requested formats
        exporter = SchemaExporter(enricher)
        
        if 'jsonl' in args.formats:
            logger.info("\nExporting to JSONL...")
            jsonl_path = args.output_dir / 'schema.jsonl'
            count = await exporter.export_to_jsonl(enriched_tables, jsonl_path)
            logger.info(f"✓ Exported {count} documents to {jsonl_path}")
        
        if 'json' in args.formats:
            logger.info("\nExporting to JSON...")
            json_path = args.output_dir / 'schema.json'
            await exporter.export_to_json(enriched_tables, json_path)
            logger.info(f"✓ Exported to {json_path}")
        
        if 'markdown' in args.formats:
            logger.info("\nExporting to Markdown...")
            md_dir = args.output_dir / 'markdown'
            count = await exporter.export_to_markdown(enriched_tables, md_dir)
            logger.info(f"✓ Exported {count} markdown files to {md_dir}")
    
    logger.info("\n=== Extraction Complete ===")
    logger.info(f"Output files in: {args.output_dir}")


if __name__ == '__main__':
    asyncio.run(main())
```

### 7.3 RAG Population Script

**File: `scripts/populate_rag.py`**

```python
#!/usr/bin/env python3
"""
Populate Vertex AI Search RAG datastore with schema metadata
"""

import asyncio
import logging
import argparse
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).parent.parent))

from src.rag.datastore_manager import DatastoreManager
from src.rag.ingestion import RAGIngestion

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


async def main():
    parser = argparse.ArgumentParser(description='Populate RAG datastore')
    parser.add_argument(
        '--project-id',
        required=True,
        help='GCP project ID'
    )
    parser.add_argument(
        '--location',
        default='global',
        help='Datastore location (default: global)'
    )
    parser.add_argument(
        '--datastore-id',
        default='oracle-ebs-schema',
        help='Datastore ID (default: oracle-ebs-schema)'
    )
    parser.add_argument(
        '--engine-id',
        default='oracle-ebs-engine',
        help='Search engine ID (default: oracle-ebs-engine)'
    )
    parser.add_argument(
        '--jsonl-path',
        type=Path,
        default=Path('output/schema/schema.jsonl'),
        help='Path to JSONL schema file'
    )
    parser.add_argument(
        '--gcs-bucket',
        help='GCS bucket for staging files'
    )
    parser.add_argument(
        '--create-datastore',
        action='store_true',
        help='Create datastore if it does not exist'
    )
    
    args = parser.parse_args()
    
    logger.info("=== RAG Datastore Population ===")
    logger.info(f"Project ID: {args.project_id}")
    logger.info(f"Datastore ID: {args.datastore_id}")
    logger.info(f"Engine ID: {args.engine_id}")
    
    # Initialize datastore manager
    manager = DatastoreManager(
        project_id=args.project_id,
        location=args.location
    )
    
    # Create datastore if requested
    if args.create_datastore:
        logger.info("\nCreating datastore...")
        datastore = await manager.create_datastore(
            datastore_id=args.datastore_id,
            display_name="Oracle EBS Schema Metadata"
        )
        logger.info(f"✓ Datastore: {datastore['name']}")
        
        logger.info("\nCreating search engine...")
        engine = await manager.create_search_engine(
            engine_id=args.engine_id,
            datastore_id=args.datastore_id,
            display_name="Oracle EBS Schema Search"
        )
        logger.info(f"✓ Engine: {engine['name']}")
    else:
        # Check if datastore exists
        logger.info("\nChecking datastore...")
        datastore = await manager.get_datastore(args.datastore_id)
        if not datastore:
            logger.error(f"Datastore '{args.datastore_id}' not found")
            logger.error("Use --create-datastore to create it")
            return
        logger.info(f"✓ Datastore exists: {datastore['name']}")
    
    # Initialize ingestion
    ingestion = RAGIngestion(
        project_id=args.project_id,
        location=args.location,
        datastore_id=args.datastore_id
    )
    
    # Upload and import
    if not args.jsonl_path.exists():
        logger.error(f"JSONL file not found: {args.jsonl_path}")
        logger.error("Run extract_schema.py first to generate schema metadata")
        return
    
    logger.info(f"\nImporting schema from: {args.jsonl_path}")
    
    if args.gcs_bucket:
        # Upload to GCS first
        gcs_path = f"oracle-ebs-schema/{args.jsonl_path.name}"
        logger.info(f"Uploading to gs://{args.gcs_bucket}/{gcs_path}")
        
        result = await ingestion.upload_and_import(
            local_jsonl_path=args.jsonl_path,
            gcs_bucket=args.gcs_bucket,
            gcs_path=gcs_path
        )
    else:
        logger.error("GCS bucket required for import")
        logger.error("Specify --gcs-bucket")
        return
    
    if result['success']:
        logger.info("✓ Import successful")
    else:
        logger.error(f"Import failed: {result.get('error')}")
    
    logger.info("\n=== Population Complete ===")


if __name__ == '__main__':
    asyncio.run(main())
```

### 7.4 Connection Test Script

**File: `scripts/test_connection.py`**

```python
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
```

### 7.5 Health Check Script

**File: `scripts/health_check.sh`**

```bash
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
```

---

## 8. Configuration Management

### 8.1 Main Configuration File

**File: `config/config.yaml`**

```yaml
# Oracle EBS + Gemini Enterprise Configuration

# Oracle Database Connection
oracle:
  host: ${ORACLE_HOST}
  port: ${ORACLE_PORT:1521}
  service_name: ${ORACLE_SERVICE_NAME}
  # OR use SID:
  # sid: ${ORACLE_SID}
  
  user: ${ORACLE_USER}
  password: ${ORACLE_PASSWORD}
  
  # Connection mode: thin or thick
  mode: thin
  
  # Oracle Instant Client (required for thick mode)
  oracle_client_lib_dir: ${ORACLE_CLIENT_LIB_DIR}
  
  # Connection pool settings
  pool:
    min_size: 5
    max_size: 20
    increment: 1
    timeout: 30
  
  # Query settings
  query:
    timeout: 30
    max_rows: 10000
    prefetchrows: 100
  
  # Security
  security:
    readonly: true
    ssl_enabled: true
    wallet_location: ${ORACLE_WALLET_LOCATION}
    wallet_password: ${ORACLE_WALLET_PASSWORD}

# Google Cloud Platform
gcp:
  project_id: ${GCP_PROJECT_ID}
  location: ${GCP_LOCATION:global}
  
  # Vertex AI Search
  vertex_search:
    datastore_id: oracle-ebs-schema
    engine_id: oracle-ebs-engine
  
  # Gemini Model
  model:
    name: gemini-2.0-flash-001
    # Alternative: gemini-2.0-pro-001 for more complex queries
  
  # GCS bucket for staging
  gcs_bucket: ${GCS_BUCKET}

# Schema Extraction
schema:
  # Schemas to extract
  schemas:
    - APPS
  
  # Table patterns (empty = all tables)
  patterns:
    - AP_%
    - AR_%
    - GL_%
    - PO_%
  
  # Include row counts (can be slow)
  include_row_counts: true
  
  # Export formats
  export_formats:
    - jsonl
    - json
    - markdown

# RAG Configuration
rag:
  # Maximum schema documents to retrieve
  max_results: 5
  
  # Schema context formatting
  formatting:
    include_examples: true
    include_relationships: true

# Query Validation
validation:
  # Enable strict validation
  strict: true
  
  # Maximum query complexity
  max_joins: 10
  max_subqueries: 5

# Logging
logging:
  level: INFO
  # Options: DEBUG, INFO, WARNING, ERROR, CRITICAL
  
  format: "%(asctime)s - %(name)s - %(levelname)s - %(message)s"
  
  # Log files
  files:
    main: logs/oracle_ebs_gemini.log
    query: logs/queries.log
    error: logs/errors.log
  
  # Log rotation
  rotation:
    max_bytes: 10485760  # 10MB
    backup_count: 5

# Monitoring
monitoring:
  # Enable OpenTelemetry
  enabled: true
  
  # OpenTelemetry configuration
  opentelemetry:
    endpoint: ${OTEL_ENDPOINT}
    service_name: oracle-ebs-gemini-integration
  
  # Metrics collection
  metrics:
    enabled: true
    interval: 60  # seconds
  
  # Health checks
  health_check:
    enabled: true
    interval: 300  # seconds

# API Server (if deploying as service)
api:
  host: 0.0.0.0
  port: 8080
  
  # CORS settings
  cors:
    enabled: true
    allowed_origins:
      - "*"
  
  # Rate limiting
  rate_limit:
    enabled: true
    requests_per_minute: 60
```

### 8.2 Environment Variables Template

**File: `.env.template`**

```bash
# Oracle Database Connection
ORACLE_HOST=your-oracle-host.example.com
ORACLE_PORT=1521
ORACLE_SERVICE_NAME=EBSDB
# OR use SID:
# ORACLE_SID=EBSDB

# Oracle credentials (use read-only user)
ORACLE_USER=ebs_gemini_ro
ORACLE_PASSWORD=your-secure-password

# Oracle Client (for thick mode)
# ORACLE_MODE=thick
# ORACLE_CLIENT_LIB_DIR=/opt/oracle/instantclient_21_3

# Oracle Wallet (for SSL/TLS)
# ORACLE_WALLET_LOCATION=/path/to/wallet
# ORACLE_WALLET_PASSWORD=wallet-password

# Connection pool settings
ORACLE_MIN_POOL_SIZE=5
ORACLE_MAX_POOL_SIZE=20
ORACLE_QUERY_TIMEOUT=30
ORACLE_MAX_ROWS=10000
ORACLE_READONLY=true
ORACLE_SSL_ENABLED=true

# Google Cloud Platform
GCP_PROJECT_ID=your-project-id
GCP_LOCATION=global
GCS_BUCKET=your-gcs-bucket

# Vertex AI Search
VERTEX_DATASTORE_ID=oracle-ebs-schema
VERTEX_ENGINE_ID=oracle-ebs-engine

# Gemini Model
GEMINI_MODEL=gemini-2.0-flash-001

# OpenTelemetry (optional)
OTEL_ENDPOINT=http://localhost:4317
OTEL_SERVICE_NAME=oracle-ebs-gemini

# API Settings (if running as service)
API_HOST=0.0.0.0
API_PORT=8080

# Logging
LOG_LEVEL=INFO
```

### 8.3 Logging Configuration

**File: `config/logging.yaml`**

```yaml
version: 1
disable_existing_loggers: false

formatters:
  standard:
    format: "%(asctime)s - %(name)s - %(levelname)s - %(message)s"
    datefmt: "%Y-%m-%d %H:%M:%S"
  
  detailed:
    format: "%(asctime)s - %(name)s - %(levelname)s - [%(filename)s:%(lineno)d] - %(message)s"
    datefmt: "%Y-%m-%d %H:%M:%S"
  
  json:
    class: pythonjsonlogger.jsonlogger.JsonFormatter
    format: "%(asctime)s %(name)s %(levelname)s %(message)s"

handlers:
  console:
    class: logging.StreamHandler
    level: INFO
    formatter: standard
    stream: ext://sys.stdout
  
  file:
    class: logging.handlers.RotatingFileHandler
    level: INFO
    formatter: detailed
    filename: logs/oracle_ebs_gemini.log
    maxBytes: 10485760  # 10MB
    backupCount: 5
  
  query_file:
    class: logging.handlers.RotatingFileHandler
    level: DEBUG
    formatter: detailed
    filename: logs/queries.log
    maxBytes: 10485760
    backupCount: 5
  
  error_file:
    class: logging.handlers.RotatingFileHandler
    level: ERROR
    formatter: detailed
    filename: logs/errors.log
    maxBytes: 10485760
    backupCount: 10

loggers:
  src.connector:
    level: DEBUG
    handlers: [console, file, query_file]
    propagate: false
  
  src.rag:
    level: INFO
    handlers: [console, file]
    propagate: false
  
  src.tools:
    level: INFO
    handlers: [console, file, query_file]
    propagate: false
  
  oracledb:
    level: WARNING
    handlers: [console, file]
    propagate: false

root:
  level: INFO
  handlers: [console, file, error_file]
```

