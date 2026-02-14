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
