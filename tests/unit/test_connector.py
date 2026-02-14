"""
Unit tests for Oracle EBS Connector
"""

import pytest
import asyncio
from unittest.mock import Mock, AsyncMock, patch
from src.connector.oracle_connector import (
    OracleEBSConnector,
    ConnectionConfig,
    QueryResult,
    ConnectionMode
)


@pytest.fixture
def mock_config():
    """Create a mock configuration"""
    return ConnectionConfig(
        host="localhost",
        port=1521,
        service_name="TESTDB",
        user="test_user",
        password="test_pass",
        min_pool_size=1,
        max_pool_size=5,
        readonly=True
    )


class TestConnectionConfig:
    """Test ConnectionConfig class"""
    
    def test_get_dsn_with_service_name(self, mock_config):
        """Test DSN generation with service name"""
        dsn = mock_config.get_dsn()
        assert dsn == "localhost:1521/TESTDB"
    
    def test_get_dsn_with_sid(self):
        """Test DSN generation with SID"""
        config = ConnectionConfig(
            host="localhost",
            port=1521,
            sid="TESTSID",
            user="test",
            password="pass"
        )
        dsn = config.get_dsn()
        assert "TESTSID" in dsn
    
    def test_from_dict(self):
        """Test creating config from dictionary"""
        config_dict = {
            'host': 'localhost',
            'port': 1521,
            'service_name': 'TEST',
            'user': 'test',
            'password': 'pass',
            'mode': 'thin'
        }
        config = ConnectionConfig.from_dict(config_dict)
        assert config.host == 'localhost'
        assert config.mode == ConnectionMode.THIN


class TestOracleEBSConnector:
    """Test OracleEBSConnector class"""
    
    @pytest.mark.asyncio
    async def test_is_readonly_query(self):
        """Test readonly query validation"""
        # Valid read-only queries
        assert OracleEBSConnector._is_readonly_query("SELECT * FROM table")
        assert OracleEBSConnector._is_readonly_query("WITH cte AS (SELECT 1 FROM dual) SELECT * FROM cte")
        
        # Invalid queries
        assert not OracleEBSConnector._is_readonly_query("DELETE FROM table")
        assert not OracleEBSConnector._is_readonly_query("UPDATE table SET x=1")
        assert not OracleEBSConnector._is_readonly_query("INSERT INTO table VALUES (1)")
        assert not OracleEBSConnector._is_readonly_query("DROP TABLE table")
    
    def test_is_retryable_error(self):
        """Test retryable error detection"""
        assert OracleEBSConnector._is_retryable_error(3113)  # End of file
        assert OracleEBSConnector._is_retryable_error(3114)  # Not connected
        assert not OracleEBSConnector._is_retryable_error(1017)  # Invalid credentials


class TestQueryResult:
    """Test QueryResult class"""
    
    def test_to_dict(self):
        """Test conversion to dictionary"""
        result = QueryResult(
            success=True,
            rows=[{'id': 1, 'name': 'test'}],
            columns=['id', 'name'],
            row_count=1,
            execution_time_ms=10.5,
            query="SELECT * FROM test"
        )
        
        result_dict = result.to_dict()
        assert result_dict['success'] is True
        assert result_dict['row_count'] == 1
        assert len(result_dict['rows']) == 1
