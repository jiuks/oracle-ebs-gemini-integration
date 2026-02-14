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
