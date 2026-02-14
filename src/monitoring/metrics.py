"""
Query metrics tracking
"""

from typing import Dict, Any
from dataclasses import dataclass, field
from datetime import datetime
import logging

logger = logging.getLogger(__name__)


@dataclass
class QueryMetrics:
    """Track query execution metrics"""
    total_queries: int = 0
    successful_queries: int = 0
    failed_queries: int = 0
    total_execution_time_ms: float = 0.0
    total_rows_returned: int = 0
    last_query_time: datetime = None
    
    def record_query(
        self,
        success: bool,
        execution_time_ms: float,
        row_count: int
    ):
        """Record a query execution"""
        self.total_queries += 1
        self.last_query_time = datetime.now()
        
        if success:
            self.successful_queries += 1
            self.total_execution_time_ms += execution_time_ms
            self.total_rows_returned += row_count
        else:
            self.failed_queries += 1
    
    def get_summary(self) -> Dict[str, Any]:
        """Get metrics summary"""
        avg_time = (
            self.total_execution_time_ms / self.successful_queries
            if self.successful_queries > 0
            else 0
        )
        
        success_rate = (
            (self.successful_queries / self.total_queries * 100)
            if self.total_queries > 0
            else 0
        )
        
        return {
            'total_queries': self.total_queries,
            'successful_queries': self.successful_queries,
            'failed_queries': self.failed_queries,
            'success_rate': success_rate,
            'avg_execution_time_ms': avg_time,
            'total_rows_returned': self.total_rows_returned,
            'last_query_time': self.last_query_time.isoformat() if self.last_query_time else None
        }
