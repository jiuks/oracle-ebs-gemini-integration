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
