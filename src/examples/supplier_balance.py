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
