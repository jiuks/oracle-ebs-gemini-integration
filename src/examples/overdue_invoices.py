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
