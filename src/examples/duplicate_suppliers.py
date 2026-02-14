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
