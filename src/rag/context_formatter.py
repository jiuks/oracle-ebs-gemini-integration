"""
Format retrieved schema context for agent prompts
"""

from typing import Dict, List, Any, Optional
import logging
import json
import re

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
