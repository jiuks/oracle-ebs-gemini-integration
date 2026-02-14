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
