"""
Enrich schema metadata with business context and documentation
"""

from typing import Dict, List, Any, Optional
import logging
from dataclasses import dataclass
import re

from .extractor import TableMetadata, ColumnMetadata

logger = logging.getLogger(__name__)


@dataclass
class BusinessContext:
    """Business context for a table or column"""
    description: str
    business_purpose: Optional[str] = None
    data_examples: Optional[List[str]] = None
    common_queries: Optional[List[str]] = None
    related_concepts: Optional[List[str]] = None
    notes: Optional[str] = None


class SchemaEnricher:
    """
    Enrich schema metadata with business context
    
    Adds:
    - Human-readable descriptions
    - Business purpose documentation
    - Common query patterns
    - Data examples
    - Relationship explanations
    """
    
    def __init__(self):
        # Load EBS domain knowledge
        self.table_contexts = self._load_table_contexts()
        self.column_contexts = self._load_column_contexts()
    
    def enrich_table(self, metadata: TableMetadata) -> TableMetadata:
        """Enrich a single table with business context"""
        # Get table context
        context = self._get_table_context(metadata.owner, metadata.name)
        
        if context:
            # Enrich table comments
            if not metadata.comments or len(metadata.comments) < 50:
                metadata.comments = context.description
        
        # Enrich columns
        for column in metadata.columns:
            col_context = self._get_column_context(
                metadata.owner,
                metadata.name,
                column.name
            )
            
            if col_context:
                if not column.comments:
                    column.comments = col_context.description
        
        return metadata
    
    def enrich_all(
        self,
        tables: Dict[str, TableMetadata]
    ) -> Dict[str, TableMetadata]:
        """Enrich all tables"""
        enriched = {}
        for key, metadata in tables.items():
            enriched[key] = self.enrich_table(metadata)
        
        logger.info(f"Enriched {len(enriched)} tables with business context")
        return enriched
    
    def _get_table_context(
        self,
        owner: str,
        table_name: str
    ) -> Optional[BusinessContext]:
        """Get business context for a table"""
        key = f"{owner}.{table_name}"
        
        if key in self.table_contexts:
            return self.table_contexts[key]
        
        # Try to infer from table name
        return self._infer_table_context(table_name)
    
    def _get_column_context(
        self,
        owner: str,
        table_name: str,
        column_name: str
    ) -> Optional[BusinessContext]:
        """Get business context for a column"""
        key = f"{owner}.{table_name}.{column_name}"
        
        if key in self.column_contexts:
            return self.column_contexts[key]
        
        # Try common column patterns
        return self._infer_column_context(column_name)
    
    def _infer_table_context(self, table_name: str) -> Optional[BusinessContext]:
        """Infer business context from table name"""
        # Common EBS table patterns
        patterns = {
            r'^AP_SUPPLIERS': BusinessContext(
                description="Supplier/vendor master information",
                business_purpose="Stores supplier details for Accounts Payable",
                related_concepts=["vendor", "supplier", "payables"]
            ),
            r'^AP_INVOICES': BusinessContext(
                description="Accounts Payable invoice headers",
                business_purpose="Stores AP invoice header information",
                related_concepts=["invoice", "payables", "vendor payment"]
            ),
            r'^AP_INVOICE_DISTRIBUTIONS': BusinessContext(
                description="AP invoice accounting distributions",
                business_purpose="Stores GL distribution lines for AP invoices",
                related_concepts=["accounting", "GL", "distributions"]
            ),
            r'^AR_CUSTOMERS': BusinessContext(
                description="Customer master information",
                business_purpose="Stores customer details for Accounts Receivable",
                related_concepts=["customer", "receivables"]
            ),
            r'^AR_PAYMENT_SCHEDULES': BusinessContext(
                description="Customer payment schedules",
                business_purpose="Tracks due dates and payments for AR transactions",
                related_concepts=["payments", "due dates", "receivables"]
            ),
            r'^GL_JE_': BusinessContext(
                description="General Ledger journal entry tables",
                business_purpose="Stores journal entry information for GL",
                related_concepts=["journal", "GL", "accounting"]
            ),
            r'^PO_HEADERS': BusinessContext(
                description="Purchase Order headers",
                business_purpose="Stores PO header information",
                related_concepts=["purchase order", "procurement"]
            ),
        }
        
        for pattern, context in patterns.items():
            if re.match(pattern, table_name):
                return context
        
        return None
    
    def _infer_column_context(self, column_name: str) -> Optional[BusinessContext]:
        """Infer business context from column name"""
        # Common column patterns
        patterns = {
            r'.*_ID$': BusinessContext(
                description="Unique identifier (Primary or Foreign Key)"
            ),
            r'.*_DATE$': BusinessContext(
                description="Date field"
            ),
            r'.*_AMOUNT$': BusinessContext(
                description="Monetary amount"
            ),
            r'.*_FLAG$': BusinessContext(
                description="Yes/No flag (typically Y/N)"
            ),
            r'.*_CODE$': BusinessContext(
                description="Lookup code reference"
            ),
            r'.*_STATUS$': BusinessContext(
                description="Status indicator"
            ),
            r'CREATED_BY$': BusinessContext(
                description="User who created this record"
            ),
            r'CREATION_DATE$': BusinessContext(
                description="Timestamp when record was created"
            ),
            r'LAST_UPDATED_BY$': BusinessContext(
                description="User who last updated this record"
            ),
            r'LAST_UPDATE_DATE$': BusinessContext(
                description="Timestamp of last update"
            ),
        }
        
        for pattern, context in patterns.items():
            if re.match(pattern, column_name):
                return context
        
        return None
    
    def _load_table_contexts(self) -> Dict[str, BusinessContext]:
        """Load predefined table contexts"""
        # In production, load from a configuration file or database
        return {
            'APPS.AP_SUPPLIERS': BusinessContext(
                description="Master table for suppliers/vendors in Accounts Payable",
                business_purpose=(
                    "Central repository for all vendor information including "
                    "vendor names, types, tax details, and payment terms"
                ),
                common_queries=[
                    "Find suppliers by name or number",
                    "List active suppliers",
                    "Get supplier payment terms"
                ],
                related_concepts=["vendor", "supplier", "payables", "procurement"],
                notes="Key table for AP module, joins with AP_SUPPLIER_SITES"
            ),
            'APPS.AP_INVOICES_ALL': BusinessContext(
                description="Accounts Payable invoice header information",
                business_purpose=(
                    "Stores invoice header data including amounts, dates, "
                    "payment status, and vendor references"
                ),
                common_queries=[
                    "Find unpaid invoices",
                    "Calculate AP aging",
                    "List invoices by vendor"
                ],
                related_concepts=["invoice", "payables", "vendor payment"],
                notes="Use with AP_INVOICE_DISTRIBUTIONS for GL impact"
            ),
            # Add more tables as needed
        }
    
    def _load_column_contexts(self) -> Dict[str, BusinessContext]:
        """Load predefined column contexts"""
        return {
            'APPS.AP_INVOICES_ALL.PAYMENT_STATUS_FLAG': BusinessContext(
                description="Payment status indicator",
                business_purpose="Indicates if invoice is paid (Y) or unpaid (N)",
                data_examples=["Y - Paid", "N - Unpaid", "P - Partially paid"]
            ),
            'APPS.AP_INVOICES_ALL.INVOICE_AMOUNT': BusinessContext(
                description="Total invoice amount",
                business_purpose="Total amount of the invoice in invoice currency",
                notes="Use INVOICE_CURRENCY_CODE for currency"
            ),
            # Add more columns as needed
        }
    
    def generate_table_documentation(
        self,
        metadata: TableMetadata
    ) -> str:
        """Generate comprehensive documentation for a table"""
        doc = []
        
        # Table header
        doc.append(f"# {metadata.owner}.{metadata.name}\n")
        
        # Description
        if metadata.comments:
            doc.append(f"**Description:** {metadata.comments}\n")
        
        # Get business context
        context = self._get_table_context(metadata.owner, metadata.name)
        if context and context.business_purpose:
            doc.append(f"**Business Purpose:** {context.business_purpose}\n")
        
        # Statistics
        doc.append("## Statistics\n")
        if metadata.row_count:
            doc.append(f"- **Row Count:** {metadata.row_count:,}\n")
        if metadata.last_analyzed:
            doc.append(f"- **Last Analyzed:** {metadata.last_analyzed}\n")
        doc.append(f"- **Column Count:** {len(metadata.columns)}\n")
        
        # Primary Key
        if metadata.primary_key:
            doc.append("\n## Primary Key\n")
            doc.append(f"- {', '.join(metadata.primary_key)}\n")
        
        # Columns
        doc.append("\n## Columns\n")
        doc.append("| Column | Type | Nullable | Description |\n")
        doc.append("|--------|------|----------|-------------|\n")
        for col in metadata.columns:
            type_str = col.data_type
            if col.max_length:
                type_str += f"({col.max_length})"
            elif col.precision:
                type_str += f"({col.precision}"
                if col.scale:
                    type_str += f",{col.scale}"
                type_str += ")"
            
            nullable = "Yes" if col.nullable else "No"
            desc = col.comments if col.comments else ""
            
            doc.append(f"| {col.name} | {type_str} | {nullable} | {desc} |\n")
        
        # Foreign Keys
        if metadata.foreign_keys:
            doc.append("\n## Foreign Keys\n")
            for fk in metadata.foreign_keys:
                doc.append(
                    f"- **{fk['constraint_name']}**: "
                    f"{', '.join(fk['columns'])} → {fk['ref_table']} "
                    f"({', '.join(fk['ref_columns'])})\n"
                )
        
        # Related Tables
        if metadata.related_tables:
            doc.append("\n## Related Tables\n")
            for related in sorted(metadata.related_tables):
                doc.append(f"- {related}\n")
        
        # Common Queries
        if context and context.common_queries:
            doc.append("\n## Common Query Patterns\n")
            for query in context.common_queries:
                doc.append(f"- {query}\n")
        
        return ''.join(doc)
