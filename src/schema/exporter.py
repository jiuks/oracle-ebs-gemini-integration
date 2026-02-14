"""
Export schema metadata to various formats for RAG ingestion
"""

from typing import Dict, List, Any, Optional
import json
import logging
from pathlib import Path
from datetime import datetime

from .extractor import TableMetadata
from .enricher import SchemaEnricher

logger = logging.getLogger(__name__)


class SchemaExporter:
    """
    Export schema metadata to formats suitable for Vertex AI Search
    
    Formats:
    - JSONL (for Vertex AI Search ingestion)
    - JSON (for programmatic access)
    - Markdown (for human-readable documentation)
    """
    
    def __init__(self, enricher: Optional[SchemaEnricher] = None):
        self.enricher = enricher or SchemaEnricher()
    
    async def export_to_jsonl(
        self,
        tables: Dict[str, TableMetadata],
        output_path: Path,
        include_columns: bool = True
    ) -> int:
        """
        Export to JSONL format for Vertex AI Search
        
        Each line is a JSON document representing a table
        
        Args:
            tables: Dictionary of table metadata
            output_path: Output file path
            include_columns: Include column details in documents
        
        Returns:
            Number of documents written
        """
        logger.info(f"Exporting {len(tables)} tables to JSONL: {output_path}")
        
        count = 0
        with open(output_path, 'w') as f:
            for table_key, metadata in tables.items():
                doc = self._create_search_document(metadata, include_columns)
                f.write(json.dumps(doc) + '\n')
                count += 1
        
        logger.info(f"✓ Exported {count} documents to JSONL")
        return count
    
    async def export_to_json(
        self,
        tables: Dict[str, TableMetadata],
        output_path: Path
    ) -> None:
        """Export to structured JSON"""
        logger.info(f"Exporting {len(tables)} tables to JSON: {output_path}")
        
        output = {
            'metadata': {
                'export_date': datetime.now().isoformat(),
                'table_count': len(tables)
            },
            'tables': {
                key: metadata.to_dict()
                for key, metadata in tables.items()
            }
        }
        
        with open(output_path, 'w') as f:
            json.dump(output, f, indent=2, default=str)
        
        logger.info(f"✓ Exported to JSON")
    
    async def export_to_markdown(
        self,
        tables: Dict[str, TableMetadata],
        output_dir: Path
    ) -> int:
        """
        Export to markdown documentation files
        
        Creates one markdown file per table
        
        Args:
            tables: Dictionary of table metadata
            output_dir: Output directory
        
        Returns:
            Number of files created
        """
        logger.info(
            f"Exporting {len(tables)} tables to markdown: {output_dir}"
        )
        
        output_dir.mkdir(parents=True, exist_ok=True)
        
        count = 0
        for table_key, metadata in tables.items():
            # Generate documentation
            doc = self.enricher.generate_table_documentation(metadata)
            
            # Write to file
            filename = f"{metadata.owner}_{metadata.name}.md"
            filepath = output_dir / filename
            
            with open(filepath, 'w') as f:
                f.write(doc)
            
            count += 1
        
        # Create index file
        await self._create_markdown_index(tables, output_dir)
        
        logger.info(f"✓ Exported {count} markdown files")
        return count
    
    def _create_search_document(
        self,
        metadata: TableMetadata,
        include_columns: bool
    ) -> Dict[str, Any]:
        """Create a search document for Vertex AI Search"""
        # Build searchable content
        content_parts = []
        
        # Table name and description
        content_parts.append(f"Table: {metadata.owner}.{metadata.name}")
        if metadata.comments:
            content_parts.append(f"Description: {metadata.comments}")
        
        # Column information
        if include_columns:
            content_parts.append("\nColumns:")
            for col in metadata.columns:
                col_str = f"- {col.name} ({col.data_type})"
                if col.comments:
                    col_str += f": {col.comments}"
                content_parts.append(col_str)
        
        # Primary key
        if metadata.primary_key:
            content_parts.append(
                f"\nPrimary Key: {', '.join(metadata.primary_key)}"
            )
        
        # Foreign keys
        if metadata.foreign_keys:
            content_parts.append("\nForeign Keys:")
            for fk in metadata.foreign_keys:
                content_parts.append(
                    f"- {', '.join(fk['columns'])} → {fk['ref_table']}"
                )
        
        # Related tables
        if metadata.related_tables:
            content_parts.append(
                f"\nRelated Tables: {', '.join(sorted(metadata.related_tables))}"
            )
        
        # Create document
        doc = {
            'id': f"{metadata.owner}_{metadata.name}",
            'structData': {
                'owner': metadata.owner,
                'table_name': metadata.name,
                'full_name': f"{metadata.owner}.{metadata.name}",
                'type': metadata.table_type,
                'description': metadata.comments or '',
                'row_count': metadata.row_count,
                'column_count': len(metadata.columns),
                'has_primary_key': metadata.primary_key is not None,
                'foreign_key_count': len(metadata.foreign_keys),
                'related_table_count': len(metadata.related_tables),
                'columns': [
                    {
                        'name': col.name,
                        'data_type': col.data_type,
                        'nullable': col.nullable,
                        'description': col.comments or ''
                    }
                    for col in metadata.columns
                ] if include_columns else []
            },
            'content': {
                'mimeType': 'text/plain',
                'data': '\n'.join(content_parts)
            }
        }
        
        return doc
    
    async def _create_markdown_index(
        self,
        tables: Dict[str, TableMetadata],
        output_dir: Path
    ) -> None:
        """Create an index markdown file"""
        index = []
        index.append("# Oracle EBS Schema Documentation\n")
        index.append(f"**Generated:** {datetime.now().isoformat()}\n")
        index.append(f"**Tables:** {len(tables)}\n\n")
        
        # Group by module
        modules = {}
        for table_key, metadata in tables.items():
            parts = metadata.name.split('_')
            module = parts[0] if len(parts) > 1 else 'OTHER'
            
            if module not in modules:
                modules[module] = []
            modules[module].append(metadata)
        
        # Write module sections
        for module in sorted(modules.keys()):
            index.append(f"## {module} Module\n\n")
            
            for metadata in sorted(modules[module], key=lambda t: t.name):
                filename = f"{metadata.owner}_{metadata.name}.md"
                index.append(
                    f"- [{metadata.name}]({filename})"
                )
                if metadata.comments:
                    index.append(f" - {metadata.comments}")
                index.append("\n")
            
            index.append("\n")
        
        # Write index file
        with open(output_dir / 'INDEX.md', 'w') as f:
            f.write(''.join(index))
