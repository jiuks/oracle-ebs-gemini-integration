#!/usr/bin/env python3
"""
Extract Oracle EBS schema metadata
"""

import asyncio
import logging
import argparse
from pathlib import Path
import sys

# Add parent directory to path
sys.path.insert(0, str(Path(__file__).parent.parent))

from src.connector.oracle_connector import OracleEBSConnector, ConnectionConfig
from src.schema.extractor import SchemaExtractor
from src.schema.enricher import SchemaEnricher
from src.schema.exporter import SchemaExporter

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


async def main():
    parser = argparse.ArgumentParser(description='Extract Oracle EBS schema metadata')
    parser.add_argument(
        '--schemas',
        nargs='+',
        default=['APPS'],
        help='Schema owners to extract (default: APPS)'
    )
    parser.add_argument(
        '--patterns',
        nargs='+',
        help='Table name patterns (e.g., AP_% AR_% GL_%)'
    )
    parser.add_argument(
        '--output-dir',
        type=Path,
        default=Path('output/schema'),
        help='Output directory for schema files'
    )
    parser.add_argument(
        '--formats',
        nargs='+',
        choices=['jsonl', 'json', 'markdown'],
        default=['jsonl', 'json', 'markdown'],
        help='Output formats'
    )
    parser.add_argument(
        '--no-row-counts',
        action='store_true',
        help='Skip row count extraction (faster)'
    )
    
    args = parser.parse_args()
    
    logger.info("=== Oracle EBS Schema Extraction ===")
    logger.info(f"Schemas: {args.schemas}")
    logger.info(f"Patterns: {args.patterns}")
    logger.info(f"Output directory: {args.output_dir}")
    
    # Create output directory
    args.output_dir.mkdir(parents=True, exist_ok=True)
    
    # Initialize connector
    logger.info("Initializing Oracle connector...")
    config = ConnectionConfig.from_env()
    
    async with OracleEBSConnector(config) as connector:
        
        # Extract schema
        logger.info("Extracting schema metadata...")
        extractor = SchemaExtractor(connector)
        
        tables = await extractor.extract_schema(
            schemas=args.schemas,
            table_patterns=args.patterns,
            include_row_counts=not args.no_row_counts
        )
        
        # Print summary
        summary = extractor.get_table_summary()
        logger.info("\n=== Extraction Summary ===")
        logger.info(f"Total tables: {summary['total_tables']}")
        logger.info(f"Total columns: {summary['total_columns']}")
        logger.info(f"Total rows (approx): {summary['total_rows_approximate']:,}")
        logger.info("\nTables by module:")
        for module, count in summary['tables_by_module'].items():
            logger.info(f"  {module}: {count} tables")
        
        # Enrich metadata
        logger.info("\nEnriching metadata with business context...")
        enricher = SchemaEnricher()
        enriched_tables = enricher.enrich_all(tables)
        
        # Export to requested formats
        exporter = SchemaExporter(enricher)
        
        if 'jsonl' in args.formats:
            logger.info("\nExporting to JSONL...")
            jsonl_path = args.output_dir / 'schema.jsonl'
            count = await exporter.export_to_jsonl(enriched_tables, jsonl_path)
            logger.info(f"✓ Exported {count} documents to {jsonl_path}")
        
        if 'json' in args.formats:
            logger.info("\nExporting to JSON...")
            json_path = args.output_dir / 'schema.json'
            await exporter.export_to_json(enriched_tables, json_path)
            logger.info(f"✓ Exported to {json_path}")
        
        if 'markdown' in args.formats:
            logger.info("\nExporting to Markdown...")
            md_dir = args.output_dir / 'markdown'
            count = await exporter.export_to_markdown(enriched_tables, md_dir)
            logger.info(f"✓ Exported {count} markdown files to {md_dir}")
    
    logger.info("\n=== Extraction Complete ===")
    logger.info(f"Output files in: {args.output_dir}")


if __name__ == '__main__':
    asyncio.run(main())
