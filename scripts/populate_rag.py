#!/usr/bin/env python3
"""
Populate Vertex AI Search RAG datastore with schema metadata
"""

import asyncio
import logging
import argparse
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).parent.parent))

from src.rag.datastore_manager import DatastoreManager
from src.rag.ingestion import RAGIngestion

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


async def main():
    parser = argparse.ArgumentParser(description='Populate RAG datastore')
    parser.add_argument(
        '--project-id',
        required=True,
        help='GCP project ID'
    )
    parser.add_argument(
        '--location',
        default='global',
        help='Datastore location (default: global)'
    )
    parser.add_argument(
        '--datastore-id',
        default='oracle-ebs-schema',
        help='Datastore ID (default: oracle-ebs-schema)'
    )
    parser.add_argument(
        '--engine-id',
        default='oracle-ebs-engine',
        help='Search engine ID (default: oracle-ebs-engine)'
    )
    parser.add_argument(
        '--jsonl-path',
        type=Path,
        default=Path('output/schema/schema.jsonl'),
        help='Path to JSONL schema file'
    )
    parser.add_argument(
        '--gcs-bucket',
        help='GCS bucket for staging files'
    )
    parser.add_argument(
        '--create-datastore',
        action='store_true',
        help='Create datastore if it does not exist'
    )
    
    args = parser.parse_args()
    
    logger.info("=== RAG Datastore Population ===")
    logger.info(f"Project ID: {args.project_id}")
    logger.info(f"Datastore ID: {args.datastore_id}")
    logger.info(f"Engine ID: {args.engine_id}")
    
    # Initialize datastore manager
    manager = DatastoreManager(
        project_id=args.project_id,
        location=args.location
    )
    
    # Create datastore if requested
    if args.create_datastore:
        logger.info("\nCreating datastore...")
        datastore = await manager.create_datastore(
            datastore_id=args.datastore_id,
            display_name="Oracle EBS Schema Metadata"
        )
        logger.info(f"✓ Datastore: {datastore['name']}")
        
        logger.info("\nCreating search engine...")
        engine = await manager.create_search_engine(
            engine_id=args.engine_id,
            datastore_id=args.datastore_id,
            display_name="Oracle EBS Schema Search"
        )
        logger.info(f"✓ Engine: {engine['name']}")
    else:
        # Check if datastore exists
        logger.info("\nChecking datastore...")
        datastore = await manager.get_datastore(args.datastore_id)
        if not datastore:
            logger.error(f"Datastore '{args.datastore_id}' not found")
            logger.error("Use --create-datastore to create it")
            return
        logger.info(f"✓ Datastore exists: {datastore['name']}")
    
    # Initialize ingestion
    ingestion = RAGIngestion(
        project_id=args.project_id,
        location=args.location,
        datastore_id=args.datastore_id
    )
    
    # Upload and import
    if not args.jsonl_path.exists():
        logger.error(f"JSONL file not found: {args.jsonl_path}")
        logger.error("Run extract_schema.py first to generate schema metadata")
        return
    
    logger.info(f"\nImporting schema from: {args.jsonl_path}")
    
    if args.gcs_bucket:
        # Upload to GCS first
        gcs_path = f"oracle-ebs-schema/{args.jsonl_path.name}"
        logger.info(f"Uploading to gs://{args.gcs_bucket}/{gcs_path}")
        
        result = await ingestion.upload_and_import(
            local_jsonl_path=args.jsonl_path,
            gcs_bucket=args.gcs_bucket,
            gcs_path=gcs_path
        )
    else:
        logger.error("GCS bucket required for import")
        logger.error("Specify --gcs-bucket")
        return
    
    if result['success']:
        logger.info("✓ Import successful")
    else:
        logger.error(f"Import failed: {result.get('error')}")
    
    logger.info("\n=== Population Complete ===")


if __name__ == '__main__':
    asyncio.run(main())
