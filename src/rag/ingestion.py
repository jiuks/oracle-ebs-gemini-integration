"""
Ingest schema metadata into Vertex AI Search
"""

from typing import Dict, List, Any, Optional
import logging
from pathlib import Path
from google.cloud import discoveryengine_v1beta as discoveryengine
from google.protobuf import struct_pb2
import json
import asyncio

logger = logging.getLogger(__name__)


class RAGIngestion:
    """
    Ingest documents into Vertex AI Search datastore
    
    Supports:
    - JSONL batch import
    - Individual document import
    - Update and delete operations
    """
    
    def __init__(
        self,
        project_id: str,
        location: str = 'global',
        datastore_id: str = None
    ):
        self.project_id = project_id
        self.location = location
        self.datastore_id = datastore_id
        
        self.client = discoveryengine.DocumentServiceClient()
        
        if datastore_id:
            self.branch = (
                f"projects/{project_id}/locations/{location}/"
                f"collections/default_collection/dataStores/{datastore_id}/"
                f"branches/default_branch"
            )
        
        logger.info(f"RAGIngestion initialized for datastore: {datastore_id}")
    
    async def import_jsonl(
        self,
        jsonl_path: Path,
        datastore_id: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        Import documents from JSONL file
        
        Args:
            jsonl_path: Path to JSONL file
            datastore_id: Datastore ID (uses default if not provided)
        
        Returns:
            Import operation result
        """
        ds_id = datastore_id or self.datastore_id
        if not ds_id:
            raise ValueError("datastore_id must be provided")
        
        branch = (
            f"projects/{self.project_id}/locations/{self.location}/"
            f"collections/default_collection/dataStores/{ds_id}/"
            f"branches/default_branch"
        )
        
        logger.info(f"Importing documents from: {jsonl_path}")
        
        try:
            # Prepare import request
            gcs_source = discoveryengine.GcsSource(
                input_uris=[f"gs://{jsonl_path}"] if not str(jsonl_path).startswith('gs://') else [str(jsonl_path)],
                data_schema="document"
            )
            
            request = discoveryengine.ImportDocumentsRequest(
                parent=branch,
                gcs_source=gcs_source,
                reconciliation_mode=discoveryengine.ImportDocumentsRequest.ReconciliationMode.INCREMENTAL
            )
            
            # Start import operation
            operation = self.client.import_documents(request=request)
            
            logger.info("Import operation started, waiting for completion...")
            response = operation.result(timeout=1800)  # 30 min timeout
            
            logger.info(f"✓ Import complete: {response}")
            
            return {
                'success': True,
                'message': 'Documents imported successfully',
                'response': str(response)
            }
            
        except Exception as e:
            logger.error(f"Import failed: {e}", exc_info=True)
            return {
                'success': False,
                'error': str(e)
            }
    
    async def upload_and_import(
        self,
        local_jsonl_path: Path,
        gcs_bucket: str,
        gcs_path: str,
        datastore_id: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        Upload JSONL to GCS and import
        
        Args:
            local_jsonl_path: Local JSONL file
            gcs_bucket: GCS bucket name
            gcs_path: GCS path within bucket
            datastore_id: Datastore ID
        
        Returns:
            Import result
        """
        from google.cloud import storage
        
        logger.info(f"Uploading {local_jsonl_path} to gs://{gcs_bucket}/{gcs_path}")
        
        try:
            # Upload to GCS
            storage_client = storage.Client(project=self.project_id)
            bucket = storage_client.bucket(gcs_bucket)
            blob = bucket.blob(gcs_path)
            
            blob.upload_from_filename(str(local_jsonl_path))
            
            logger.info(f"✓ Uploaded to GCS")
            
            # Import from GCS
            gcs_uri = f"gs://{gcs_bucket}/{gcs_path}"
            return await self.import_jsonl(Path(gcs_uri), datastore_id)
            
        except Exception as e:
            logger.error(f"Upload/import failed: {e}", exc_info=True)
            return {
                'success': False,
                'error': str(e)
            }
    
    async def create_document(
        self,
        document_id: str,
        content: str,
        struct_data: Optional[Dict[str, Any]] = None,
        datastore_id: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        Create a single document
        
        Args:
            document_id: Unique document ID
            content: Document text content
            struct_data: Structured metadata
            datastore_id: Datastore ID
        
        Returns:
            Created document info
        """
        ds_id = datastore_id or self.datastore_id
        if not ds_id:
            raise ValueError("datastore_id must be provided")
        
        parent = (
            f"projects/{self.project_id}/locations/{self.location}/"
            f"collections/default_collection/dataStores/{ds_id}/"
            f"branches/default_branch"
        )
        
        try:
            # Prepare document
            document = discoveryengine.Document(
                id=document_id,
                content=discoveryengine.Document.Content(
                    mime_type="text/plain",
                    raw_bytes=content.encode('utf-8')
                )
            )
            
            # Add structured data if provided
            if struct_data:
                struct_value = struct_pb2.Struct()
                struct_value.update(struct_data)
                document.struct_data = struct_value
            
            request = discoveryengine.CreateDocumentRequest(
                parent=parent,
                document=document,
                document_id=document_id
            )
            
            response = self.client.create_document(request=request)
            
            logger.info(f"✓ Document created: {document_id}")
            
            return {
                'success': True,
                'document_id': document_id,
                'name': response.name
            }
            
        except Exception as e:
            logger.error(f"Failed to create document: {e}", exc_info=True)
            return {
                'success': False,
                'error': str(e)
            }
    
    async def delete_document(
        self,
        document_id: str,
        datastore_id: Optional[str] = None
    ) -> bool:
        """Delete a document"""
        ds_id = datastore_id or self.datastore_id
        if not ds_id:
            raise ValueError("datastore_id must be provided")
        
        name = (
            f"projects/{self.project_id}/locations/{self.location}/"
            f"collections/default_collection/dataStores/{ds_id}/"
            f"branches/default_branch/documents/{document_id}"
        )
        
        try:
            request = discoveryengine.DeleteDocumentRequest(name=name)
            self.client.delete_document(request=request)
            
            logger.info(f"✓ Document deleted: {document_id}")
            return True
            
        except Exception as e:
            logger.error(f"Failed to delete document: {e}")
            return False
