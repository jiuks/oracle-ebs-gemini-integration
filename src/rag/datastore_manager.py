"""
Manage Vertex AI Search datastores for RAG
"""

from typing import Dict, List, Any, Optional
import logging
from google.cloud import discoveryengine_v1beta as discoveryengine
from google.api_core import operation
from google.api_core import retry
import time

logger = logging.getLogger(__name__)


class DatastoreManager:
    """
    Manage Vertex AI Search datastores
    
    Features:
    - Create datastores
    - Configure schema
    - Manage lifecycle
    - Monitor status
    """
    
    def __init__(
        self,
        project_id: str,
        location: str = 'global'
    ):
        self.project_id = project_id
        self.location = location
        
        # Initialize clients
        self.datastore_client = discoveryengine.DataStoreServiceClient()
        self.engine_client = discoveryengine.EngineServiceClient()
        
        self.parent = (
            f"projects/{project_id}/locations/{location}/collections/default_collection"
        )
        
        logger.info(
            f"DatastoreManager initialized: project={project_id}, "
            f"location={location}"
        )
    
    async def create_datastore(
        self,
        datastore_id: str,
        display_name: str,
        content_config: str = 'CONTENT_REQUIRED'
    ) -> Dict[str, Any]:
        """
        Create a new datastore
        
        Args:
            datastore_id: Unique datastore identifier
            display_name: Human-readable name
            content_config: Content configuration (CONTENT_REQUIRED, NO_CONTENT, PUBLIC_WEBSITE)
        
        Returns:
            Datastore information
        """
        logger.info(f"Creating datastore: {datastore_id}")
        
        try:
            # Check if datastore already exists
            existing = await self.get_datastore(datastore_id)
            if existing:
                logger.info(f"Datastore already exists: {datastore_id}")
                return existing
            
            # Create datastore
            datastore = discoveryengine.DataStore(
                display_name=display_name,
                industry_vertical=discoveryengine.IndustryVertical.GENERIC,
                solution_types=[discoveryengine.SolutionType.SOLUTION_TYPE_SEARCH],
                content_config=getattr(
                    discoveryengine.DataStore.ContentConfig,
                    content_config
                ),
            )
            
            request = discoveryengine.CreateDataStoreRequest(
                parent=self.parent,
                data_store=datastore,
                data_store_id=datastore_id,
            )
            
            # Create datastore (long-running operation)
            operation = self.datastore_client.create_data_store(request=request)
            
            logger.info("Waiting for datastore creation to complete...")
            response = operation.result(timeout=300)
            
            logger.info(f"✓ Datastore created: {response.name}")
            
            return {
                'name': response.name,
                'display_name': response.display_name,
                'datastore_id': datastore_id,
                'create_time': response.create_time,
                'content_config': content_config
            }
            
        except Exception as e:
            logger.error(f"Failed to create datastore: {e}", exc_info=True)
            raise
    
    async def get_datastore(
        self,
        datastore_id: str
    ) -> Optional[Dict[str, Any]]:
        """Get datastore information"""
        try:
            name = f"{self.parent}/dataStores/{datastore_id}"
            
            request = discoveryengine.GetDataStoreRequest(name=name)
            response = self.datastore_client.get_data_store(request=request)
            
            return {
                'name': response.name,
                'display_name': response.display_name,
                'datastore_id': datastore_id,
                'create_time': response.create_time
            }
            
        except Exception as e:
            if 'NOT_FOUND' in str(e):
                return None
            logger.error(f"Error getting datastore: {e}")
            raise
    
    async def delete_datastore(
        self,
        datastore_id: str
    ) -> bool:
        """Delete a datastore"""
        logger.info(f"Deleting datastore: {datastore_id}")
        
        try:
            name = f"{self.parent}/dataStores/{datastore_id}"
            
            request = discoveryengine.DeleteDataStoreRequest(name=name)
            operation = self.datastore_client.delete_data_store(request=request)
            
            operation.result(timeout=300)
            
            logger.info(f"✓ Datastore deleted: {datastore_id}")
            return True
            
        except Exception as e:
            logger.error(f"Failed to delete datastore: {e}", exc_info=True)
            return False
    
    async def list_datastores(self) -> List[Dict[str, Any]]:
        """List all datastores"""
        try:
            request = discoveryengine.ListDataStoresRequest(parent=self.parent)
            
            datastores = []
            page_result = self.datastore_client.list_data_stores(request=request)
            
            for datastore in page_result:
                datastores.append({
                    'name': datastore.name,
                    'display_name': datastore.display_name,
                    'create_time': datastore.create_time
                })
            
            return datastores
            
        except Exception as e:
            logger.error(f"Failed to list datastores: {e}", exc_info=True)
            return []
    
    async def create_search_engine(
        self,
        engine_id: str,
        datastore_id: str,
        display_name: str
    ) -> Dict[str, Any]:
        """
        Create a search engine for the datastore
        
        Args:
            engine_id: Unique engine identifier
            datastore_id: Datastore to connect to
            display_name: Human-readable name
        
        Returns:
            Engine information
        """
        logger.info(f"Creating search engine: {engine_id}")
        
        try:
            # Check if engine already exists
            existing = await self.get_search_engine(engine_id)
            if existing:
                logger.info(f"Search engine already exists: {engine_id}")
                return existing
            
            datastore_name = f"{self.parent}/dataStores/{datastore_id}"
            
            engine = discoveryengine.Engine(
                display_name=display_name,
                solution_type=discoveryengine.SolutionType.SOLUTION_TYPE_SEARCH,
                search_engine_config=discoveryengine.Engine.SearchEngineConfig(
                    search_tier=discoveryengine.SearchTier.SEARCH_TIER_ENTERPRISE,
                    search_add_ons=[
                        discoveryengine.SearchAddOn.SEARCH_ADD_ON_LLM
                    ]
                ),
                data_store_ids=[datastore_id],
            )
            
            request = discoveryengine.CreateEngineRequest(
                parent=self.parent,
                engine=engine,
                engine_id=engine_id,
            )
            
            operation = self.engine_client.create_engine(request=request)
            
            logger.info("Waiting for engine creation to complete...")
            response = operation.result(timeout=600)
            
            logger.info(f"✓ Search engine created: {response.name}")
            
            return {
                'name': response.name,
                'display_name': response.display_name,
                'engine_id': engine_id,
                'create_time': response.create_time
            }
            
        except Exception as e:
            logger.error(f"Failed to create search engine: {e}", exc_info=True)
            raise
    
    async def get_search_engine(
        self,
        engine_id: str
    ) -> Optional[Dict[str, Any]]:
        """Get search engine information"""
        try:
            name = f"{self.parent}/engines/{engine_id}"
            
            request = discoveryengine.GetEngineRequest(name=name)
            response = self.engine_client.get_engine(request=request)
            
            return {
                'name': response.name,
                'display_name': response.display_name,
                'engine_id': engine_id,
                'create_time': response.create_time
            }
            
        except Exception as e:
            if 'NOT_FOUND' in str(e):
                return None
            logger.error(f"Error getting search engine: {e}")
            raise
