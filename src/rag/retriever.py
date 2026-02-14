"""
Retrieve schema context from Vertex AI Search for query generation
"""

from typing import Dict, List, Any, Optional
import logging
from google.cloud import discoveryengine_v1beta as discoveryengine

logger = logging.getLogger(__name__)


class SchemaRetriever:
    """
    Retrieve relevant schema information for SQL generation
    
    Uses Vertex AI Search to find relevant tables, columns,
    and relationships based on natural language queries
    """
    
    def __init__(
        self,
        project_id: str,
        location: str = 'global',
        engine_id: str = None
    ):
        self.project_id = project_id
        self.location = location
        self.engine_id = engine_id
        
        self.client = discoveryengine.SearchServiceClient()
        
        if engine_id:
            self.serving_config = (
                f"projects/{project_id}/locations/{location}/"
                f"collections/default_collection/engines/{engine_id}/"
                f"servingConfigs/default_config"
            )
        
        logger.info(f"SchemaRetriever initialized for engine: {engine_id}")
    
    async def retrieve_schema_context(
        self,
        query: str,
        max_results: int = 5,
        engine_id: Optional[str] = None
    ) -> List[Dict[str, Any]]:
        """
        Retrieve relevant schema context for a query
        
        Args:
            query: Natural language query
            max_results: Maximum number of results to return
            engine_id: Engine ID (uses default if not provided)
        
        Returns:
            List of relevant schema documents
        """
        eng_id = engine_id or self.engine_id
        if not eng_id:
            raise ValueError("engine_id must be provided")
        
        serving_config = (
            f"projects/{self.project_id}/locations/{self.location}/"
            f"collections/default_collection/engines/{eng_id}/"
            f"servingConfigs/default_config"
        )
        
        logger.info(f"Retrieving schema context for query: {query}")
        
        try:
            # Prepare search request
            request = discoveryengine.SearchRequest(
                serving_config=serving_config,
                query=query,
                page_size=max_results,
                query_expansion_spec=discoveryengine.SearchRequest.QueryExpansionSpec(
                    condition=discoveryengine.SearchRequest.QueryExpansionSpec.Condition.AUTO
                ),
                spell_correction_spec=discoveryengine.SearchRequest.SpellCorrectionSpec(
                    mode=discoveryengine.SearchRequest.SpellCorrectionSpec.Mode.AUTO
                )
            )
            
            # Execute search
            response = self.client.search(request=request)
            
            # Extract results
            results = []
            for result in response.results:
                doc = result.document
                
                # Extract structured data
                struct_data = {}
                if doc.struct_data:
                    struct_data = dict(doc.struct_data)
                
                # Extract content
                content = ""
                if doc.content:
                    content = doc.content.raw_bytes.decode('utf-8') if doc.content.raw_bytes else ""
                
                results.append({
                    'id': doc.id,
                    'name': doc.name,
                    'struct_data': struct_data,
                    'content': content,
                    'relevance_score': getattr(result, 'relevance_score', None)
                })
            
            logger.info(f"Retrieved {len(results)} schema documents")
            
            return results
            
        except Exception as e:
            logger.error(f"Schema retrieval failed: {e}", exc_info=True)
            return []
    
    async def get_table_schema(
        self,
        table_name: str,
        engine_id: Optional[str] = None
    ) -> Optional[Dict[str, Any]]:
        """
        Get schema for a specific table
        
        Args:
            table_name: Table name (can be with or without schema prefix)
            engine_id: Engine ID
        
        Returns:
            Table schema information or None
        """
        # Search for specific table
        query = f"table: {table_name}"
        results = await self.retrieve_schema_context(query, max_results=1, engine_id=engine_id)
        
        if results:
            return results[0]
        return None
    
    async def find_related_tables(
        self,
        concepts: List[str],
        max_results: int = 10,
        engine_id: Optional[str] = None
    ) -> List[Dict[str, Any]]:
        """
        Find tables related to business concepts
        
        Args:
            concepts: List of business concepts (e.g., ["supplier", "invoice"])
            max_results: Maximum results
            engine_id: Engine ID
        
        Returns:
            List of related tables
        """
        # Build query from concepts
        query = " ".join(concepts)
        
        return await self.retrieve_schema_context(
            query,
            max_results=max_results,
            engine_id=engine_id
        )


### 4.4 Context Formatter

**File: `src/rag/context_formatter.py`**

