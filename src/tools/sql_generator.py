"""
SQL generation tool using RAG schema context
"""

from typing import Dict, List, Any, Optional
import logging
from google.cloud import aiplatform
from vertexai.generative_models import GenerativeModel, Part, Tool, FunctionDeclaration

from ..rag.retriever import SchemaRetriever
from ..rag.context_formatter import ContextFormatter
from ..connector.oracle_connector import OracleEBSConnector

logger = logging.getLogger(__name__)


class SQLGenerator:
    """
    Generate SQL queries using LLM with RAG schema context
    
    Process:
    1. Retrieve relevant schema from Vertex AI Search
    2. Format schema context
    3. Generate SQL using Gemini
    4. Validate generated SQL
    5. Return SQL and explanation
    """
    
    def __init__(
        self,
        connector: OracleEBSConnector,
        retriever: SchemaRetriever,
        model_name: str = "gemini-2.0-flash-001"
    ):
        self.connector = connector
        self.retriever = retriever
        self.formatter = ContextFormatter()
        self.model_name = model_name
        self.model = GenerativeModel(model_name)
        
        logger.info(f"SQLGenerator initialized with model: {model_name}")
    
    async def generate_sql(
        self,
        user_query: str,
        max_schema_results: int = 5
    ) -> Dict[str, Any]:
        """
        Generate SQL from natural language query
        
        Args:
            user_query: Natural language question
            max_schema_results: Maximum schema documents to retrieve
        
        Returns:
            Dictionary with SQL, explanation, and metadata
        """
        logger.info(f"Generating SQL for query: {user_query}")
        
        try:
            # Step 1: Retrieve relevant schema
            logger.debug("Retrieving schema context...")
            schema_docs = await self.retriever.retrieve_schema_context(
                user_query,
                max_results=max_schema_results
            )
            
            if not schema_docs:
                return {
                    'success': False,
                    'error': 'No relevant schema found for query'
                }
            
            # Step 2: Format schema context
            schema_context = self.formatter.format_for_prompt(schema_docs)
            
            # Step 3: Create prompt
            prompt = self.formatter.create_sql_generation_prompt(
                user_query,
                schema_context
            )
            
            # Step 4: Generate SQL with Gemini
            logger.debug("Generating SQL with Gemini...")
            response = self.model.generate_content(prompt)
            
            # Step 5: Extract SQL from response
            sql = self.formatter.extract_sql_from_response(response.text)
            
            if not sql:
                return {
                    'success': False,
                    'error': 'Failed to extract SQL from model response',
                    'raw_response': response.text
                }
            
            # Step 6: Validate SQL
            is_valid, validation_error = await self._validate_sql(sql)
            
            return {
                'success': is_valid,
                'sql': sql,
                'explanation': response.text,
                'schema_context': schema_docs,
                'validation_error': validation_error,
                'model': self.model_name
            }
            
        except Exception as e:
            logger.error(f"SQL generation failed: {e}", exc_info=True)
            return {
                'success': False,
                'error': str(e)
            }
    
    async def _validate_sql(
        self,
        sql: str
    ) -> tuple[bool, Optional[str]]:
        """Validate generated SQL"""
        # Check if read-only
        if not self.connector._is_readonly_query(sql):
            return False, "Generated SQL is not read-only"
        
        # Try to explain plan (doesn't execute)
        try:
            explain_sql = f"EXPLAIN PLAN FOR {sql}"
            result = await self.connector.execute_query(
                explain_sql,
                description="validate_sql"
            )
            
            if not result.success:
                return False, result.error
            
            return True, None
            
        except Exception as e:
            return False, str(e)
    
    async def generate_and_execute(
        self,
        user_query: str
    ) -> Dict[str, Any]:
        """Generate SQL and execute it"""
        # Generate SQL
        gen_result = await self.generate_sql(user_query)
        
        if not gen_result['success']:
            return gen_result
        
        # Execute SQL
        logger.info("Executing generated SQL...")
        exec_result = await self.connector.execute_query(
            gen_result['sql'],
            description="generated_query"
        )
        
        return {
            **gen_result,
            'execution_result': exec_result.to_dict()
        }
