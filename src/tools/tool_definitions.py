"""
Tool definitions for Gemini Agent Builder
"""

from typing import Dict, List, Any
import logging

logger = logging.getLogger(__name__)


def get_sql_query_tool_definition() -> Dict[str, Any]:
    """
    Get tool definition for SQL query execution
    
    This is used by Gemini Agent Builder to understand how to use the tool
    """
    return {
        "name": "query_oracle_ebs",
        "description": (
            "Execute SQL queries against Oracle E-Business Suite database. "
            "Use this tool to retrieve financial data, supplier information, "
            "invoice details, and other EBS data. The tool automatically "
            "retrieves relevant schema information and generates appropriate SQL."
        ),
        "parameters": {
            "type": "object",
            "properties": {
                "query": {
                    "type": "string",
                    "description": (
                        "Natural language question about Oracle EBS data. "
                        "Examples: 'Show suppliers with highest AP balance', "
                        "'List overdue invoices', 'Find duplicate vendors'"
                    )
                },
                "max_results": {
                    "type": "integer",
                    "description": "Maximum number of results to return",
                    "default": 50
                }
            },
            "required": ["query"]
        }
    }


def get_direct_sql_tool_definition() -> Dict[str, Any]:
    """
    Tool definition for direct SQL execution
    
    For users who want to provide their own SQL
    """
    return {
        "name": "execute_sql",
        "description": (
            "Execute a specific SQL query against Oracle EBS. "
            "Use this when you have a pre-written SQL query to execute. "
            "Only SELECT queries are allowed."
        ),
        "parameters": {
            "type": "object",
            "properties": {
                "sql": {
                    "type": "string",
                    "description": "The SQL SELECT query to execute"
                },
                "params": {
                    "type": "object",
                    "description": "Query parameters (optional)",
                    "additionalProperties": True
                }
            },
            "required": ["sql"]
        }
    }


def get_schema_lookup_tool_definition() -> Dict[str, Any]:
    """
    Tool definition for schema lookup
    """
    return {
        "name": "lookup_schema",
        "description": (
            "Look up Oracle EBS table schema and metadata. "
            "Use this to find information about specific tables, "
            "columns, relationships, and data types."
        ),
        "parameters": {
            "type": "object",
            "properties": {
                "table_name": {
                    "type": "string",
                    "description": "Table name to look up (e.g., 'AP_SUPPLIERS')"
                },
                "include_columns": {
                    "type": "boolean",
                    "description": "Include column details",
                    "default": True
                },
                "include_relationships": {
                    "type": "boolean",
                    "description": "Include foreign key relationships",
                    "default": True
                }
            },
            "required": ["table_name"]
        }
    }


def get_all_tool_definitions() -> List[Dict[str, Any]]:
    """Get all tool definitions"""
    return [
        get_sql_query_tool_definition(),
        get_direct_sql_tool_definition(),
        get_schema_lookup_tool_definition()
    ]


# OpenAPI spec for tools
def get_openapi_spec() -> Dict[str, Any]:
    """
    Get OpenAPI specification for all tools
    
    This can be used with Gemini's function calling
    """
    return {
        "openapi": "3.0.0",
        "info": {
            "title": "Oracle EBS Query API",
            "version": "1.0.0",
            "description": "Query Oracle E-Business Suite data using natural language or SQL"
        },
        "servers": [
            {
                "url": "https://your-service.run.app",
                "description": "Production API"
            }
        ],
        "paths": {
            "/query": {
                "post": {
                    "operationId": "query_oracle_ebs",
                    "summary": "Query Oracle EBS with natural language",
                    "requestBody": {
                        "required": True,
                        "content": {
                            "application/json": {
                                "schema": {
                                    "type": "object",
                                    "properties": {
                                        "query": {"type": "string"},
                                        "max_results": {"type": "integer"}
                                    },
                                    "required": ["query"]
                                }
                            }
                        }
                    },
                    "responses": {
                        "200": {
                            "description": "Query results",
                            "content": {
                                "application/json": {
                                    "schema": {
                                        "type": "object",
                                        "properties": {
                                            "results": {"type": "array"},
                                            "row_count": {"type": "integer"},
                                            "execution_time_ms": {"type": "number"}
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            },
            "/execute_sql": {
                "post": {
                    "operationId": "execute_sql",
                    "summary": "Execute SQL directly",
                    "requestBody": {
                        "required": True,
                        "content": {
                            "application/json": {
                                "schema": {
                                    "type": "object",
                                    "properties": {
                                        "sql": {"type": "string"},
                                        "params": {"type": "object"}
                                    },
                                    "required": ["sql"]
                                }
                            }
                        }
                    },
                    "responses": {
                        "200": {
                            "description": "Query results"
                        }
                    }
                }
            },
            "/schema/{table_name}": {
                "get": {
                    "operationId": "lookup_schema",
                    "summary": "Look up table schema",
                    "parameters": [
                        {
                            "name": "table_name",
                            "in": "path",
                            "required": True,
                            "schema": {"type": "string"}
                        }
                    ],
                    "responses": {
                        "200": {
                            "description": "Table schema"
                        }
                    }
                }
            }
        }
    }
