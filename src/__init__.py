"""
Oracle EBS + Gemini Enterprise Integration
Production-ready integration for querying Oracle E-Business Suite using Google Gemini with RAG
"""

__version__ = "1.0.0"
__author__ = "Your Name"
__email__ = "your.email@example.com"

from .connector.oracle_connector import OracleEBSConnector, ConnectionConfig, QueryResult
from .rag.retriever import SchemaRetriever
from .rag.context_formatter import ContextFormatter
from .tools.sql_generator import SQLGenerator
from .tools.query_validator import QueryValidator
from .tools.result_formatter import ResultFormatter

__all__ = [
    "OracleEBSConnector",
    "ConnectionConfig",
    "QueryResult",
    "SchemaRetriever",
    "ContextFormatter",
    "SQLGenerator",
    "QueryValidator",
    "ResultFormatter",
]
