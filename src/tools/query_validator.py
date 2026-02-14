"""
Validate SQL queries for security and correctness
"""

from typing import Dict, List, Any, Optional, Tuple
import logging
import re
import sqlparse
from sqlparse.sql import IdentifierList, Identifier, Where, Token
from sqlparse.tokens import Keyword, DML

logger = logging.getLogger(__name__)


class QueryValidator:
    """
    Validate SQL queries before execution
    
    Checks:
    - Read-only (SELECT only)
    - No dangerous operations
    - Syntax validity
    - Table/column existence
    - Query complexity limits
    """
    
    def __init__(self, connector=None):
        self.connector = connector
    
    def validate(
        self,
        sql: str,
        strict: bool = True
    ) -> Tuple[bool, List[str], List[str]]:
        """
        Validate SQL query
        
        Args:
            sql: SQL query to validate
            strict: Enable strict validation rules
        
        Returns:
            Tuple of (is_valid, errors, warnings)
        """
        errors = []
        warnings = []
        
        # Parse SQL
        try:
            parsed = sqlparse.parse(sql)
            if not parsed:
                errors.append("Failed to parse SQL")
                return False, errors, warnings
        except Exception as e:
            errors.append(f"SQL parsing error: {str(e)}")
            return False, errors, warnings
        
        statement = parsed[0]
        
        # Check if read-only
        if not self._is_readonly(statement):
            errors.append("Only SELECT queries are allowed")
        
        # Check for dangerous patterns
        dangerous = self._check_dangerous_patterns(sql)
        if dangerous:
            errors.extend(dangerous)
        
        # Check complexity
        if strict:
            complexity_issues = self._check_complexity(statement)
            if complexity_issues:
                warnings.extend(complexity_issues)
        
        # Check for common mistakes
        mistakes = self._check_common_mistakes(statement)
        if mistakes:
            warnings.extend(mistakes)
        
        is_valid = len(errors) == 0
        
        return is_valid, errors, warnings
    
    def _is_readonly(self, statement) -> bool:
        """Check if statement is read-only"""
        first_token = statement.token_first(skip_ws=True, skip_cm=True)
        
        if first_token is None:
            return False
        
        # Allow SELECT and WITH (CTE)
        if first_token.ttype is DML:
            return first_token.value.upper() in ('SELECT',)
        
        if first_token.ttype is Keyword:
            return first_token.value.upper() == 'WITH'
        
        return False
    
    def _check_dangerous_patterns(self, sql: str) -> List[str]:
        """Check for dangerous SQL patterns"""
        errors = []
        
        sql_upper = sql.upper()
        
        # Forbidden keywords
        forbidden = [
            'DROP', 'DELETE', 'TRUNCATE', 'INSERT', 'UPDATE', 'MERGE',
            'ALTER', 'CREATE', 'GRANT', 'REVOKE',
            'COMMIT', 'ROLLBACK', 'SAVEPOINT',
            'EXECUTE', 'EXEC', 'DBMS_'
        ]
        
        for keyword in forbidden:
            if re.search(r'\b' + keyword + r'\b', sql_upper):
                errors.append(f"Forbidden keyword detected: {keyword}")
        
        # Check for SQL injection patterns
        injection_patterns = [
            r";\s*DROP",
            r";\s*DELETE",
            r"--.*DROP",
            r"/\*.*DROP.*\*/",
            r"UNION.*SELECT.*FROM.*DUAL"
        ]
        
        for pattern in injection_patterns:
            if re.search(pattern, sql_upper):
                errors.append(f"Potential SQL injection pattern detected")
                break
        
        return errors
    
    def _check_complexity(self, statement) -> List[str]:
        """Check query complexity"""
        warnings = []
        
        sql = str(statement)
        
        # Count JOINs
        join_count = len(re.findall(r'\bJOIN\b', sql, re.IGNORECASE))
        if join_count > 10:
            warnings.append(f"Query has {join_count} JOINs (limit: 10)")
        
        # Count subqueries
        subquery_count = sql.count('(SELECT')
        if subquery_count > 5:
            warnings.append(f"Query has {subquery_count} subqueries (limit: 5)")
        
        # Check for CROSS JOIN
        if re.search(r'\bCROSS\s+JOIN\b', sql, re.IGNORECASE):
            warnings.append("CROSS JOIN detected - may produce large result set")
        
        # Check for missing WHERE on large tables
        large_tables = ['AP_INVOICES_ALL', 'AR_PAYMENT_SCHEDULES_ALL', 'GL_JE_LINES']
        for table in large_tables:
            if table in sql.upper() and 'WHERE' not in sql.upper():
                warnings.append(f"Query on large table {table} without WHERE clause")
        
        return warnings
    
    def _check_common_mistakes(self, statement) -> List[str]:
        """Check for common SQL mistakes"""
        warnings = []
        
        sql = str(statement)
        
        # Check for SELECT *
        if re.search(r'SELECT\s+\*', sql, re.IGNORECASE):
            warnings.append("Using SELECT * - consider specifying columns")
        
        # Check for DISTINCT without need
        if 'DISTINCT' in sql.upper() and 'GROUP BY' in sql.upper():
            warnings.append("Both DISTINCT and GROUP BY used - may be redundant")
        
        # Check for OR in WHERE clause (can prevent index usage)
        if re.search(r'WHERE.*\bOR\b', sql, re.IGNORECASE):
            warnings.append("OR in WHERE clause may prevent index usage")
        
        return warnings
    
    async def validate_tables_exist(
        self,
        sql: str
    ) -> Tuple[bool, List[str]]:
        """
        Validate that all tables in query exist
        
        Requires connector to be set
        """
        if not self.connector:
            return True, ["Cannot validate tables - no connector"]
        
        # Extract table names
        tables = self._extract_table_names(sql)
        
        errors = []
        for table in tables:
            # Query to check if table exists
            check_sql = """
                SELECT COUNT(*) as cnt
                FROM all_tables
                WHERE owner || '.' || table_name = :table_name
                OR table_name = :table_only
            """
            
            table_only = table.split('.')[-1]
            
            result = await self.connector.execute_query(
                check_sql,
                params={'table_name': table.upper(), 'table_only': table_only.upper()},
                description="validate_table"
            )
            
            if result.success and result.rows:
                if result.rows[0]['CNT'] == 0:
                    errors.append(f"Table does not exist: {table}")
            else:
                errors.append(f"Failed to validate table: {table}")
        
        return len(errors) == 0, errors
    
    def _extract_table_names(self, sql: str) -> List[str]:
        """Extract table names from SQL"""
        parsed = sqlparse.parse(sql)[0]
        
        tables = []
        from_seen = False
        
        for token in parsed.tokens:
            if from_seen:
                if isinstance(token, IdentifierList):
                    for identifier in token.get_identifiers():
                        tables.append(identifier.get_real_name())
                elif isinstance(token, Identifier):
                    tables.append(token.get_real_name())
                from_seen = False
            
            if token.ttype is Keyword and token.value.upper() in ('FROM', 'JOIN'):
                from_seen = True
        
        return tables
