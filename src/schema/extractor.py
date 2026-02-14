"""
Extract schema metadata from Oracle E-Business Suite
"""

from typing import Dict, List, Any, Optional, Set
import asyncio
import logging
from dataclasses import dataclass, field, asdict
from datetime import datetime
import re

logger = logging.getLogger(__name__)


@dataclass
class ColumnMetadata:
    """Column metadata"""
    name: str
    data_type: str
    nullable: bool
    max_length: Optional[int] = None
    precision: Optional[int] = None
    scale: Optional[int] = None
    default_value: Optional[str] = None
    comments: Optional[str] = None
    is_primary_key: bool = False
    is_foreign_key: bool = False
    foreign_key_ref: Optional[str] = None
    
    def to_dict(self) -> Dict[str, Any]:
        return {k: v for k, v in asdict(self).items() if v is not None}


@dataclass
class IndexMetadata:
    """Index metadata"""
    name: str
    columns: List[str]
    is_unique: bool
    is_primary: bool
    
    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class TableMetadata:
    """Table metadata"""
    owner: str
    name: str
    table_type: str
    comments: Optional[str] = None
    columns: List[ColumnMetadata] = field(default_factory=list)
    primary_key: Optional[List[str]] = None
    foreign_keys: List[Dict[str, Any]] = field(default_factory=list)
    indexes: List[IndexMetadata] = field(default_factory=list)
    row_count: Optional[int] = None
    last_analyzed: Optional[datetime] = None
    related_tables: Set[str] = field(default_factory=set)
    
    def to_dict(self) -> Dict[str, Any]:
        d = asdict(self)
        d['columns'] = [col.to_dict() for col in self.columns]
        d['indexes'] = [idx.to_dict() for idx in self.indexes]
        d['related_tables'] = list(self.related_tables)
        if self.last_analyzed:
            d['last_analyzed'] = self.last_analyzed.isoformat()
        return d


class SchemaExtractor:
    """
    Extract comprehensive schema metadata from Oracle EBS
    
    Extracts:
    - Table definitions
    - Column metadata
    - Primary/foreign keys
    - Indexes
    - Comments/documentation
    - Relationships between tables
    """
    
    def __init__(self, connector):
        self.connector = connector
        self.extracted_tables: Dict[str, TableMetadata] = {}
    
    async def extract_schema(
        self,
        schemas: List[str] = ['APPS'],
        table_patterns: Optional[List[str]] = None,
        include_row_counts: bool = True
    ) -> Dict[str, TableMetadata]:
        """
        Extract schema metadata
        
        Args:
            schemas: List of schema owners to extract
            table_patterns: List of table name patterns (e.g., 'AP_%', 'AR_%')
            include_row_counts: Whether to include row counts (can be slow)
        
        Returns:
            Dictionary of table metadata keyed by owner.table_name
        """
        logger.info(
            f"Extracting schema metadata for schemas: {schemas}, "
            f"patterns: {table_patterns}"
        )
        
        start_time = datetime.now()
        
        # Get table list
        tables = await self._get_tables(schemas, table_patterns)
        logger.info(f"Found {len(tables)} tables to process")
        
        # Extract metadata for each table
        for owner, table_name in tables:
            try:
                metadata = await self._extract_table_metadata(
                    owner,
                    table_name,
                    include_row_counts
                )
                key = f"{owner}.{table_name}"
                self.extracted_tables[key] = metadata
                
            except Exception as e:
                logger.error(
                    f"Failed to extract metadata for {owner}.{table_name}: {e}",
                    exc_info=True
                )
        
        # Build relationships
        await self._build_relationships()
        
        elapsed = (datetime.now() - start_time).total_seconds()
        logger.info(
            f"Schema extraction complete: {len(self.extracted_tables)} tables "
            f"in {elapsed:.1f}s"
        )
        
        return self.extracted_tables
    
    async def _get_tables(
        self,
        schemas: List[str],
        patterns: Optional[List[str]]
    ) -> List[tuple[str, str]]:
        """Get list of tables matching criteria"""
        # Build WHERE clause
        where_clauses = []
        where_clauses.append(
            f"owner IN ({','.join(f\"'{s}'\" for s in schemas)})"
        )
        
        if patterns:
            pattern_clauses = []
            for pattern in patterns:
                pattern_clauses.append(f"table_name LIKE '{pattern}'")
            where_clauses.append(f"({' OR '.join(pattern_clauses)})")
        
        sql = f"""
            SELECT owner, table_name
            FROM all_tables
            WHERE {' AND '.join(where_clauses)}
            ORDER BY owner, table_name
        """
        
        result = await self.connector.execute_query(
            sql,
            description="get_tables"
        )
        
        if not result.success:
            raise Exception(f"Failed to get table list: {result.error}")
        
        return [(row['OWNER'], row['TABLE_NAME']) for row in result.rows]
    
    async def _extract_table_metadata(
        self,
        owner: str,
        table_name: str,
        include_row_count: bool
    ) -> TableMetadata:
        """Extract metadata for a single table"""
        logger.debug(f"Extracting metadata for {owner}.{table_name}")
        
        # Get table comments
        table_comments = await self._get_table_comments(owner, table_name)
        
        # Get columns
        columns = await self._get_columns(owner, table_name)
        
        # Get primary key
        primary_key = await self._get_primary_key(owner, table_name)
        
        # Get foreign keys
        foreign_keys = await self._get_foreign_keys(owner, table_name)
        
        # Get indexes
        indexes = await self._get_indexes(owner, table_name)
        
        # Get row count (optional, can be slow)
        row_count = None
        last_analyzed = None
        if include_row_count:
            row_count, last_analyzed = await self._get_row_count(owner, table_name)
        
        metadata = TableMetadata(
            owner=owner,
            name=table_name,
            table_type='TABLE',
            comments=table_comments,
            columns=columns,
            primary_key=primary_key,
            foreign_keys=foreign_keys,
            indexes=indexes,
            row_count=row_count,
            last_analyzed=last_analyzed
        )
        
        return metadata
    
    async def _get_table_comments(
        self,
        owner: str,
        table_name: str
    ) -> Optional[str]:
        """Get table comments"""
        sql = """
            SELECT comments
            FROM all_tab_comments
            WHERE owner = :owner
            AND table_name = :table_name
        """
        
        result = await self.connector.execute_query(
            sql,
            params={'owner': owner, 'table_name': table_name},
            description="get_table_comments"
        )
        
        if result.success and result.rows:
            return result.rows[0].get('COMMENTS')
        return None
    
    async def _get_columns(
        self,
        owner: str,
        table_name: str
    ) -> List[ColumnMetadata]:
        """Get column metadata"""
        sql = """
            SELECT 
                c.column_name,
                c.data_type,
                c.nullable,
                c.data_length,
                c.data_precision,
                c.data_scale,
                c.data_default,
                cc.comments
            FROM all_tab_columns c
            LEFT JOIN all_col_comments cc 
                ON c.owner = cc.owner 
                AND c.table_name = cc.table_name
                AND c.column_name = cc.column_name
            WHERE c.owner = :owner
            AND c.table_name = :table_name
            ORDER BY c.column_id
        """
        
        result = await self.connector.execute_query(
            sql,
            params={'owner': owner, 'table_name': table_name},
            description="get_columns"
        )
        
        if not result.success:
            raise Exception(f"Failed to get columns: {result.error}")
        
        columns = []
        for row in result.rows:
            col = ColumnMetadata(
                name=row['COLUMN_NAME'],
                data_type=row['DATA_TYPE'],
                nullable=row['NULLABLE'] == 'Y',
                max_length=row.get('DATA_LENGTH'),
                precision=row.get('DATA_PRECISION'),
                scale=row.get('DATA_SCALE'),
                default_value=row.get('DATA_DEFAULT'),
                comments=row.get('COMMENTS')
            )
            columns.append(col)
        
        return columns
    
    async def _get_primary_key(
        self,
        owner: str,
        table_name: str
    ) -> Optional[List[str]]:
        """Get primary key columns"""
        sql = """
            SELECT cols.column_name
            FROM all_constraints cons
            JOIN all_cons_columns cols
                ON cons.owner = cols.owner
                AND cons.constraint_name = cols.constraint_name
            WHERE cons.owner = :owner
            AND cons.table_name = :table_name
            AND cons.constraint_type = 'P'
            ORDER BY cols.position
        """
        
        result = await self.connector.execute_query(
            sql,
            params={'owner': owner, 'table_name': table_name},
            description="get_primary_key"
        )
        
        if result.success and result.rows:
            return [row['COLUMN_NAME'] for row in result.rows]
        return None
    
    async def _get_foreign_keys(
        self,
        owner: str,
        table_name: str
    ) -> List[Dict[str, Any]]:
        """Get foreign key constraints"""
        sql = """
            SELECT 
                cons.constraint_name,
                cols.column_name,
                r_cons.owner as ref_owner,
                r_cons.table_name as ref_table,
                r_cols.column_name as ref_column
            FROM all_constraints cons
            JOIN all_cons_columns cols
                ON cons.owner = cols.owner
                AND cons.constraint_name = cols.constraint_name
            JOIN all_constraints r_cons
                ON cons.r_owner = r_cons.owner
                AND cons.r_constraint_name = r_cons.constraint_name
            JOIN all_cons_columns r_cols
                ON r_cons.owner = r_cols.owner
                AND r_cons.constraint_name = r_cols.constraint_name
                AND cols.position = r_cols.position
            WHERE cons.owner = :owner
            AND cons.table_name = :table_name
            AND cons.constraint_type = 'R'
            ORDER BY cons.constraint_name, cols.position
        """
        
        result = await self.connector.execute_query(
            sql,
            params={'owner': owner, 'table_name': table_name},
            description="get_foreign_keys"
        )
        
        if not result.success:
            return []
        
        # Group by constraint name
        fks = {}
        for row in result.rows:
            fk_name = row['CONSTRAINT_NAME']
            if fk_name not in fks:
                fks[fk_name] = {
                    'constraint_name': fk_name,
                    'columns': [],
                    'ref_table': f"{row['REF_OWNER']}.{row['REF_TABLE']}",
                    'ref_columns': []
                }
            fks[fk_name]['columns'].append(row['COLUMN_NAME'])
            fks[fk_name]['ref_columns'].append(row['REF_COLUMN'])
        
        return list(fks.values())
    
    async def _get_indexes(
        self,
        owner: str,
        table_name: str
    ) -> List[IndexMetadata]:
        """Get index metadata"""
        sql = """
            SELECT 
                i.index_name,
                i.uniqueness,
                LISTAGG(ic.column_name, ',') 
                    WITHIN GROUP (ORDER BY ic.column_position) as columns
            FROM all_indexes i
            JOIN all_ind_columns ic
                ON i.owner = ic.index_owner
                AND i.index_name = ic.index_name
            WHERE i.owner = :owner
            AND i.table_name = :table_name
            GROUP BY i.index_name, i.uniqueness
            ORDER BY i.index_name
        """
        
        result = await self.connector.execute_query(
            sql,
            params={'owner': owner, 'table_name': table_name},
            description="get_indexes"
        )
        
        if not result.success:
            return []
        
        indexes = []
        for row in result.rows:
            idx = IndexMetadata(
                name=row['INDEX_NAME'],
                columns=row['COLUMNS'].split(','),
                is_unique=row['UNIQUENESS'] == 'UNIQUE',
                is_primary=False  # Would need to check constraints
            )
            indexes.append(idx)
        
        return indexes
    
    async def _get_row_count(
        self,
        owner: str,
        table_name: str
    ) -> tuple[Optional[int], Optional[datetime]]:
        """Get row count from statistics"""
        # Use statistics if available (much faster than COUNT(*))
        sql = """
            SELECT num_rows, last_analyzed
            FROM all_tables
            WHERE owner = :owner
            AND table_name = :table_name
        """
        
        result = await self.connector.execute_query(
            sql,
            params={'owner': owner, 'table_name': table_name},
            description="get_row_count"
        )
        
        if result.success and result.rows:
            row = result.rows[0]
            return row.get('NUM_ROWS'), row.get('LAST_ANALYZED')
        
        return None, None
    
    async def _build_relationships(self) -> None:
        """Build relationships between tables based on foreign keys"""
        for table_key, metadata in self.extracted_tables.items():
            for fk in metadata.foreign_keys:
                ref_table = fk['ref_table']
                # Add relationship both ways
                metadata.related_tables.add(ref_table)
                if ref_table in self.extracted_tables:
                    self.extracted_tables[ref_table].related_tables.add(table_key)
        
        logger.info("Built table relationships")
    
    def get_module_tables(self, module: str) -> Dict[str, TableMetadata]:
        """
        Get tables for a specific EBS module
        
        Args:
            module: Module prefix (e.g., 'AP', 'AR', 'GL')
        
        Returns:
            Dictionary of table metadata for the module
        """
        module_prefix = f"APPS.{module}_"
        return {
            k: v for k, v in self.extracted_tables.items()
            if k.startswith(module_prefix)
        }
    
    def get_table_summary(self) -> Dict[str, Any]:
        """Get summary statistics of extracted schema"""
        modules = {}
        total_columns = 0
        total_rows = 0
        
        for table_key, metadata in self.extracted_tables.items():
            # Extract module prefix
            parts = metadata.name.split('_')
            if len(parts) > 1:
                module = parts[0]
                if module not in modules:
                    modules[module] = 0
                modules[module] += 1
            
            total_columns += len(metadata.columns)
            if metadata.row_count:
                total_rows += metadata.row_count
        
        return {
            'total_tables': len(self.extracted_tables),
            'total_columns': total_columns,
            'total_rows_approximate': total_rows,
            'modules': modules,
            'tables_by_module': {
                module: count
                for module, count in sorted(
                    modules.items(),
                    key=lambda x: x[1],
                    reverse=True
                )
            }
        }
