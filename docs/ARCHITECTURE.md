# Architecture

System architecture for Oracle EBS + Gemini Enterprise Integration.

## Overview

This system enables natural language querying of Oracle E-Business Suite using Google Gemini with RAG (Retrieval-Augmented Generation) for schema context.

## High-Level Architecture

```
┌──────────────┐
│     User     │
└──────┬───────┘
       │ Natural Language Query
       ▼
┌─────────────────────────────────────────────────────────┐
│             Gemini Agent (Optional)                     │
│  ┌──────────────────────────────────────────────────┐  │
│  │           SQL Generator Tool                     │  │
│  └──────────────────┬───────────────────────────────┘  │
└───────────────────────┼──────────────────────────────────┘
                        │
       ┌────────────────┴────────────────┐
       │                                 │
       ▼                                 ▼
┌────────────────┐              ┌──────────────────┐
│  Vertex AI     │              │  Oracle EBS      │
│  Search (RAG)  │              │  Connector       │
│                │              │                  │
│ • Schema Index │              │ • Conn Pooling   │
│ • Semantic     │              │ • Query Exec     │
│   Search       │              │ • Validation     │
└────────────────┘              └────────┬─────────┘
                                         │
                                         ▼
                                ┌────────────────┐
                                │  Oracle EBS    │
                                │  Database      │
                                └────────────────┘
```

## Component Details

### 1. Oracle EBS Connector

**Purpose:** Secure, production-ready database connectivity

**Features:**
- Connection pooling (5-20 connections)
- Automatic retry with exponential backoff
- Read-only enforcement
- Query timeout protection
- Health monitoring

**Key Classes:**
- `OracleEBSConnector` - Main connector class
- `ConnectionConfig` - Configuration management
- `QueryResult` - Query result encapsulation
- `ConnectionPoolManager` - Advanced pool management

**Design Patterns:**
- Async/await for non-blocking I/O
- Context manager for resource cleanup
- Factory pattern for connector creation

### 2. Schema Management

**Purpose:** Extract and enrich Oracle EBS schema metadata

**Components:**

**a. Schema Extractor**
- Extracts tables, columns, constraints
- Retrieves relationships (FKs)
- Collects statistics (row counts)
- Discovers indexes

**b. Schema Enricher**
- Adds business context
- Infers meaning from naming conventions
- Maps to business concepts
- Generates documentation

**c. Schema Exporter**
- Exports to JSONL (for Vertex AI Search)
- Generates JSON (for programmatic access)
- Creates Markdown docs (for humans)

### 3. RAG System (Vertex AI Search)

**Purpose:** Semantic search over schema metadata

**Components:**

**a. Datastore Manager**
- Creates/manages Vertex AI datastores
- Configures search engines
- Monitors datastore health

**b. Ingestion Pipeline**
- Uploads schema JSONL to GCS
- Imports into Vertex AI Search
- Handles incremental updates

**c. Schema Retriever**
- Semantic search for relevant tables
- Ranks by relevance
- Returns top-N results

**d. Context Formatter**
- Formats schema for LLM prompts
- Includes columns, relationships, examples
- Optimizes for token efficiency

### 4. SQL Generation Tools

**Purpose:** Generate and validate SQL queries

**Components:**

**a. SQL Generator**
- Retrieves schema context via RAG
- Formats prompt for Gemini
- Generates SQL query
- Validates generated SQL

**b. Query Validator**
- Checks read-only compliance
- Detects dangerous patterns
- Validates syntax
- Assesses complexity
- Verifies table/column existence

**c. Result Formatter**
- Formats results as tables
- Creates natural language summaries
- Exports to JSON/CSV
- Generates visualizations

### 5. Monitoring & Observability

**Purpose:** Track performance and issues

**Components:**
- OpenTelemetry instrumentation
- Query metrics collection
- Health checks
- Structured logging

## Data Flow

### Query Execution Flow

```
1. User Query (Natural Language)
   ↓
2. Schema Retrieval (Vertex AI Search)
   • Semantic search for relevant tables
   • Retrieve top 5 schema documents
   ↓
3. Context Formatting
   • Format schema for prompt
   • Include relationships
   ↓
4. SQL Generation (Gemini)
   • Send formatted prompt
   • Generate SQL query
   ↓
5. SQL Validation
   • Check read-only
   • Validate syntax
   • EXPLAIN PLAN test
   ↓
6. Query Execution (Oracle)
   • Get connection from pool
   • Execute query
   • Fetch results
   ↓
7. Result Formatting
   • Convert to JSON
   • Generate summary
   • Format as table
   ↓
8. Return to User
```

### Schema Update Flow

```
1. Extract Schema
   • Connect to Oracle EBS
   • Query metadata views
   • Extract tables/columns/relationships
   ↓
2. Enrich Metadata
   • Add business context
   • Infer descriptions
   • Map concepts
   ↓
3. Export to JSONL
   • Format for Vertex AI Search
   • Include searchable content
   ↓
4. Upload to GCS
   • Stage files in bucket
   ↓
5. Import to Vertex AI Search
   • Trigger import operation
   • Wait for completion
   • Verify import
   ↓
6. Schema Available for RAG
```

## Security Architecture

### Defense in Depth

**Layer 1: Network**
- SSL/TLS for Oracle connections
- Oracle Wallet support
- VPC/firewall rules

**Layer 2: Authentication**
- Service account credentials (GCP)
- Database user credentials (Oracle)
- No credentials in code

**Layer 3: Authorization**
- Read-only database user
- Minimal GCP IAM permissions
- Schema-level access control

**Layer 4: Query Validation**
- SELECT-only enforcement
- SQL injection prevention
- Dangerous pattern detection
- Query complexity limits

**Layer 5: Audit & Monitoring**
- All queries logged
- Failed attempts tracked
- Anomaly detection

## Scalability

### Horizontal Scaling

**Connection Pool:**
- Configurable size (5-20 connections)
- Auto-scaling based on load
- Connection recycling

**RAG System:**
- Vertex AI Search handles scale
- Caching of schema metadata
- CDN for documentation

**Compute:**
- Stateless design (easy to replicate)
- Async I/O (high concurrency)
- Cloud Run/GKE deployment

### Performance Optimization

**Query Execution:**
- Connection pooling
- Prefetch rows (100 rows at a time)
- Result streaming for large datasets
- Query timeout protection

**RAG Retrieval:**
- Semantic search (fast)
- Limited to top-N results
- Cached schema metadata

**SQL Generation:**
- Use fast Gemini model (Flash)
- Prompt optimization
- Response streaming

## Failure Handling

### Retry Logic

**Oracle Queries:**
- 3 retry attempts
- Exponential backoff
- Only retry transient errors

**GCP API Calls:**
- Built-in retry (gRPC)
- Circuit breaker pattern
- Graceful degradation

### Health Monitoring

**Continuous Checks:**
- Database connectivity
- Connection pool health
- Query performance
- GCP service availability

**Alerting:**
- Health check failures
- High error rates
- Slow queries
- Pool exhaustion

## Technology Stack

**Python:**
- python-oracledb (Oracle driver)
- google-cloud-aiplatform (Vertex AI)
- google-cloud-discoveryengine (RAG)
- asyncio (async I/O)

**Oracle:**
- Oracle E-Business Suite R12+
- Oracle Database 19c+
- SQL*Net protocol

**Google Cloud:**
- Vertex AI (Gemini models)
- Vertex AI Search (RAG)
- Cloud Storage (staging)
- Cloud Logging (monitoring)

## Deployment Options

### 1. Cloud Run (Recommended)
- Serverless, auto-scaling
- Pay-per-use
- Easy deployment

### 2. Google Kubernetes Engine (GKE)
- Full control
- Advanced orchestration
- Multi-region deployment

### 3. Compute Engine
- VM-based deployment
- Traditional architecture
- Full OS access

### 4. Local Development
- Docker Compose
- For testing and development
- Matches production environment

## Future Enhancements

**Planned:**
- Query result caching
- Multi-model support (GPT-4, Claude)
- Advanced visualization
- Query optimization suggestions
- Multi-tenant support

**Under Consideration:**
- Write operation support (with approval workflow)
- Real-time schema synchronization
- Federated queries across systems
- Natural language result explanations
