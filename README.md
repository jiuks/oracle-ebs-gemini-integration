# Oracle EBS + Gemini Enterprise Integration

Production-ready integration for querying Oracle E-Business Suite using Google Gemini with RAG (Retrieval-Augmented Generation).

**Version:** 1.0.0  
**Date:** February 14, 2026  
**Approach:** Option C - RAG + Schema Context (Federated Connector)

## Features

- **RAG-Enhanced SQL Generation**: Uses Vertex AI Search to retrieve relevant schema context
- **Production-Ready Oracle Connector**: Connection pooling, retry logic, read-only enforcement
- **Natural Language to SQL**: Ask questions in plain English, get accurate SQL queries
- **Comprehensive Schema Management**: Extract, enrich, and document Oracle EBS schemas
- **Security First**: Read-only queries, SQL injection prevention, query validation
- **Enterprise Monitoring**: OpenTelemetry integration, comprehensive logging
- **Example Implementations**: Supplier balance, overdue invoices, duplicate detection

## Architecture

```
User Query → Vertex AI Search (RAG) → Schema Context → Gemini → SQL → Oracle EBS → Results
```

**Components:**
1. **Oracle Connector**: Secure, pooled connection to Oracle EBS
2. **Schema Extractor**: Extracts table/column metadata with relationships
3. **RAG System**: Vertex AI Search indexes schema for semantic retrieval
4. **SQL Generator**: Gemini generates SQL using retrieved schema context
5. **Query Validator**: Validates SQL for security and correctness
6. **Result Formatter**: Formats results for presentation

## Quick Start

### Prerequisites

- Python 3.10+
- Oracle EBS database access (read-only recommended)
- Google Cloud Platform project with:
  - Vertex AI API enabled
  - Vertex AI Search enabled
- GCS bucket for staging files

### Installation

```bash
# Clone repository
git clone https://github.com/yourusername/oracle-ebs-gemini-integration.git
cd oracle-ebs-gemini-integration

# Run setup
./scripts/setup.sh

# Configure environment
cp .env.template .env
# Edit .env with your credentials

# Configure settings
cp config/config.yaml.template config/config.yaml
# Edit config/config.yaml with your settings
```

### Extract Schema

```bash
# Extract Oracle EBS schema metadata
python scripts/extract_schema.py \
  --schemas APPS \
  --patterns AP_% AR_% GL_% \
  --output-dir output/schema
```

### Populate RAG

```bash
# Create Vertex AI Search datastore and populate
python scripts/populate_rag.py \
  --project-id YOUR_PROJECT_ID \
  --datastore-id oracle-ebs-schema \
  --gcs-bucket YOUR_BUCKET \
  --jsonl-path output/schema/schema.jsonl \
  --create-datastore
```

### Run Examples

```bash
# Test connection
python scripts/test_connection.py

# Run example queries
python -m src.examples.supplier_balance
python -m src.examples.overdue_invoices
python -m src.examples.duplicate_suppliers
```

## Example Usage

```python
from src.connector.oracle_connector import OracleEBSConnector, ConnectionConfig
from src.rag.retriever import SchemaRetriever
from src.tools.sql_generator import SQLGenerator

# Initialize
config = ConnectionConfig.from_env()
async with OracleEBSConnector(config) as connector:
    retriever = SchemaRetriever(
        project_id="your-project",
        engine_id="oracle-ebs-engine"
    )
    generator = SQLGenerator(connector, retriever)
    
    # Generate and execute SQL from natural language
    result = await generator.generate_and_execute(
        "Show me the top 10 suppliers with highest AP balance"
    )
    
    print(result['formatted_output'])
```

## Project Structure

```
oracle-ebs-gemini-integration/
├── src/
│   ├── connector/       # Oracle database connectivity
│   ├── schema/          # Schema extraction and enrichment
│   ├── rag/             # Vertex AI Search RAG system
│   ├── tools/           # SQL generation and validation
│   ├── examples/        # Example implementations
│   └── monitoring/      # Telemetry and metrics
├── scripts/             # Setup and deployment scripts
├── tests/               # Unit, integration, and performance tests
├── docs/                # Documentation
├── config/              # Configuration files
└── deployment/          # Docker and Kubernetes configs
```

## Documentation

- [Setup Guide](docs/SETUP.md) - Detailed installation and configuration
- [Architecture](docs/ARCHITECTURE.md) - System design and components
- [Configuration](docs/CONFIGURATION.md) - Configuration options
- [API Reference](docs/API.md) - API documentation
- [Troubleshooting](docs/TROUBLESHOOTING.md) - Common issues and solutions

## Example Queries

**Supplier AP Balance:**
```
"Show me the top 10 suppliers with the highest accounts payable balance"
```

**Overdue Invoices:**
```
"List all invoices that are more than 30 days past due"
```

**Duplicate Suppliers:**
```
"Find potential duplicate supplier records based on name similarity"
```

## Security

- **Read-Only Queries**: Only SELECT statements allowed
- **SQL Injection Prevention**: Query validation and parameterization
- **Connection Security**: SSL/TLS support, Oracle Wallet integration
- **Audit Logging**: Comprehensive query logging

## Performance

- **Connection Pooling**: Reusable connections with configurable pool size
- **Query Optimization**: Automatic EXPLAIN PLAN validation
- **Streaming Results**: Handle large result sets efficiently
- **Caching**: Schema metadata cached in Vertex AI Search

## Monitoring

- **OpenTelemetry**: Distributed tracing and metrics
- **Health Checks**: Automatic connection and query health monitoring
- **Logging**: Structured logging with rotation
- **Metrics**: Query performance, success rates, pool utilization

## Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Add tests
5. Submit a pull request

## License

Apache License 2.0

## Support

For issues and questions:
- GitHub Issues: [https://github.com/yourusername/oracle-ebs-gemini-integration/issues](https://github.com/yourusername/oracle-ebs-gemini-integration/issues)
- Documentation: [docs/](docs/)

## Acknowledgments

- Google Cloud Vertex AI team
- Oracle python-oracledb maintainers
- Open source community
