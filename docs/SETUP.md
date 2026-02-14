# Setup Guide

Complete setup instructions for Oracle EBS + Gemini Enterprise Integration.

## Prerequisites

### Software Requirements

- **Python 3.10+** - Python runtime
- **Oracle Instant Client** (optional, for thick mode only)
- **Google Cloud SDK** - gcloud CLI tool
- **Git** - Version control

### Oracle EBS Access

- Read-only database user credentials
- Network access to Oracle EBS database
- Required permissions:
  - SELECT on APPS schema tables
  - Access to ALL_TABLES, ALL_TAB_COLUMNS, ALL_CONSTRAINTS views

### Google Cloud Platform

- GCP Project with billing enabled
- APIs enabled:
  - Vertex AI API
  - Vertex AI Search API
  - Cloud Storage API
- GCS bucket for staging files
- IAM permissions:
  - Vertex AI User
  - Storage Object Admin (for GCS bucket)

## Installation

### 1. Clone Repository

```bash
git clone https://github.com/yourusername/oracle-ebs-gemini-integration.git
cd oracle-ebs-gemini-integration
```

### 2. Run Setup Script

```bash
./scripts/setup.sh
```

This will:
- Create virtual environment
- Install Python dependencies
- Set up configuration templates
- Verify prerequisites

### 3. Configure Environment Variables

Copy the template and edit with your credentials:

```bash
cp .env.template .env
nano .env  # or use your preferred editor
```

**Required Variables:**

```bash
# Oracle Database
ORACLE_HOST=your-oracle-host.example.com
ORACLE_PORT=1521
ORACLE_SERVICE_NAME=EBSDB
ORACLE_USER=ebs_gemini_ro
ORACLE_PASSWORD=your-secure-password

# Google Cloud Platform
GCP_PROJECT_ID=your-project-id
GCP_LOCATION=global
GCS_BUCKET=your-gcs-bucket

# Vertex AI Search
VERTEX_DATASTORE_ID=oracle-ebs-schema
VERTEX_ENGINE_ID=oracle-ebs-engine
```

### 4. Configure Application Settings

Edit the main configuration file:

```bash
cp config/config.yaml.template config/config.yaml
nano config/config.yaml
```

Review and adjust:
- Connection pool settings
- Query limits
- Schema extraction patterns
- Logging configuration

### 5. Authenticate with Google Cloud

```bash
gcloud auth application-default login
gcloud config set project YOUR_PROJECT_ID
```

### 6. Test Oracle Connection

```bash
python scripts/test_connection.py
```

Expected output:
```
=== Oracle Connection Test ===
Host: your-oracle-host.example.com:1521
...
✓ Connection successful!
✓ Query successful!
```

## Schema Extraction

### Extract Oracle EBS Schema Metadata

```bash
python scripts/extract_schema.py \
  --schemas APPS \
  --patterns AP_% AR_% GL_% PO_% \
  --output-dir output/schema \
  --formats jsonl json markdown
```

**Options:**
- `--schemas`: Schema owners to extract (default: APPS)
- `--patterns`: Table name patterns (e.g., AP_%, AR_%)
- `--output-dir`: Output directory
- `--formats`: Export formats (jsonl, json, markdown)
- `--no-row-counts`: Skip row counts (faster extraction)

**Output:**
- `output/schema/schema.jsonl` - For Vertex AI Search ingestion
- `output/schema/schema.json` - Structured JSON format
- `output/schema/markdown/` - Human-readable documentation

## RAG Datastore Setup

### Create and Populate Vertex AI Search Datastore

```bash
python scripts/populate_rag.py \
  --project-id YOUR_PROJECT_ID \
  --datastore-id oracle-ebs-schema \
  --engine-id oracle-ebs-engine \
  --gcs-bucket your-gcs-bucket \
  --jsonl-path output/schema/schema.jsonl \
  --create-datastore
```

**First Time Setup:**
Use `--create-datastore` flag to create the datastore and search engine.

**Updating Schema:**
Omit `--create-datastore` to update existing datastore with new schema.

## Verification

### Run Example Queries

```bash
# Supplier balance example
python -m src.examples.supplier_balance

# Overdue invoices
python -m src.examples.overdue_invoices

# Duplicate suppliers
python -m src.examples.duplicate_suppliers
```

### Health Check

```bash
./scripts/health_check.sh
```

## Troubleshooting

### Connection Issues

**Problem:** "ORA-12154: TNS:could not resolve the connect identifier"

**Solution:**
- Verify ORACLE_HOST and ORACLE_SERVICE_NAME in .env
- Check network connectivity: `telnet oracle-host 1521`
- Verify TNS configuration

**Problem:** "ORA-01017: invalid username/password"

**Solution:**
- Verify credentials in .env
- Ensure user has correct permissions
- Check if account is locked

### GCP Authentication Issues

**Problem:** "Could not automatically determine credentials"

**Solution:**
```bash
gcloud auth application-default login
```

**Problem:** "Permission denied" on Vertex AI

**Solution:**
- Verify IAM permissions in GCP console
- Ensure Vertex AI API is enabled
- Check service account permissions

### Schema Extraction Issues

**Problem:** "No tables found"

**Solution:**
- Verify table name patterns
- Check user permissions on ALL_TABLES
- Try without --patterns to see all accessible tables

### RAG Import Issues

**Problem:** "Failed to import documents"

**Solution:**
- Verify JSONL file format
- Check GCS bucket permissions
- Ensure Vertex AI Search API is enabled
- Wait for initial import (can take 10-30 minutes)

## Next Steps

1. [Review Architecture](ARCHITECTURE.md)
2. [Configure Tools](CONFIGURATION.md)
3. [Read API Documentation](API.md)
4. [Deploy to Production](../deployment/README.md)

## Support

For issues:
- Check [Troubleshooting Guide](TROUBLESHOOTING.md)
- Review logs in `logs/` directory
- Open GitHub issue with log files
