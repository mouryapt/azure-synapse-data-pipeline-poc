# azure-synapse-data-pipeline-poc

**Azure Synapse Analytics + Azure Data Factory + ADLS Gen2 Medallion Data Pipeline**

A production-grade proof-of-concept demonstrating end-to-end Azure Data Engineering: ingesting raw data from multiple sources into ADLS Gen2, transforming via Synapse Spark (Bronze → Silver), and surfacing governed Gold views via Azure Synapse serverless SQL — all orchestrated by Azure Data Factory with CI/CD automation.

---

## Architecture Overview

```
Data Sources (SQL Server, REST API, CSV)
        │
        ▼
[Azure Data Factory — ADF Pipelines]
        │
        ▼
ADLS Gen2 — Bronze Zone (raw, partitioned by date)
        │
        ▼
Synapse Spark Notebook — Silver Transformation
(cleansing, deduplication, schema enforcement)
        │
        ▼
ADLS Gen2 — Silver Zone (Delta format)
        │
        ▼
Synapse SQL Serverless — Gold Views
(business-ready aggregations, Azure SQL external tables)
        │
        ▼
Analytics Consumers (Power BI, Azure SQL, downstream systems)
```

---

## Repository Structure

```
azure-synapse-data-pipeline-poc/
├── adf/
│   └── pipeline_definitions.json       # ADF pipeline ARM templates (ingest + transform + load)
├── synapse/
│   ├── spark_notebooks/
│   │   ├── bronze_ingestion.py         # Synapse Spark bronze layer ingestion
│   │   └── silver_transformation.py    # Synapse Spark silver cleansing & transformation
│   └── sql_scripts/
│       └── gold_views.sql              # Synapse SQL serverless gold views
├── pipelines/
│   └── adls_connector.py              # ADLS Gen2 connector utility (Azure SDK)
├── config/
│   └── pipeline_config.yaml           # Azure resource configuration
├── tests/
│   └── test_pipeline.py               # Unit tests for transformation logic
├── requirements.txt
└── .gitignore
```

---

## Tech Stack

| Component | Technology |
|-----------|-----------|
| Orchestration | Azure Data Factory (ADF) |
| Storage | ADLS Gen2 (Bronze/Silver/Gold zones) |
| Processing | Azure Synapse Spark, Apache Spark 3.x |
| Serving | Azure Synapse SQL Serverless, Azure SQL |
| Transformation | PySpark, dbt (Gold layer) |
| Language | Python 3.11, SQL |
| CI/CD | Azure DevOps, Terraform |
| Format | Delta Lake (Silver/Gold) |

---

## Pipeline Stages

### Bronze — Raw Ingestion (ADF + Synapse Spark)
- ADF Copy Activity ingests from SQL Server, REST API, and CSV flat files
- Data lands in ADLS Gen2 Bronze zone partitioned by `ingestion_date`
- Synapse Spark notebook validates schema and writes raw Delta tables

### Silver — Transformation (Synapse Spark)
- PySpark deduplication, null handling, and type casting
- Schema enforcement with Delta schema evolution policies
- Slowly Changing Dimension (SCD Type 2) merge logic for dimension tables

### Gold — Serving Layer (Synapse SQL Serverless)
- Serverless SQL views over Silver Delta tables in ADLS Gen2
- Business-level aggregations and KPI calculations
- External table definitions for Azure SQL consumption

---

## Running Locally (Tests)

```bash
pip install -r requirements.txt
python -m pytest tests/ -v
```

---

## Key Design Patterns

- **Parameterised ADF pipelines**: configurable source/sink with dynamic content expressions
- **Auto-loader ingestion**: Databricks-compatible incremental file detection on ADLS Gen2
- **Delta Lake merge**: UPSERT patterns for SCD handling
- **Data quality gates**: row count, null rate, and schema validation checks before Silver promotion
- **CI/CD integration**: ARM template deployments via Azure DevOps release pipelines

---

## Demonstrating for Haystack Azure Data Engineer Role

This POC directly showcases the technical stack required:
- Azure Data Factory pipeline authoring (triggers, linked services, copy + data flow activities)
- Azure Synapse Analytics (Spark pools + SQL serverless)
- ADLS Gen2 medallion architecture (Bronze/Silver/Gold)
- Databricks-compatible Spark engineering (PySpark, Delta Lake)
- Python + SQL data transformation and quality validation
- CI/CD automation for data platform delivery

**GitHub:** https://github.com/mouryapt/azure-synapse-data-pipeline-poc
