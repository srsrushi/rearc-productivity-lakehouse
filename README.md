# Productivity and Population Lakehouse

## Overview

A Databricks-based data engineering solution for ingesting,
processing, and analysing US labour productivity and
population data.

The project focuses on reliable ingestion, data quality,
reproducibility, and maintainable analytical data products.

## Data Sources

- US Bureau of Labor Statistics (BLS)
  - Productivity time-series data
  - Series metadata and reference files
- Data USA
  - Annual US population estimates

## Architecture

The solution follows a Medallion Architecture:

- Raw: Versioned source files in Unity Catalog Volumes.
- Bronze: Source-aligned records with ingestion metadata.
- Silver: Cleaned, typed, validated and deduplicated data.
- Gold: Business-ready analytical datasets.

## Technology Stack

- Python
- Databricks Free Edition
- Apache Spark
- PySpark
- Spark SQL
- Delta Lake
- Unity Catalog
- Spark Declarative Pipelines
- Declarative Automation Bundles
- Pytest
- Git

## Local Development Setup

Create and activate a Python virtual environment,
then install the dependencies:

    python -m venv .venv
    source .venv/bin/activate
    python -m pip install -r requirements.txt

Configure Databricks OAuth authentication:

    databricks auth login --host <workspace-url> --profile REARC_DEV

## Project Status

Under active development.

## Engineering Decisions

See PROCESS.md for architecture decisions, trade-offs,
validation results, AI usage and retrospective notes.

## Provisioning and Deployment

### Prerequisites

- Databricks Free Edition workspace.
- Modern Databricks CLI.
- Python virtual environment.
- Permission to create and access Unity Catalog objects.
- A valid contact email for compliant BLS requests.

### 1. Provision infrastructure

Execute setup/unity_catalog.sql in Databricks SQL.

If managed catalog creation is unavailable through SQL,
create the catalog through Catalog Explorer first.

### 2. Configure authentication

    databricks auth login \
      --host <workspace-url> \
      --profile REARC_DEV

### 3. Install dependencies

    python -m pip install -r requirements.txt

### 4. Configure source contact information

    export BLS_CONTACT_EMAIL="your-email@example.com"

### 5. Ingest source files

    python -m src.ingestion.main --profile REARC_DEV

Raw files and ingestion metadata are stored under:

    /Volumes/rearc_productivity/bronze/raw_files/

The current directory contains active source files.
The versions directory retains immutable content versions.
The _metadata directory contains manifests and run audits.

Run ingestion from a single authorized runner.
Do not refresh the pipeline during source publication.

### 6. Execute tests

    python -m pytest -q

### 7. Deploy the pipeline

    databricks bundle validate -t dev --profile REARC_DEV
    databricks bundle deploy -t dev --profile REARC_DEV

### 8. Refresh analytical datasets

    databricks bundle run -t dev \
      --profile REARC_DEV productivity_refresh

Run this only after successful source ingestion.

If bundle deployment is restricted, create a serverless
ETL pipeline in Databricks and attach
src/pipeline/lakehouse.py with rearc_productivity.bronze
as the default publishing location.

### 9. Gold datasets

- rearc_productivity.gold.population_statistics
- rearc_productivity.gold.bls_best_year
- rearc_productivity.gold.manufacturing_hours_population

### 10. SQL alternatives

Import src/alternatives/questions.sql as a Databricks
SQL notebook and run all cells after the pipeline succeeds.

The notebook contains independent Spark SQL solutions
and SQL/PySpark parity checks.

### 11. Operational refresh

Repeat source ingestion and refresh the pipeline if
the source state changes or the preceding refresh failed.

Review ingestion audit metadata and pipeline execution
results before exposing updated data to consumers.

See PROCESS.md for engineering decisions, trade-offs,
AI usage and retrospective notes.
