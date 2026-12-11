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
