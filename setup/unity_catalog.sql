-- =====================================================
-- Project: Productivity and Population Lakehouse
-- Purpose: Provision Unity Catalog infrastructure
-- Execution: Databricks SQL Editor
-- Strategy: Idempotent, non-destructive provisioning
-- =====================================================

-- 1. Create project catalog

CREATE CATALOG IF NOT EXISTS rearc_productivity
COMMENT 'Productivity and population analytics lakehouse';

-- 2. Create Medallion and control schemas

CREATE SCHEMA IF NOT EXISTS rearc_productivity.control
COMMENT 'Ingestion manifests, file tracking and execution audit';

CREATE SCHEMA IF NOT EXISTS rearc_productivity.bronze
COMMENT 'Raw source files and source-aligned datasets';

CREATE SCHEMA IF NOT EXISTS rearc_productivity.silver
COMMENT 'Cleaned, typed, deduplicated and validated datasets';

CREATE SCHEMA IF NOT EXISTS rearc_productivity.gold
COMMENT 'Business-ready analytical datasets';

-- 3. Create managed raw landing volume

CREATE VOLUME IF NOT EXISTS rearc_productivity.bronze.raw_files
COMMENT 'Versioned raw source files for BLS and Data USA';

-- 4. Verify provisioned infrastructure

SHOW SCHEMAS IN rearc_productivity;

SHOW VOLUMES IN rearc_productivity.bronze;

DESCRIBE VOLUME rearc_productivity.bronze.raw_files;
