# Engineering Process and Design Decisions

## 1. Objective

Build a reliable and reproducible data engineering solution
for US productivity and population data using Databricks.

The solution should support repeatable ingestion, data
quality validation, source revisions and analytical
consumption.

## 2. Architecture

### 2.1 Medallion Architecture

The proposed architecture separates raw source storage,
source-aligned records, validated datasets and analytical
outputs.

This separation enables independent validation,
traceability and maintainability.

### 2.2 Ingestion Strategy

The proposed ingestion framework will support:

- Dynamic source file discovery.
- HTTP retries and timeouts.
- Source-compliant HTTP request headers.
- SHA-256 content checksums.
- File version tracking.
- Idempotent ingestion.
- Detection of added, modified and removed files.

Implementation and validation details will be recorded
as development progresses.

### 2.3 Transformation Strategy

PySpark is the planned primary transformation language.

Equivalent Spark SQL implementations will be provided
for each analytical output and validated for result parity.

## 3. Architecture Decision Log

### ADR-001: Databricks Free Edition

Decision:
Use an isolated Databricks Free Edition workspace.

Rationale:
Avoid dependencies on an existing enterprise environment
and improve reproducibility for reviewers.

### ADR-002: OAuth Authentication

Decision:
Use Databricks OAuth authentication for interactive
local development.

Rationale:
Avoid hardcoded credentials and personal access tokens
in the repository.

### ADR-003: Python Development Environment

Decision:
Use the locally available Python 3.15.2 environment.

Rationale:
Python 3.12 and Homebrew were unavailable on the
development machine. The required Python dependencies
were successfully installed and imported.

Trade-off:
Cross-version compatibility requires further validation.
Spark transformations will execute inside Databricks.

### ADR-004: Dependency Isolation

Decision:
Use a Python virtual environment and capture installed
package versions in requirements.txt.

Rationale:
Isolate project dependencies and support reproducible
local development.

## 4. Data Quality Strategy

Planned validation includes:

- Expected source schemas.
- Non-null business keys.
- Valid data types.
- Duplicate detection.
- Referential integrity.
- Source-to-target reconciliation.
- SQL and PySpark result parity.

## 5. Production Considerations and Trade-offs

To be expanded during implementation.

## 6. AI Usage

ChatGPT was used during initial architecture planning,
repository scaffolding, environment configuration and
explanation of engineering decisions.

Generated commands were executed in the local development
environment. Databricks CLI authentication, Git setup,
virtual environment creation and Python dependency imports
were verified through terminal outputs.

Subsequent AI-generated code, modifications and validation
results will be documented as implementation progresses.

## 7. Retrospective

To be completed after end-to-end implementation and testing.

## Infrastructure Implementation and Validation

### ADR-005: Managed Unity Catalog Volume

Decision:
Use a dedicated Unity Catalog catalog, four schemas,
and a managed Volume for raw source data.

Rationale:
Databricks-managed storage removes the need for
additional cloud infrastructure and provides a
governed storage boundary.

Provisioned infrastructure:

- Catalog: rearc_productivity
- Schemas: control, bronze, silver, gold
- Managed Volume: rearc_productivity.bronze.raw_files

Validation completed:

- Databricks CLI authentication.
- Python SDK authentication.
- Catalog and schema verification.
- Managed Volume accessibility.
- Directory creation and file upload.
- File listing and download.
- SHA-256 integrity verification.
- Temporary test resource cleanup.

All Volume integration checks passed.

### ADR-006: Repeatable Infrastructure Provisioning

Decision:
Maintain infrastructure creation statements in
setup/unity_catalog.sql using IF NOT EXISTS.

Rationale:
Support repeatable, non-destructive provisioning
and simplify environment setup for reviewers.

Trade-off:
SQL provisioning does not automatically reconcile
configuration drift or existing access permissions.

Production environments could use Terraform or
supported declarative bundle resources for broader
infrastructure lifecycle management.
