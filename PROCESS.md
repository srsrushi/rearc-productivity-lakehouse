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

## Final Architecture and Implementation Decisions

### Source documentation

The implementation is based on the following provider
documentation and actual source response structures:

- BLS directory:
  https://download.bls.gov/pub/time.series/pr/
- BLS data dictionary:
  https://download.bls.gov/pub/time.series/pr/pr.txt
- BLS automated retrieval policy:
  https://www.bls.gov/bls/pss.htm
- Data USA API:
  https://datausa.io/about/api/
- Databricks Spark Declarative Pipelines:
  https://docs.databricks.com/aws/en/ldp/

### Source ingestion

The Python ingestion framework dynamically discovers
files from the BLS directory without maintaining a
hardcoded ingestion inventory.

It identifies itself through a contactable User-Agent,
uses sequential HTTP requests, timeouts, bounded retries,
exponential backoff and conditional HTTP headers.

HTTP 403 errors are treated as access failures rather
than bypassed.

Raw responses are preserved without changing their bytes.

SHA-256 identifies identical content and source revisions.
Previously stored versions are retained. Unchanged
content is not uploaded again during normal reruns.

Removed source files are removed from the active landing
directory but historical versions remain available.

An empty or failed source discovery does not trigger
deletion reconciliation.

### Manifest and recovery

The initial architecture proposed Delta control tables.
For this dataset, JSON manifests in the managed Volume
provide a simpler persistent control mechanism.

The manifest records source URLs, checksums, file sizes,
HTTP validators, ingestion timestamps and active paths.

Each successful execution writes a separate audit record.

A pending-publication marker supports recovery after
interrupted active-file publication.

The pipeline must run only after successful ingestion.
A single authorized ingestion runner is assumed.

Publication is not an atomic transaction across all
Volume files. Before production, I would introduce
transactional snapshot publication and distributed
concurrency control.

### Bronze, Silver and Gold

Bronze uses explicit source schemas and preserves
source-aligned records and file metadata.

Silver performs type conversions, null validation,
business-key deduplication and conflicting-record
detection.

Gold exposes three business-ready analytical outputs.

Materialized views are preferable to append-only
streaming tables here because BLS releases revise
historical observations and may remove observations.

The complete historical BLS AllData file is the
authoritative observation source. Current is also
landed but is not appended to AllData because the
datasets overlap.

Reference files and documentation are preserved in raw
storage. The series metadata supplies descriptive titles.

### Data quality

Spark Declarative Pipeline expectations enforce
non-null keys, valid years, valid periods, numeric
values, positive population, metadata completeness
and conflicting duplicate detection.

Source header checks detect incompatible changes
before active-file publication.

Critical validation failures stop affected pipeline
flows rather than silently dropping records.

### Analytical assumptions

Question 1:
Population standard deviation is primary because
the requested six years are the complete period
being described. Sample standard deviation is also
provided for transparency.

Question 2:
Q01 through Q04 are quarterly observations.
Q05 is an annual average and is excluded.
Available quarters are summed even for partial years.
Quarter count makes completeness visible.
Ties are resolved by selecting the earliest year.
Annual-only series are retained with a null best year
and NO_QUARTERLY_DATA status.

Question 3:
BLS observations are preserved using a left join.
Population remains null when the API has no record.
Missing values are not replaced with zero.

### SQL versus PySpark

PySpark is the primary implementation because it
allows reusable ingestion and transformation patterns
and integrates naturally with the Python pipeline API.

Independent Spark SQL versions of all three analytical
queries are provided in src/alternatives/questions.sql.

Bidirectional EXCEPT ALL comparisons are included to
validate parity between the two implementations.

### Deployment and operations

Declarative Automation Bundles define the serverless
pipeline and a job that refreshes the pipeline.

Local Python ingestion uses the Databricks SDK and
OAuth because Free Edition restricts outbound access.

The operational sequence is:

1. Run the source ingestion application.
2. Verify successful publication.
3. Run the deployed Databricks refresh job.
4. Validate Gold outputs and review data quality.

If a successful ingestion reports only unchanged files
and the preceding pipeline refresh succeeded, another
pipeline refresh is unnecessary.

A failed pipeline refresh should be retried even if
source files have not changed.

The ingestion runner and pipeline must not operate
concurrently against active files.

### Production trade-offs

For production, I would add:

- An unattended service identity with least privilege.
- Scheduled ingestion and dependent pipeline execution.
- Transactional publication of source snapshots.
- Distributed execution locking.
- Centralized monitoring, alerting and freshness SLAs.
- Quarantine datasets for investigation of invalid records.
- Source-to-target reconciliation and overlap checks.
- Stronger schema drift and release completeness checks.
- Environment-specific catalogs and CI/CD approval gates.
- Raw data retention and lifecycle management.
- More extensive integration and failure-injection tests.

The current in-memory extraction approach is suitable
for these small source files. Larger datasets would
require streamed downloads and bounded memory usage.

Free Edition limits compute and production-oriented
security and administration features.

### AI usage

ChatGPT assisted with architecture, Python ingestion
code, Spark Declarative Pipeline definitions, SQL
alternatives, deployment configuration, tests and
documentation drafts.

The source documentation and actual API response were
used to refine the schema and analytical assumptions,
including annual-average exclusion, annual-only series,
missing population years and deterministic tie-breaking.

AI-generated code is not treated as validated solely
because it was generated. Validation consists of local
tests, actual ingestion reruns, Databricks pipeline
execution, source-to-target reconciliation and
SQL/PySpark parity comparisons.

Actual execution outcomes are recorded in the
validation evidence and screenshots.

### Retrospective

The most important engineering challenges were
distinguishing quarterly data from annual averages,
handling overlapping BLS files and preserving the
correct active source state after source revisions.

The source documentation was essential to avoid
double-counting and incorrect analytical results.

Before submission, actual test results, observed
limitations and any corrections made during execution
must be recorded here.
