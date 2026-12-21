# Phase 1 — Existing Workspace Assessment & Target Architecture

## 1. Existing Repository Assessment (`e:\Post_Bandhan\Projects\database-to-pbip`)

- **Directory state (2026-12-20)**: Empty workspace, not initialized as a Git repository. No pre-existing files to migrate or preserve.
- **Host runtime**: Windows, Python `3.12.3`, `pytest 9.2.0`, `uv 0.13.12`.
- **Reference architectures incorporated by design**:
  1. [`Nandan-k-s-27/csv-to-pbip`](https://github.com/Nandan-k-s-27/csv-to-pbip):
     - Strict **Spec → Compiler → Validator** pipeline (LLMs never emit raw TMDL or PBIR JSON directly).
     - Deterministic profiling and PII masking before any model input.
     - Pydantic-validated intermediate semantic model specs compiled deterministically into TMDL/PBIR.
  2. [`Nandan-k-s-27/databricks-cdc-lakehouse`](https://github.com/Nandan-k-s-27/databricks-cdc-lakehouse):
     - Metadata-driven multi-source CDC control plane (SQL Server / Azure SQL, PostgreSQL, MySQL).
     - Durable checkpointing, row-level DQ quarantine, column-level schema drift protection (safe auto-absorption vs. breaking-change halt), and storage retention/compaction.
- **Laptop-first adaptation**:
  - Replaces cloud big-data dependencies (Databricks Serverless, Unity Catalog, ADLS Gen2, ADF) with a single local workspace folder backed by **Apache Parquet (ZSTD)**, **Polars**, **PyArrow**, **DuckDB**, and **SQLite (WAL)** control-plane metadata — while retaining multi-tenant isolation (`storage/<tenant_id>/`), encryption at rest, RBAC/ABAC governance, Presidio PII detection, and Power BI `.pbip`/TMDL/PBIR output.

## 2. Target Layered Architecture

```text
SOURCE DATABASES (SQL Server | PostgreSQL | MySQL | SQLite test harness)
        |
        v
DATABASE CONNECTIVITY (SQLAlchemy, read-only, pooling, retries, encrypted secrets)
        |
        v
SCHEMA DISCOVERY & METADATA REGISTRY (fingerprints, PK/FK, CDC capability detection)
        |
        v
INITIAL FULL LOAD (snapshot isolation, keyset pagination, bounded batches)
        |
        v
CDC / INCREMENTAL EXTRACTION (native CDC/CT, WAL/logical repl, binlog, timestamp fallback)
        |
        v
BATCH PROCESSING ENGINE (backpressure, retries, DLQ, idempotent deduplication, ordering)
        |
        v
RAW DATA STORAGE (ZSTD Parquet snapshots & restricted CDC events + manifests)
        |
        v
DATA GOVERNANCE & CLASSIFICATION (Presidio, PII/PCI/PHI, RBAC/ABAC, masking, tokenization)
        |
        v
DATA QUALITY ENGINE (rules, reconciliation, quarantine, quality score)
        |
        v
PROCESSED LAYER (governed, validated, compacted ZSTD Parquet with atomic publication)
        |
        v
DUCKDB + POLARS ANALYTICAL ENGINE (bounded RAM, read-only AI views, incremental merge)
        |
        v
AI DATA UNDERSTANDING AGENT (sanitized-only view, prompt guard, structured Pydantic specs)
        |
        v
STAR SCHEMA DESIGN + VALIDATION (grain check, fan-out guard, conformed dims, demand forecast)
        |
        v
INCREMENTAL FACT/DIM & SCD ENGINE (SCD 0/1/2, late-arriving dims/facts, DAG impact analysis)
        |
        v
POWER BI SEMANTIC MODEL (TMDL + PBIR .pbip, DAX, single-dir star schema, RangeStart/End)
        |
        v
POWER BI DESKTOP (open .pbip -> validate -> Save As .pbix)

Cross-cutting: Audit Logger (hash-chained, PII-redacted) | Lineage Tracker |
               Secrets Vault | Metrics & FastAPI Monitoring Dashboard | Failure Recovery
```

## 3. Package Layout

```text
src/
  config/          # Paths, settings, secrets manager (Fernet + env), logging
  connectors/      # Base, SQLAlchemy base, SQL Server, PostgreSQL, MySQL, SQLite harness
  metadata/        # Schema discovery, metadata registry (SQLite WAL), fingerprinting & drift
  ingestion/       # Extraction planner, snapshot manager, full loader, incremental loader
  cdc/             # Base CDC, SQL Server/Postgres/MySQL/SQLite CDC, checkpoint, dedup, processor
  batch/           # Batch manager, executor, retry manager, dead-letter queue
  storage/         # Parquet writer/reader (ZSTD), manifests, partition manager, compaction
  governance/      # Presidio PII detector, classifier, RBAC, ABAC, masking, policy & prompt guard
  quality/         # Validation rules, reconciliation, quarantine
  processing/      # DuckDB engine, Polars engine, incremental merge
  modeling/        # Sanitized view, AI analyzer (multi-provider + offline), spec validator,
                   # relationship discovery, star schema designer, surrogate keys, SCD manager,
                   # fact/dimension generators, demand forecaster
  warehouse/       # Dependency graph, incremental transform, snapshot publisher
  powerbi/         # Spec compiler, DAX generator, relationship generator, TMDL, PBIR/PBIP, validator
  audit/           # Hash-chained PII-redacted audit logger, lineage tracker
  monitoring/      # Real backend metrics collector, pipeline monitor, recovery manager
  api/             # FastAPI backend & live HTML/JS monitoring dashboard
  cli.py           # Typer CLI orchestrating all stages
tests/             # Phase-by-phase pytest suite + full end-to-end integration tests
```

## 4. Explicit Honesty & Boundaries

- **End-to-end delivery semantics**: At-least-once source extraction + durable event identities + idempotent merges = **effectively-once warehouse state** (we do not claim distributed source-to-destination 2PC exactly-once).
- **Live external database servers**: SQL Server, PostgreSQL, and MySQL connectors/CDC adapters implement real SQLAlchemy dialects, capability queries, offset parsing, and recovery logic and are unit-tested with contract/mock tests; full live end-to-end integration tests in this laptop environment use an in-process SQLite + trigger-based change-log harness.
- **PBIX generation**: Generates supported `.pbip` / TMDL / PBIR artifacts programmatically; does not manipulate undocumented binary `.pbix` internals. Final `.pbix` export requires opening the `.pbip` in Power BI Desktop and saving as `.pbix`.
- **Incremental Refresh licensing**: `RangeStart`/`RangeEnd` parameters and `refreshPolicy` annotations are generated cleanly, with Power BI Pro / PPU / Fabric / Premium requirements explicitly documented.
