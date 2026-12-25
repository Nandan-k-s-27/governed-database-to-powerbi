# AI-Powered Automated Business Intelligence Platform (`database-to-pbip`)

A laptop-first, metadata-driven, CDC-driven, governed Business Intelligence platform for small businesses.

Connects to source databases (SQL Server, PostgreSQL, MySQL, or a local SQLite test harness), extracts initial snapshots and incremental CDC changes in bounded batches, stores data in tenant-isolated **Apache Parquet (ZSTD)**, enforces independent **end-to-end data governance** (Microsoft Presidio PII detection, RBAC/ABAC, masking, tokenization, prompt-injection guard) *before* any AI agent sees metadata or samples, builds **incremental star schemas with SCD Type 0/1/2** using **DuckDB + Polars**, forecasts demand, serves a **FastAPI live monitoring dashboard**, and generates validated **Power BI `.pbip` (TMDL + PBIR)** projects ready to open in Power BI Desktop.

## Quickstart

```powershell
# 1. Activate the virtual environment (already created with uv)
.venv\Scripts\activate

# 2. Run the full automated test suite (61 tests)
pytest tests/

# 3. Seed a synthetic retail database (with trigger-based CDC simulation) & build everything
db2pbip init-demo --tenant-id demo_retail --project-name DemoRetailBI

# 4. Inspect real backend metrics, audit chain, and demand forecast
db2pbip status --tenant-id demo_retail
db2pbip verify-audit --tenant-id demo_retail
db2pbip forecast --tenant-id demo_retail --horizon 6

# 5. Launch the live monitoring dashboard
db2pbip serve --host 127.0.0.1 --port 8000
```

Open `storage/demo_retail/powerbi/DemoRetailBI/DemoRetailBI.pbip` in **Power BI Desktop**, click **Refresh**, and use **File → Save As → `.pbix`** for the final delivery file. See the generated `POWERBI_DESKTOP_GUIDE.md` for incremental refresh licensing requirements.

## Build a report from your own database

```powershell
uv pip install -e ".[postgres]"   # or .[mysql] / .[sqlserver]
db2pbip build --dialect postgresql --host db.example.com --database shop --user report_reader
```

You are asked for the password (it is not shown, and is stored encrypted). Create a **read-only** database user for this.
The output lists which columns were masked, tokenized or dropped. Use `--hide table.column` for anything else that is private.

## What is protected

- AI agents receive table and column names, types and counts. They never receive values from your rows.
- Raw snapshots are deleted after each load.
- `build` drops note, comment, remark, feedback and message columns from the report.
- On Windows the auto-generated vault key is tied to your user account.

Limits: detection relies on column names and value patterns, so personal data in an unexpectedly named column can
reach the report unmasked. Review `protected_columns`. Anyone who can run code as your user can read the vault.

## Configuration (Environment Variables)

- `DB2PBIP_STORAGE_ROOT` — root folder for tenant-isolated data (`storage` by default).
- `DB2PBIP_MASTER_KEY` — master passphrase/Fernet key for encrypting the credential vault & raw CDC payloads (never store DB passwords in source code or JSON config).
- `DB2PBIP_SECRET_<TENANT>_<NAME>` — highest-precedence secret override per tenant.
- `DB2PBIP_AI_PROVIDER` — `offline` (default deterministic analyzer), `ollama`, `openai`, `anthropic`, or `gemini`.
- `DB2PBIP_AI_MODEL` / `OLLAMA_BASE_URL` — optional model override for external/local LLMs.

## Documentation

- [Baseline Architecture](docs/ARCHITECTURE.md)
- [Final Implementation Report & Benchmarks](docs/FINAL_IMPLEMENTATION_REPORT.md)
