"""Unified Typer CLI for the AI-Powered Automated BI Platform."""

from __future__ import annotations

import json
import os
import sqlite3
from pathlib import Path

import typer
import uvicorn

from src.cdc import SQLiteSimulatedCDCConnector, install_sqlite_cdc_triggers
from src.config import PlatformSettings
from src.connectors import ConnectionConfig, create_connector
from src.pipeline import TenantPipeline

app = typer.Typer(help="Database-to-PBIP: CDC-driven, governed, incremental BI platform.")


def _seed_demo_retail_db(db_path: Path) -> None:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    if db_path.exists():
        db_path.unlink()
    conn = sqlite3.connect(str(db_path))
    conn.executescript(
        """
        PRAGMA foreign_keys = ON;
        CREATE TABLE customers (
            customer_id INTEGER PRIMARY KEY,
            full_name TEXT NOT NULL,
            email TEXT,
            phone TEXT,
            city TEXT NOT NULL,
            segment TEXT NOT NULL
        );
        CREATE TABLE products (
            product_id INTEGER PRIMARY KEY,
            product_name TEXT NOT NULL,
            category TEXT NOT NULL,
            unit_price REAL NOT NULL
        );
        CREATE TABLE orders (
            order_id INTEGER PRIMARY KEY,
            customer_id INTEGER NOT NULL,
            product_id INTEGER NOT NULL,
            order_date TEXT NOT NULL,
            quantity INTEGER NOT NULL,
            total_amount REAL NOT NULL,
            FOREIGN KEY (customer_id) REFERENCES customers(customer_id),
            FOREIGN KEY (product_id) REFERENCES products(product_id)
        );
        INSERT INTO customers VALUES
            (1, 'Asha Rao', 'asha@example.com', '9876543210', 'Bengaluru', 'Enterprise'),
            (2, 'Vikram Nair', 'vikram@example.com', '9123456789', 'Mumbai', 'SMB'),
            (3, 'Meera Iyer', 'meera@example.com', '9988776655', 'Delhi', 'Retail');
        INSERT INTO products VALUES
            (10, 'Espresso Grinder', 'Appliances', 180.0),
            (20, 'Pour Over Kit', 'Accessories', 45.0),
            (30, 'Roast Beans 1kg', 'Consumables', 28.0);
        INSERT INTO orders VALUES
            (1001, 1, 10, '2026-01-12', 2, 360.0),
            (1002, 2, 20, '2026-02-05', 4, 180.0),
            (1003, 3, 30, '2026-03-18', 10, 280.0),
            (1004, 1, 10, '2026-04-20', 3, 540.0),
            (1005, 2, 30, '2026-05-14', 15, 420.0),
            (1006, 3, 20, '2026-06-08', 8, 360.0);
        """
    )
    conn.commit()
    conn.close()
    install_sqlite_cdc_triggers(db_path, "customers", ["customer_id"], ["customer_id", "full_name", "email", "phone", "city", "segment"])
    install_sqlite_cdc_triggers(db_path, "products", ["product_id"], ["product_id", "product_name", "category", "unit_price"])
    install_sqlite_cdc_triggers(db_path, "orders", ["order_id"], ["order_id", "customer_id", "product_id", "order_date", "quantity", "total_amount"])


@app.command("init-demo")
def init_demo(
    tenant_id: str = typer.Option("demo_retail", help="Tenant ID to initialize"),
    project_name: str = typer.Option("DemoRetailBI", help="Power BI project name"),
) -> None:
    """Create a synthetic retail SQLite DB (with simulated CDC triggers) and run full pipeline."""
    settings = PlatformSettings()
    pipe = TenantPipeline(tenant_id, settings=settings)
    demo_db = pipe.paths.root / "demo_source.db"
    _seed_demo_retail_db(demo_db)

    cfg = ConnectionConfig(
        connection_id="demo_retail_db",
        tenant_id=tenant_id,
        name="Demo Retail SQLite",
        dialect="sqlite",
        database_name=str(demo_db),
        read_only=True,
    )
    conn = create_connector(cfg)
    cdc = SQLiteSimulatedCDCConnector(conn)  # type: ignore[arg-type]
    try:
        init_res = pipe.run_initial_load(conn, cdc_connector=cdc, batch_size=3)
        build_res = pipe.design_and_build_warehouse(full_rebuild=True, project_name=project_name)
    finally:
        conn.close()

    typer.echo(json.dumps({
        "tables_loaded": init_res["tables_loaded"],
        "warehouse_version": build_res["warehouse"]["snapshot"]["version"],
        "pbip_path": build_res["pbip"]["pbip_path"],
        "pbip_valid": build_res["pbip"]["validation"]["valid"],
    }, indent=2))


@app.command("status")
def status(tenant_id: str = typer.Option("demo_retail")) -> None:
    """Print live backend monitoring metrics for a tenant."""
    pipe = TenantPipeline(tenant_id)
    typer.echo(json.dumps(pipe.monitor.health_summary(), indent=2))


@app.command("verify-audit")
def verify_audit(tenant_id: str = typer.Option("demo_retail")) -> None:
    """Verify the SHA-256 hash chain integrity of the tenant's audit log."""
    pipe = TenantPipeline(tenant_id)
    ok, count = pipe.audit.verify_integrity()
    typer.echo(json.dumps({"integrity_valid": ok, "verified_entries": count}, indent=2))
    if not ok:
        raise typer.Exit(code=1)


@app.command("forecast")
def forecast(
    tenant_id: str = typer.Option("demo_retail"),
    horizon: int = typer.Option(6),
) -> None:
    """Generate demand forecast from the published analytical Fact table."""
    pipe = TenantPipeline(tenant_id)
    typer.echo(pipe.forecast_demand(horizon=horizon).model_dump_json(indent=2))


@app.command("compact")
def compact(tenant_id: str = typer.Option("demo_retail"), force: bool = typer.Option(False)) -> None:
    """Compact small Parquet files in processed/ layer."""
    pipe = TenantPipeline(tenant_id)
    results = []
    if pipe.paths.processed.exists():
        for d in pipe.paths.processed.iterdir():
            if d.is_dir() and not d.name.startswith("_"):
                results.append(pipe.compactor.compact_directory(d, layer="processed", table_name=d.name, force=force).model_dump())
    typer.echo(json.dumps(results, indent=2))


@app.command("recover")
def recover(
    tenant_id: str = typer.Option("demo_retail"),
    stale_after_seconds: float = typer.Option(900.0, min=0.0, help="Only recover RUNNING batches older than this."),
) -> None:
    """Recover stale orphaned RUNNING batches after an unclean shutdown."""
    pipe = TenantPipeline(tenant_id)
    n = pipe.recovery.recover_interrupted_batches(stale_after_seconds=stale_after_seconds)
    typer.echo(json.dumps({"recovered_batches": n}, indent=2))


def _is_localhost_host(host: str) -> bool:
    return host.strip().lower().strip("[]") in {"127.0.0.1", "localhost", "::1"}


@app.command("serve")
def serve(host: str = "127.0.0.1", port: int = 8000) -> None:
    """Launch the FastAPI monitoring dashboard server."""
    if not _is_localhost_host(host) and not os.getenv("DB2PBIP_API_TOKEN", "").strip():
        typer.echo(
            "Refusing to bind non-localhost host without DB2PBIP_API_TOKEN set.",
            err=True,
        )
        raise typer.Exit(code=1)
    uvicorn.run("src.api.app:app", host=host, port=port, reload=False)


if __name__ == "__main__":
    app()
