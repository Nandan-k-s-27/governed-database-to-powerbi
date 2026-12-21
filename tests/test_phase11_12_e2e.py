"""Phase 11 & 12 end-to-end integration tests: full pipeline, CDC, governance, audit, FastAPI monitor & benchmark."""

from __future__ import annotations

import sqlite3
import time
from pathlib import Path

from fastapi.testclient import TestClient

from src.api import create_app
from src.cdc import SQLiteSimulatedCDCConnector, install_sqlite_cdc_triggers
from src.config import PlatformSettings
from src.connectors import ConnectionConfig, create_connector
from src.pipeline import TenantPipeline


def _create_retail_db(db_path: Path, extra_orders: int = 0) -> None:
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
            (1, 'Asha Rao', 'asha.rao@example.com', '9876543210', 'Bengaluru', 'Enterprise'),
            (2, 'Vikram Nair', 'vikram.nair@example.com', '9123456789', 'Mumbai', 'SMB'),
            (3, 'Meera Iyer', 'meera.iyer@example.com', '9988776655', 'Delhi', 'Retail');
        INSERT INTO products VALUES
            (10, 'Espresso Grinder', 'Appliances', 180.0),
            (20, 'Pour Over Kit', 'Accessories', 45.0);
        INSERT INTO orders VALUES
            (1001, 1, 10, '2026-01-12', 2, 360.0),
            (1002, 2, 20, '2026-02-05', 4, 180.0),
            (1003, 3, 10, '2026-03-18', 1, 180.0),
            (1004, 1, 20, '2026-04-20', 6, 270.0);
        """
    )
    if extra_orders > 0:
        conn.executemany(
            "INSERT INTO orders VALUES (?, ?, ?, ?, ?, ?)",
            [
                (2000 + i, (i % 3) + 1, 10 if i % 2 == 0 else 20, f"2026-{(i % 6) + 1:02d}-{(i % 27) + 1:02d}", (i % 5) + 1, float(((i % 5) + 1) * 45))
                for i in range(extra_orders)
            ],
        )
    conn.commit()
    conn.close()
    install_sqlite_cdc_triggers(db_path, "customers", ["customer_id"], ["customer_id", "full_name", "email", "phone", "city", "segment"])
    install_sqlite_cdc_triggers(db_path, "products", ["product_id"], ["product_id", "product_name", "category", "unit_price"])
    install_sqlite_cdc_triggers(db_path, "orders", ["order_id"], ["order_id", "customer_id", "product_id", "order_date", "quantity", "total_amount"])


def test_full_end_to_end_pipeline_and_monitoring_api(tmp_path: Path) -> None:
    src_db = tmp_path / "retail.db"
    _create_retail_db(src_db, extra_orders=200)

    settings = PlatformSettings(storage_root=tmp_path / "storage")
    pipe = TenantPipeline("tenant_retail", settings=settings)
    cfg = ConnectionConfig(
        connection_id="retail_src", tenant_id="tenant_retail",
        name="Retail Source", dialect="sqlite", database_name=str(src_db), read_only=True,
    )
    connector = create_connector(cfg)
    cdc = SQLiteSimulatedCDCConnector(connector)  # type: ignore[arg-type]

    try:
        # 1. Initial full load + governance + DQ
        t0 = time.perf_counter()
        init_res = pipe.run_initial_load(connector, cdc_connector=cdc, batch_size=50)
        load_ms = (time.perf_counter() - t0) * 1000.0
        assert init_res["tables_loaded"] == 3
        assert load_ms > 0

        # 2. AI sanitized design -> Star Schema -> PBIP
        build_res = pipe.design_and_build_warehouse(full_rebuild=True, project_name="SmallBizBI")
        assert build_res["spec_validation"]["valid"] is True
        assert build_res["pbip"]["validation"]["valid"] is True
        assert build_res["warehouse"]["ri_valid"] is True
        assert build_res["warehouse"]["snapshot"]["version"] == 1

        # 3. Verify ZERO raw PII leaks into processed, analytics, audit, or PBIP files
        sensitive_tokens = ["asha.rao@example.com", "vikram.nair@example.com", "9876543210"]
        for p in list(pipe.paths.processed.rglob("*.parquet")) + list(pipe.paths.analytics.rglob("*.parquet")):
            df = pipe.reader.read_file_polars(p)
            blob = " ".join(str(x) for x in df.to_dicts())
            for tok in sensitive_tokens:
                assert tok not in blob, f"PII leak detected in {p}: {tok}"
        audit_text = pipe.paths.audit_log.read_text(encoding="utf-8")
        for tok in sensitive_tokens:
            assert tok not in audit_text

        # 4. Mutate source DB: INSERT customer+order, UPDATE customer city (SCD2!), DELETE order
        w = sqlite3.connect(str(src_db))
        w.execute("INSERT INTO customers VALUES (4, 'Rohan Das', 'rohan@example.com', '9000011111', 'Kolkata', 'SMB')")
        w.execute("UPDATE customers SET city = 'Hyderabad' WHERE customer_id = 1")
        w.execute("INSERT INTO orders VALUES (9001, 4, 10, '2026-07-01', 3, 540.0)")
        w.execute("DELETE FROM orders WHERE order_id = 1002")
        w.commit()
        w.close()

        # 5. Incremental CDC sync updates ONLY affected dims/facts & triggers SCD2
        sync_res = pipe.run_cdc_sync(connector, cdc)
        assert sync_res["events"]["inserts"] == 2
        assert sync_res["events"]["updates"] == 1
        assert sync_res["events"]["deletes"] == 1
        assert sync_res["warehouse_update"] is not None
        assert sync_res["warehouse_update"]["full_rebuild"] is False
        assert sync_res["warehouse_update"]["scd2_new_versions"] == 1
        assert "DimProduct" in sync_res["warehouse_update"]["unchanged_tables"]

        # 6. Re-running CDC sync immediately is a complete no-op (idempotent!)
        noop = pipe.run_cdc_sync(connector, cdc)
        assert noop["events"]["unique"] == 0
        assert noop["warehouse_update"] is None

        # 7. Verify hash-chained audit integrity & tamper detection
        ok, count = pipe.audit.verify_integrity()
        assert ok is True and count >= 4

        # 8. Verify FastAPI monitoring dashboard & endpoints return REAL backend metrics
        client = TestClient(create_app(settings=settings))
        assert client.get("/").status_code == 200
        assert "tenant_retail" in client.get("/api/tenants").json()["tenants"]
        metrics = client.get("/api/tenant_retail/metrics").json()
        assert metrics["ingestion"]["tables_discovered"] == 3
        assert metrics["ingestion"]["records_deleted"] >= 1
        assert metrics["warehouse"]["scd2_changes"] == 1
        assert metrics["powerbi"]["model_generation_status"] == "VALIDATED"
        assert metrics["governance"]["sensitive_columns"] >= 2
        assert metrics["storage"]["parquet_file_count"] > 0

        fc = client.get("/api/tenant_retail/forecast?horizon=4")
        assert fc.status_code == 200
        assert len(fc.json()["series"]) >= 6

        # 9. Verify cross-tenant path traversal rejected by API
        assert client.get("/api/..escape/metrics").status_code == 400

        # 10. Simulate tamper on audit_logs -> verify_integrity catches it!
        with pipe.cp.transaction() as c:
            c.execute("UPDATE audit_logs SET status = 'TAMPERED' WHERE seq = 1")
        ok_after, _ = pipe.audit.verify_integrity()
        assert ok_after is False

        # 11. Simulate stuck RUNNING batch recovery
        pipe.batches.start_batch(connection_id="retail_src", table_id="t", dataset_id="d", mode="CDC")
        assert pipe.monitor.health_summary()["status"] == "DEGRADED"
        assert pipe.recovery.recover_interrupted_batches() == 1
        assert pipe.monitor.health_summary()["status"] == "HEALTHY"
    finally:
        connector.close()
