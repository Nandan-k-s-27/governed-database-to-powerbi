"""Phase 2 tests: connectors, read-only guard, discovery, metadata registry, schema drift."""

from __future__ import annotations

import sqlite3
from pathlib import Path
import pytest

from src.config import LocalEncryptedSecretsManager, PlatformSettings
from src.config.control_plane import ControlPlaneDB
from src.connectors import ConnectionConfig, create_connector
from src.connectors.mysql_connector import MySQLConnector
from src.connectors.postgres_connector import PostgresConnector
from src.connectors.sqlserver_connector import SQLServerConnector
from src.metadata import MetadataRegistry, SchemaDiscoveryService, select_extraction_strategy


def _create_sample_sqlite(db_path: Path) -> None:
    conn = sqlite3.connect(str(db_path))
    conn.executescript(
        """
        PRAGMA foreign_keys = ON;
        CREATE TABLE customers (
            customer_id INTEGER PRIMARY KEY,
            full_name TEXT NOT NULL,
            email TEXT,
            city TEXT,
            updated_at TEXT
        );
        CREATE TABLE products (
            product_id INTEGER PRIMARY KEY,
            sku TEXT UNIQUE NOT NULL,
            product_name TEXT NOT NULL,
            category TEXT NOT NULL,
            unit_price REAL NOT NULL
        );
        CREATE TABLE order_items (
            order_id INTEGER NOT NULL,
            line_num INTEGER NOT NULL,
            product_id INTEGER NOT NULL,
            qty INTEGER NOT NULL,
            PRIMARY KEY (order_id, line_num),
            FOREIGN KEY (product_id) REFERENCES products(product_id)
        );
        CREATE TABLE audit_notes (
            note TEXT
        );
        INSERT INTO customers VALUES (1, 'Alice Smith', 'alice@example.com', 'Bengaluru', '2026-01-01T00:00:00Z');
        INSERT INTO products VALUES (10, 'SKU-1', 'Widget', 'Hardware', 25.0);
        INSERT INTO order_items VALUES (100, 1, 10, 2);
        INSERT INTO audit_notes VALUES ('no pk here');
        """
    )
    conn.commit()
    conn.close()


def test_sqlite_connector_read_only_and_discovery(tmp_path: Path) -> None:
    src_db = tmp_path / "source.db"
    _create_sample_sqlite(src_db)
    settings = PlatformSettings(storage_root=tmp_path / "storage")
    paths = settings.tenant_paths("t_meta")
    cp = ControlPlaneDB.for_tenant(paths)
    registry = MetadataRegistry(cp, "t_meta")

    cfg = ConnectionConfig(
        connection_id="src_sqlite",
        tenant_id="t_meta",
        name="Local Sample",
        dialect="sqlite",
        database_name=str(src_db),
        read_only=True,
    )
    conn = create_connector(cfg)
    try:
        health = conn.health_check()
        assert health.healthy is True
        assert health.read_only_enforced is True

        # Write attempts must be blocked on read-only connection
        with pytest.raises(PermissionError):
            conn.execute_read_only("DELETE FROM customers")

        svc = SchemaDiscoveryService()
        tables = svc.discover(conn)
        by_name = {t.table_name: t for t in tables}
        assert set(by_name) == {"customers", "products", "order_items", "audit_notes"}

        # Never assumes updated_at exists
        assert by_name["customers"].extraction_strategy == "timestamp_incremental"
        assert by_name["products"].extraction_strategy == "keyset_full_refresh"
        assert by_name["order_items"].has_composite_pk is True
        assert by_name["order_items"].extraction_strategy == "keyset_full_refresh"
        assert len(by_name["order_items"].foreign_keys) == 1
        assert by_name["audit_notes"].extraction_strategy == "full_reload"

        # Keyset batching with composite PK
        batches = list(
            conn.iter_table_batches(
                "main", "order_items", ["order_id", "line_num", "qty"],
                batch_size=1, order_by_columns=["order_id", "line_num"],
            )
        )
        assert len(batches) == 1 and batches[0][0]["order_id"] == 100

        # Persist in metadata registry & test schema drift
        registry.register_connection(cfg, status="healthy")
        for t in tables:
            drift = registry.register_discovered_table(cfg.connection_id, t)
            assert drift.drift_class == "NONE"

        # Apply a compatible schema change (add nullable column)
        w = sqlite3.connect(str(src_db))
        w.execute("ALTER TABLE products ADD COLUMN brand TEXT")
        w.commit()
        w.close()
        tables2 = svc.discover(conn)
        p2 = next(t for t in tables2 if t.table_name == "products")
        drift_compat = registry.register_discovered_table(cfg.connection_id, p2)
        assert drift_compat.drift_class == "COMPATIBLE"
        assert drift_compat.requires_publication_halt is False
        assert drift_compat.requires_governance_review is True

        # Apply a breaking schema change (remove column via copy)
        p3 = p2.model_copy(deep=True)
        p3.columns = [c for c in p3.columns if c.name != "category"]
        drift_break = registry.register_discovered_table(cfg.connection_id, p3)
        assert drift_break.drift_class == "BREAKING"
        assert drift_break.requires_publication_halt is True
        meta_p = registry.get_table("src_sqlite::main.products")
        assert meta_p is not None and meta_p["governance_status"] == "SUSPENDED_SCHEMA_BREAK"
    finally:
        conn.close()


def test_dialect_url_builders_resolve_secrets_without_storing_passwords(tmp_path: Path) -> None:
    vault = LocalEncryptedSecretsManager(storage_root=tmp_path, master_key="pw")
    vault.set_secret("sql_pw", "S3cr3t!", tenant_id="t1")

    ss = SQLServerConnector(
        ConnectionConfig(
            connection_id="ss", tenant_id="t1", name="SQL", dialect="sqlserver",
            host="localhost", database_name="sales", username="ro_user",
            password_secret_ref="sql_pw",
        ),
        secrets_manager=vault,
    )
    url_ss = ss._build_url()
    assert url_ss.drivername == "mssql+pyodbc"
    assert url_ss.query.get("ApplicationIntent") == "ReadOnly"
    assert url_ss.password == "S3cr3t!"

    pg = PostgresConnector(
        ConnectionConfig(
            connection_id="pg", tenant_id="t1", name="PG", dialect="postgresql",
            host="localhost", database_name="sales", username="ro_user",
            password_secret_ref="sql_pw",
        ),
        secrets_manager=vault,
    )
    url_pg = pg._build_url()
    assert url_pg.drivername == "postgresql+psycopg"
    assert url_pg.port == 5432

    my = MySQLConnector(
        ConnectionConfig(
            connection_id="my", tenant_id="t1", name="My", dialect="mysql",
            host="localhost", database_name="sales", username="ro_user",
            password_secret_ref="sql_pw",
        ),
        secrets_manager=vault,
    )
    url_my = my._build_url()
    assert url_my.drivername == "mysql+pymysql"
    assert url_my.port == 3306
