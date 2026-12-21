"""Regression tests for Phase 1+ bug fixes."""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from src.cdc import SQLiteSimulatedCDCConnector, install_sqlite_cdc_triggers
from src.config import PlatformSettings
from src.connectors import ConnectionConfig, create_connector
from src.metadata import SchemaDiscoveryService
from src.pipeline import TenantPipeline


# --- Bug 1: Keyset pagination with NULL primary key values & source COUNT(*) reconciliation ---


def test_bug1_keyset_pagination_with_null_pk_loads_all_rows_and_reconciles_source_count(
    tmp_path: Path,
) -> None:
    src_db = tmp_path / "null_pk.db"
    c = sqlite3.connect(str(src_db))
    c.execute("CREATE TABLE items (id TEXT PRIMARY KEY, label TEXT NOT NULL)")
    c.executemany(
        "INSERT INTO items (id, label) VALUES (?, ?)",
        [
            (None, "null_a"),
            (None, "null_b"),
            ("k1", "one"),
            ("k2", "two"),
        ],
    )
    c.commit()
    c.close()

    conn = create_connector(
        ConnectionConfig(
            connection_id="null_pk",
            tenant_id="t_b1",
            name="NullPK",
            dialect="sqlite",
            database_name=str(src_db),
            read_only=True,
        )
    )
    try:
        batches = list(
            conn.iter_table_batches(
                "main",
                "items",
                ["id", "label"],
                batch_size=1,
                order_by_columns=["id"],
            )
        )
        rows = [r for b in batches for r in b]
        assert len(rows) == 4
        assert sorted(r["label"] for r in rows) == ["null_a", "null_b", "one", "two"]

        # Resuming after a NULL key is ambiguous and must fail loudly
        with pytest.raises(ValueError, match="NULL"):
            list(
                conn.iter_table_batches(
                    "main",
                    "items",
                    ["id", "label"],
                    batch_size=1,
                    order_by_columns=["id"],
                    resume_after_key={"id": None},
                )
            )

        # Full initial load at batch_size=1 must extract all 4 source rows and reconcile against COUNT(*)
        settings = PlatformSettings(storage_root=tmp_path / "storage")
        pipe = TenantPipeline("t_b1", settings=settings)
        res = pipe.run_initial_load(conn, batch_size=1)
        assert res["tables_loaded"] == 1
        # The 2 valid non-NULL PK rows are published; the 2 NULL PK rows are quarantined (2 + 2 == source COUNT(*) 4)
        assert len(res["processed_deltas"]["items"]) == 2
        q_files = list(pipe.paths.quarantine_table_dir("items").glob("*.parquet"))
        assert len(q_files) == 1
        assert pipe.reader.read_file_polars(q_files[0]).height == 2
    finally:
        conn.close()


def test_bug1_full_load_fails_reconciliation_if_extracted_count_mismatches_source_count(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    src_db = tmp_path / "mismatch.db"
    c = sqlite3.connect(str(src_db))
    c.execute("CREATE TABLE items (id TEXT PRIMARY KEY, label TEXT NOT NULL)")
    c.executemany(
        "INSERT INTO items (id, label) VALUES (?, ?)",
        [(None, "null_a"), ("k1", "one"), ("k2", "two"), ("k3", "three")],
    )
    c.commit()
    c.close()

    conn = create_connector(
        ConnectionConfig(
            connection_id="mm",
            tenant_id="t_b1_mm",
            name="MM",
            dialect="sqlite",
            database_name=str(src_db),
            read_only=True,
        )
    )
    try:
        # Simulate a broken pagination iterator that silently drops rows
        def _truncated(*args, **kwargs):
            yield [{"id": "k1", "label": "one"}]

        monkeypatch.setattr(conn, "iter_table_batches", _truncated)
        settings = PlatformSettings(storage_root=tmp_path / "storage")
        pipe = TenantPipeline("t_b1_mm", settings=settings)
        with pytest.raises(RuntimeError, match="Snapshot mismatch"):
            pipe.run_initial_load(conn, batch_size=1)
    finally:
        conn.close()


# --- Bug 2: SQLite CDC triggers with BLOB columns ---


def test_bug2_sqlite_cdc_triggers_handle_blob_columns_without_breaking_source_writes(
    tmp_path: Path,
) -> None:
    src_db = tmp_path / "blobs.db"
    c = sqlite3.connect(str(src_db))
    c.execute(
        "CREATE TABLE assets (id INTEGER PRIMARY KEY, payload BLOB, empty_blob BLOB, note TEXT)"
    )
    c.execute(
        "INSERT INTO assets VALUES (1, ?, ?, ?)",
        (b"\x01\x02\x03", b"", '{"__blob_hex__":"00"}'),
    )
    c.commit()
    c.close()

    install_sqlite_cdc_triggers(src_db, "assets", ["id"], ["id", "payload", "empty_blob", "note"])

    conn = create_connector(
        ConnectionConfig(
            connection_id="blobs",
            tenant_id="t_b2",
            name="Blobs",
            dialect="sqlite",
            database_name=str(src_db),
            read_only=True,
        )
    )
    cdc = SQLiteSimulatedCDCConnector(conn)  # type: ignore[arg-type]
    try:
        # Source INSERT, UPDATE, and DELETE with BLOB values must all succeed
        w = sqlite3.connect(str(src_db))
        w.execute(
            "INSERT INTO assets VALUES (2, ?, ?, ?)",
            (b"\xde\xad\xbe\xef", b"", '{"__blob_hex__":"FF"}'),
        )
        w.execute("UPDATE assets SET payload = ? WHERE id = 2", (b"\xca\xfe",))
        w.execute("DELETE FROM assets WHERE id = 1")
        w.commit()
        w.close()

        tbl = next(t for t in SchemaDiscoveryService().discover(conn) if t.table_name == "assets")
        batch = cdc.extract_changes(tbl, from_position="0")
        assert [e.operation for e in batch.events] == ["INSERT", "UPDATE", "DELETE"]
        ins, upd, dele = batch.events
        assert ins.after_image is not None
        assert ins.after_image["payload"] == b"\xde\xad\xbe\xef"
        assert ins.after_image["empty_blob"] == b""
        # Literal JSON text matching the sentinel shape must NOT be decoded as bytes
        assert ins.after_image["note"] == '{"__blob_hex__":"FF"}'
        assert upd.before_image is not None and upd.before_image["payload"] == b"\xde\xad\xbe\xef"
        assert upd.after_image is not None and upd.after_image["payload"] == b"\xca\xfe"
        assert dele.before_image is not None and dele.before_image["payload"] == b"\x01\x02\x03"
    finally:
        conn.close()


# --- Bug 3: Warehouse transform failure after CDC checkpoint commit ---


def test_bug3_warehouse_failure_does_not_commit_checkpoint_and_retry_updates_warehouse(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    src_db = tmp_path / "wh_fail.db"
    c = sqlite3.connect(str(src_db))
    c.executescript(
        """
        CREATE TABLE orders (order_id INTEGER PRIMARY KEY, order_date TEXT, total_amount REAL);
        INSERT INTO orders VALUES (1, '2026-01-01', 100.0);
        """
    )
    c.commit()
    c.close()
    install_sqlite_cdc_triggers(src_db, "orders", ["order_id"], ["order_id", "order_date", "total_amount"])

    settings = PlatformSettings(storage_root=tmp_path / "storage")
    pipe = TenantPipeline("t_b3", settings=settings)
    cfg = ConnectionConfig(
        connection_id="b3",
        tenant_id="t_b3",
        name="B3",
        dialect="sqlite",
        database_name=str(src_db),
        read_only=True,
    )
    conn = create_connector(cfg)
    cdc = SQLiteSimulatedCDCConnector(conn)  # type: ignore[arg-type]
    try:
        pipe.run_initial_load(conn, cdc_connector=cdc)
        pipe.design_and_build_warehouse(full_rebuild=True, project_name="B3BI")
        table_id = "b3::main.orders"
        assert pipe.checkpoints.get(cdc.connector_id, table_id).last_committed_position == "0"

        # Insert 5 rows (with batch_size=2 -> 3 batches)
        w = sqlite3.connect(str(src_db))
        w.executemany(
            "INSERT INTO orders VALUES (?, '2026-02-01', 50.0)",
            [(i,) for i in range(2, 7)],
        )
        w.commit()
        w.close()

        orig_apply = pipe.warehouse.apply_source_deltas

        def _boom(*args, **kwargs):
            raise RuntimeError("simulated warehouse failure")

        monkeypatch.setattr(pipe.warehouse, "apply_source_deltas", _boom)
        with pytest.raises(RuntimeError, match="simulated warehouse failure"):
            pipe.run_cdc_sync(conn, cdc, batch_size=2)

        # Checkpoint MUST NOT have advanced while warehouse publication failed
        assert pipe.checkpoints.get(cdc.connector_id, table_id).last_committed_position == "0"

        # Restore warehouse transform and retry: all 5 delta rows must reach the warehouse
        monkeypatch.setattr(pipe.warehouse, "apply_source_deltas", orig_apply)
        sync_res = pipe.run_cdc_sync(conn, cdc, batch_size=2)
        assert sync_res["events"]["inserts"] == 5
        fact_df = pipe.publisher.load_current_table("FactOrder")
        assert fact_df.height == 6
        assert pipe.checkpoints.get(cdc.connector_id, table_id).last_committed_position == "5"

        # Subsequent sync must be a clean no-op
        sync_res2 = pipe.run_cdc_sync(conn, cdc, batch_size=2)
        assert sync_res2["events"]["received"] == 0
    finally:
        conn.close()
