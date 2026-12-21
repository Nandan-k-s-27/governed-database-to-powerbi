"""Regression tests for Phase 1+ bug fixes."""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from src.config import PlatformSettings
from src.connectors import ConnectionConfig, create_connector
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
