"""Regression tests for Phase 1+ bug fixes."""

from __future__ import annotations

import sqlite3
from pathlib import Path

import polars as pl
import pytest

from src.cdc import (
    SQLiteSimulatedCDCConnector,
    SourceLogExpiredError,
    install_sqlite_cdc_triggers,
)
from src.config import PlatformSettings
from src.connectors import ConnectionConfig, create_connector
from src.metadata import SchemaDiscoveryService
from src.modeling import FactGenerator, FactSpec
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


# --- Bug 4: Keyless fact replaced by delta on incremental update ---


def test_bug4_keyless_fact_appends_safely_without_duplicating_on_replay() -> None:
    fg = FactGenerator()
    fact_spec = FactSpec(
        name="FactMetric",
        source_table="metrics",
        grain_description="one row per event",
        natural_keys=[],
        numeric_columns=["value"],
    )

    # Initial batch with two rows including identical amounts
    init_df, _, _, _ = fg.apply_fact_delta(
        fact_spec,
        pl.DataFrame(),
        [
            {"value": 1, "_cdc_pos": "1", "_cdc_event_ts": "2026-01-01T00:00:00Z"},
            {"value": 2, "_cdc_pos": "2", "_cdc_event_ts": "2026-01-01T00:00:01Z"},
        ],
        dim_specs={},
        dim_frames={},
    )
    assert sorted(init_df["value"].to_list()) == [1, 2]

    # Incremental delta [3] must preserve [1, 2] -> [1, 2, 3]
    delta = [{"value": 3, "_cdc_pos": "3", "_cdc_event_ts": "2026-01-01T00:00:02Z"}]
    after_df, _, stats1, _ = fg.apply_fact_delta(
        fact_spec, init_df, delta, dim_specs={}, dim_frames={}
    )
    assert sorted(after_df["value"].to_list()) == [1, 2, 3]
    assert stats1.inserts == 1

    # Replaying the same delta [3] must NOT duplicate it
    replay_df, _, stats_rep, _ = fg.apply_fact_delta(
        fact_spec, after_df, delta, dim_specs={}, dim_frames={}
    )
    assert sorted(replay_df["value"].to_list()) == [1, 2, 3]
    assert stats_rep.inserts == 0

    # A new event with the same measure value but a newer _cdc_pos MUST be appended
    dup_val_new_pos = [{"value": 3, "_cdc_pos": "4", "_cdc_event_ts": "2026-01-01T00:00:03Z"}]
    appended_df, _, stats_new, _ = fg.apply_fact_delta(
        fact_spec, replay_df, dup_val_new_pos, dim_specs={}, dim_frames={}
    )
    assert sorted(appended_df["value"].to_list()) == [1, 2, 3, 3]
    assert stats_new.inserts == 1

    # Replaying that new event is also idempotent
    replay2_df, _, stats_rep2, _ = fg.apply_fact_delta(
        fact_spec, appended_df, dup_val_new_pos, dim_specs={}, dim_frames={}
    )
    assert sorted(replay2_df["value"].to_list()) == [1, 2, 3, 3]
    assert stats_rep2.inserts == 0

    # Also test keyless fact rows without _cdc_pos (legacy frames / direct calls)
    legacy_existing = pl.DataFrame({"value": [1, 2], "_is_deleted": [False, False]})
    inc_no_pos = [{"value": 3}]
    leg1, _, _, _ = fg.apply_fact_delta(
        fact_spec, legacy_existing, inc_no_pos, dim_specs={}, dim_frames={}
    )
    assert sorted(leg1["value"].to_list()) == [1, 2, 3]
    leg_replay, _, leg_stats, _ = fg.apply_fact_delta(
        fact_spec, leg1, inc_no_pos, dim_specs={}, dim_frames={}
    )
    assert sorted(leg_replay["value"].to_list()) == [1, 2, 3]
    assert leg_stats.inserts == 0

    # Initial batch containing two truly identical rows keeps both rows
    same_init, _, _, _ = fg.apply_fact_delta(
        fact_spec,
        pl.DataFrame(),
        [{"value": 10}, {"value": 10}],
        dim_specs={},
        dim_frames={},
    )
    assert same_init["value"].to_list() == [10, 10]
    same_replay, _, same_rep_stats, _ = fg.apply_fact_delta(
        fact_spec,
        same_init,
        [{"value": 10}, {"value": 10}],
        dim_specs={},
        dim_frames={},
    )
    assert same_replay["value"].to_list() == [10, 10]
    assert same_rep_stats.inserts == 0

    # Soft delete on a keyless fact marks matching row deleted without dropping others
    del_ev = [{"value": 2, "_is_deleted": True, "_cdc_pos": "5", "_cdc_event_ts": "2026-01-01T00:00:04Z"}]
    after_del, _, del_stats, _ = fg.apply_fact_delta(
        fact_spec, replay2_df, del_ev, dim_specs={}, dim_frames={}, soft_delete=True
    )
    assert del_stats.deletes == 1
    assert sorted(after_del.filter(~pl.col("_is_deleted"))["value"].to_list()) == [1, 3, 3]
    # Replay of the same delete is idempotent
    del_replay, _, del_rep_stats, _ = fg.apply_fact_delta(
        fact_spec, after_del, del_ev, dim_specs={}, dim_frames={}, soft_delete=True
    )
    assert del_rep_stats.deletes == 0
    assert sorted(del_replay.filter(~pl.col("_is_deleted"))["value"].to_list()) == [1, 3, 3]


# --- Bug 5: Emptied _cdc_change_log goes undetected by check_log_retention ---


def test_bug5_emptied_sqlite_cdc_log_triggers_resnapshot_required(tmp_path: Path) -> None:
    src_db = tmp_path / "log_empty.db"
    c = sqlite3.connect(str(src_db))
    c.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT)")
    c.commit()
    c.close()
    install_sqlite_cdc_triggers(src_db, "items", ["id"], ["id", "val"])

    conn = create_connector(
        ConnectionConfig(
            connection_id="b5",
            tenant_id="t_b5",
            name="B5",
            dialect="sqlite",
            database_name=str(src_db),
            read_only=True,
        )
    )
    cdc = SQLiteSimulatedCDCConnector(conn)  # type: ignore[arg-type]
    try:
        tbl = next(t for t in SchemaDiscoveryService().discover(conn) if t.table_name == "items")

        # Fresh empty log with never-written sequence is valid at position 0
        assert cdc.check_log_retention(tbl, "0") is True

        # Insert 2 rows (seq 1, 2), then empty _cdc_change_log -> lost changes from pos 0
        w = sqlite3.connect(str(src_db))
        w.execute("INSERT INTO items VALUES (1, 'a')")
        w.execute("INSERT INTO items VALUES (2, 'b')")
        w.execute("DELETE FROM _cdc_change_log")
        w.commit()
        w.close()

        assert cdc.check_log_retention(tbl, "0") is False
        with pytest.raises(SourceLogExpiredError):
            cdc.extract_changes(tbl, "0")

        # capture_current_position must honor sqlite_sequence even when log table is empty
        assert cdc.capture_current_position() == "2"
        # No changes lost after seq 2 when seq == 2 and log is empty
        assert cdc.check_log_retention(tbl, "2") is True

        # Insert 2 more rows (seq 3, 4), then empty _cdc_change_log -> lost changes from pos 2
        w = sqlite3.connect(str(src_db))
        w.execute("INSERT INTO items VALUES (3, 'c')")
        w.execute("INSERT INTO items VALUES (4, 'd')")
        w.execute("DELETE FROM _cdc_change_log")
        w.commit()
        w.close()

        assert cdc.check_log_retention(tbl, "2") is False
        with pytest.raises(SourceLogExpiredError):
            cdc.extract_changes(tbl, "2")

        # Resetting sqlite_sequence while consumer is at pos 2 must also fail retention
        w = sqlite3.connect(str(src_db))
        w.execute("DELETE FROM sqlite_sequence WHERE name = '_cdc_change_log'")
        w.commit()
        w.close()
        assert cdc.check_log_retention(tbl, "2") is False

        # Purging seq 1 while seq 2 remains must fail retention for consumer at pos 0
        w = sqlite3.connect(str(src_db))
        w.execute("INSERT INTO items VALUES (5, 'e')")
        w.execute("INSERT INTO items VALUES (6, 'f')")
        w.execute("DELETE FROM _cdc_change_log WHERE seq_id = 1")
        w.commit()
        w.close()
        assert cdc.check_log_retention(tbl, "0") is False
    finally:
        conn.close()


# --- Bug 6: SQLite consistent_snapshot gives no isolation ---


@pytest.mark.parametrize("journal_mode", ["WAL", "DELETE"])
def test_bug6_sqlite_consistent_snapshot_isolates_reads_and_cdc_position(
    tmp_path: Path, journal_mode: str
) -> None:
    src_db = tmp_path / f"snap_{journal_mode.lower()}.db"
    c = sqlite3.connect(str(src_db))
    c.execute(f"PRAGMA journal_mode = {journal_mode}")
    c.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY, val TEXT)")
    c.execute("INSERT INTO orders VALUES (1, 'a')")
    c.commit()
    c.close()
    install_sqlite_cdc_triggers(src_db, "orders", ["id"], ["id", "val"])

    conn = create_connector(
        ConnectionConfig(
            connection_id=f"b6_{journal_mode.lower()}",
            tenant_id=f"t_b6_{journal_mode.lower()}",
            name="B6",
            dialect="sqlite",
            database_name=str(src_db),
            read_only=True,
        )
    )
    cdc = SQLiteSimulatedCDCConnector(conn)  # type: ignore[arg-type]
    try:
        with conn.consistent_snapshot() as snap_conn:
            # Read table and capture CDC position inside snapshot before concurrent write
            before_batches = list(
                conn.iter_table_batches("main", "orders", ["id", "val"], batch_size=10, conn=snap_conn)
            )
            assert [r["id"] for b in before_batches for r in b] == [1]

            w = sqlite3.connect(str(src_db), timeout=0.2)
            write_committed = False
            try:
                w.execute("INSERT INTO orders VALUES (2, 'b')")
                w.commit()
                write_committed = True
            except sqlite3.OperationalError:
                assert journal_mode == "DELETE"
                w.rollback()
            finally:
                w.close()

            if journal_mode == "WAL":
                assert write_committed is True

            # Inside the snapshot, row 2 MUST NOT be visible and CDC position MUST still be "0"
            during_batches = list(
                conn.iter_table_batches("main", "orders", ["id", "val"], batch_size=10, conn=snap_conn)
            )
            assert [r["id"] for b in during_batches for r in b] == [1]
            assert cdc.capture_current_position(conn=snap_conn) == "0"

        # After closing the snapshot, writes succeed (if previously blocked) and new reads see them
        if journal_mode == "DELETE":
            w = sqlite3.connect(str(src_db), timeout=1.0)
            w.execute("INSERT INTO orders VALUES (2, 'b')")
            w.commit()
            w.close()

        after_rows = conn.execute_read_only("SELECT id FROM orders ORDER BY id")
        assert [r["id"] for r in after_rows] == [1, 2]
        assert cdc.capture_current_position() == "1"
    finally:
        conn.close()


def test_bug6_full_load_captures_cdc_position_inside_sqlite_snapshot(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    src_db = tmp_path / "full_snap_wal.db"
    c = sqlite3.connect(str(src_db))
    c.execute("PRAGMA journal_mode = WAL")
    c.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY, val TEXT)")
    c.execute("INSERT INTO orders VALUES (1, 'a')")
    c.commit()
    c.close()
    install_sqlite_cdc_triggers(src_db, "orders", ["id"], ["id", "val"])

    conn = create_connector(
        ConnectionConfig(
            connection_id="b6_fl",
            tenant_id="t_b6_fl",
            name="B6FL",
            dialect="sqlite",
            database_name=str(src_db),
            read_only=True,
        )
    )
    cdc = SQLiteSimulatedCDCConnector(conn)  # type: ignore[arg-type]
    try:
        settings = PlatformSettings(storage_root=tmp_path / "storage")
        pipe = TenantPipeline("t_b6_fl", settings=settings)

        # Inject a concurrent WAL commit right after the snapshot opens, before position capture
        orig_cap = cdc.capture_current_position

        def _cap_with_concurrent_write(conn: object = None) -> str:
            w = sqlite3.connect(str(src_db), timeout=1.0)
            w.execute("INSERT INTO orders VALUES (2, 'b')")
            w.commit()
            w.close()
            return orig_cap(conn=conn)  # type: ignore[arg-type]

        monkeypatch.setattr(cdc, "capture_current_position", _cap_with_concurrent_write)
        pipe.run_initial_load(conn, cdc_connector=cdc)

        cp = pipe.checkpoints.get(cdc.connector_id, "b6_fl::main.orders")
        assert cp is not None
        # Snapshot saw only row 1, so captured CDC position MUST be "0" so row 2 is picked up by CDC!
        assert cp.last_committed_position == "0"
        assert len(pipe.reader.read_directory_polars(pipe.paths.processed_table_dir("orders"))) == 1

        monkeypatch.setattr(cdc, "capture_current_position", orig_cap)
        sync = pipe.run_cdc_sync(conn, cdc)
        assert sync["events"]["inserts"] == 1
        assert len(pipe.reader.read_directory_polars(pipe.paths.processed_table_dir("orders"))) == 2
    finally:
        conn.close()


# --- Bug 7: UPDATE that changes a primary key leaves the old row active ---


def test_bug7_pk_change_update_deletes_old_key_and_inserts_new_key_all_connectors(
    tmp_path: Path,
) -> None:
    from src.cdc import CDCEvent, PostgresCDCConnector, SQLServerCDCConnector, make_event_id
    from src.cdc.mysql_cdc import MySQLCDCConnector
    from src.connectors import MySQLConnector, PostgresConnector, SQLServerConnector
    from src.connectors.base_connector import DiscoveredColumn, DiscoveredTable
    from src.processing import IncrementalMergeEngine

    # 1. SQLite CDC connector + full pipeline (Silver & Fact)
    src_db = tmp_path / "pk_change.db"
    c = sqlite3.connect(str(src_db))
    c.executescript(
        """
        CREATE TABLE orders (order_id INTEGER PRIMARY KEY, order_date TEXT, total_amount REAL);
        INSERT INTO orders VALUES (100, '2026-01-10', 50.0);
        """
    )
    c.commit()
    c.close()
    install_sqlite_cdc_triggers(src_db, "orders", ["order_id"], ["order_id", "order_date", "total_amount"])

    settings = PlatformSettings(storage_root=tmp_path / "storage")
    pipe = TenantPipeline("t_b7", settings=settings)
    conn = create_connector(
        ConnectionConfig(
            connection_id="b7",
            tenant_id="t_b7",
            name="B7",
            dialect="sqlite",
            database_name=str(src_db),
            read_only=True,
        )
    )
    cdc = SQLiteSimulatedCDCConnector(conn)  # type: ignore[arg-type]
    try:
        pipe.run_initial_load(conn, cdc_connector=cdc)
        pipe.design_and_build_warehouse(full_rebuild=True, project_name="B7BI")

        w = sqlite3.connect(str(src_db))
        w.execute("UPDATE orders SET order_id = 200, total_amount = 75.0 WHERE order_id = 100")
        w.commit()
        w.close()

        tbl = next(t for t in SchemaDiscoveryService().discover(conn) if t.table_name == "orders")
        batch = cdc.extract_changes(tbl, from_position="0")
        assert [(e.operation, e.primary_key) for e in batch.events] == [
            ("DELETE", {"order_id": 100}),
            ("INSERT", {"order_id": 200}),
        ]

        sync = pipe.run_cdc_sync(conn, cdc)
        assert sync["events"]["deletes"] == 1
        assert sync["events"]["inserts"] == 1

        proc_df = pipe.reader.read_directory_polars(pipe.paths.processed_table_dir("orders"))
        active_proc = proc_df.filter(~pl.col("_is_deleted")).to_dicts()
        assert [r["order_id"] for r in active_proc] == [200]
        assert active_proc[0]["total_amount"] == 75.0

        fact_df = pipe.publisher.load_current_table("FactOrder")
        active_fact = fact_df.filter(~pl.col("_is_deleted")).to_dicts()
        assert [r["order_id"] for r in active_fact] == [200]
    finally:
        conn.close()

    # 2. Postgres wal2json connector
    pg_tbl = DiscoveredTable(
        database_name="db",
        schema_name="public",
        table_name="cust",
        columns=[
            DiscoveredColumn(name="id", ordinal_position=0, data_type="INT", is_primary_key=True),
            DiscoveredColumn(name="city", ordinal_position=1, data_type="TEXT"),
        ],
        primary_keys=["id"],
    )
    pg = PostgresCDCConnector(
        PostgresConnector(
            ConnectionConfig(connection_id="pg", tenant_id="t", name="pg", dialect="postgresql", database_name="db")
        )
    )
    pg_events = pg._parse_wal2json_rows(
        pg_tbl,
        [
            {
                "lsn": "0/2000",
                "xid": "11",
                "data": (
                    '{"change":[{"kind":"update","schema":"public","table":"cust",'
                    '"columnnames":["id","city"],"columnvalues":[2,"NYC"],'
                    '"oldkeys":{"keynames":["id"],"keyvalues":[1]}}]}'
                ),
            }
        ],
        from_position="0/1000",
    )
    assert [(e.operation, e.primary_key) for e in pg_events] == [
        ("DELETE", {"id": 1}),
        ("INSERT", {"id": 2}),
    ]
    assert pg_events[0].before_image == {"id": 1}
    assert pg_events[1].after_image == {"id": 2, "city": "NYC"}

    # 3. SQL Server CDC connector (UPDATE_BEFORE=3 + UPDATE_AFTER=4 changing PK)
    ss_tbl = pg_tbl.model_copy(update={"schema_name": "dbo"})
    ss = SQLServerCDCConnector(
        SQLServerConnector(
            ConnectionConfig(connection_id="ss", tenant_id="t", name="ss", dialect="sqlserver", database_name="db")
        )
    )
    ss_events = ss._convert_cdc_rows(
        ss_tbl,
        [
            {"__$operation": 3, "__$start_lsn": b"\x00\x02", "__$seqval": b"\x00\x02", "id": 1, "city": "LA"},
            {"__$operation": 4, "__$start_lsn": b"\x00\x02", "__$seqval": b"\x00\x02", "id": 2, "city": "NYC"},
        ],
    )
    assert [(e.operation, e.primary_key) for e in ss_events] == [
        ("DELETE", {"id": 1}),
        ("INSERT", {"id": 2}),
    ]
    assert ss_events[0].before_image == {"id": 1, "city": "LA"}
    assert ss_events[1].after_image == {"id": 2, "city": "NYC"}

    # 4. MySQL CDC connector normalizing provider UPDATE with changed PK
    class _FakeMySQLProvider:
        def read_events(self, **kwargs):
            return [
                CDCEvent(
                    event_id=make_event_id(
                        tenant_id="t",
                        connection_id="my",
                        table_id="my::db.cust",
                        source_position="mysql-bin.000001:200",
                        operation="UPDATE",
                        primary_key={"id": 2},
                    ),
                    tenant_id="t",
                    database_id="db",
                    connection_id="my",
                    table_name="cust",
                    table_id="my::db.cust",
                    primary_key={"id": 2},
                    operation="UPDATE",
                    before_image={"id": 1, "city": "LA"},
                    after_image={"id": 2, "city": "NYC"},
                    source_position="mysql-bin.000001:200",
                    event_timestamp="2026-01-01T00:00:00Z",
                )
            ]

    my = MySQLCDCConnector(
        MySQLConnector(
            ConnectionConfig(connection_id="my", tenant_id="t", name="my", dialect="mysql", database_name="db")
        ),
        stream_provider=_FakeMySQLProvider(),
    )
    my.check_log_retention = lambda table, last_position: True  # type: ignore[method-assign]
    my.capture_current_position = lambda: "mysql-bin.000001:200"  # type: ignore[method-assign]
    my_fetch = my.extract_changes(ss_tbl.model_copy(update={"schema_name": "db"}), "mysql-bin.000001:100", batch_size=1)
    assert [(e.operation, e.primary_key) for e in my_fetch.events] == [
        ("DELETE", {"id": 1}),
        ("INSERT", {"id": 2}),
    ]
    assert my_fetch.has_more is True

    # 5. Defense-in-depth: IncrementalMergeEngine handles an unsplit UPDATE with changed PK
    merge = IncrementalMergeEngine(PlatformSettings(storage_root=tmp_path / "m").tenant_paths("t_m"))
    merge.publish_initial_snapshot("cust", [{"id": 1, "city": "LA"}], batch_id="b0", primary_keys=["id"], snapshot_position="1")
    unsplit = CDCEvent(
        event_id=make_event_id(
            tenant_id="t_m", connection_id="c", table_id="t", source_position="2", operation="UPDATE", primary_key={"id": 2}
        ),
        tenant_id="t_m",
        database_id="db",
        connection_id="c",
        table_name="cust",
        table_id="t",
        primary_key={"id": 2},
        operation="UPDATE",
        before_image={"id": 1, "city": "LA"},
        after_image={"id": 2, "city": "NYC"},
        source_position="2",
        event_timestamp="2026-01-01T00:00:00Z",
    )
    m_res = merge.apply_cdc_events("cust", [unsplit], batch_id="b1", primary_keys=["id"], soft_delete=True)
    assert m_res.deletes_applied == 1
    assert m_res.inserts_applied == 1
    df_m = merge.reader.read_directory_polars(merge.paths.processed_table_dir("cust"))
    assert df_m.filter(~pl.col("_is_deleted"))["id"].to_list() == [2]


# --- Bug 8: PII primary key tokenized in rows but raw in event.primary_key / FK prefix mismatch ---


def test_bug8_pii_primary_key_and_foreign_key_tokenized_consistently_on_cdc(
    tmp_path: Path,
) -> None:
    src_db = tmp_path / "pii_pk.db"
    c = sqlite3.connect(str(src_db))
    c.executescript(
        """
        PRAGMA foreign_keys = ON;
        CREATE TABLE customers (
            email TEXT PRIMARY KEY,
            city TEXT NOT NULL,
            phone TEXT
        );
        CREATE TABLE orders (
            order_id INTEGER PRIMARY KEY,
            customer_email TEXT NOT NULL,
            order_date TEXT NOT NULL,
            total_amount REAL NOT NULL,
            FOREIGN KEY (customer_email) REFERENCES customers(email)
        );
        INSERT INTO customers VALUES ('alice@example.com', 'Bengaluru', '9876543210');
        INSERT INTO orders VALUES (1, 'alice@example.com', '2026-01-10', 100.0);
        """
    )
    c.commit()
    c.close()
    install_sqlite_cdc_triggers(src_db, "customers", ["email"], ["email", "city", "phone"])
    install_sqlite_cdc_triggers(src_db, "orders", ["order_id"], ["order_id", "customer_email", "order_date", "total_amount"])

    settings = PlatformSettings(storage_root=tmp_path / "storage")
    pipe = TenantPipeline("t_b8", settings=settings)
    conn = create_connector(
        ConnectionConfig(
            connection_id="b8",
            tenant_id="t_b8",
            name="B8",
            dialect="sqlite",
            database_name=str(src_db),
            read_only=True,
        )
    )
    cdc = SQLiteSimulatedCDCConnector(conn)  # type: ignore[arg-type]
    try:
        pipe.run_initial_load(conn, cdc_connector=cdc)

        # FK join between processed orders.customer_email and customers.email must match!
        cust0 = pipe.reader.read_directory_polars(pipe.paths.processed_table_dir("customers")).to_dicts()
        ord0 = pipe.reader.read_directory_polars(pipe.paths.processed_table_dir("orders")).to_dicts()
        assert len(cust0) == 1
        assert "alice@example.com" not in cust0[0]["email"]
        assert ord0[0]["customer_email"] == cust0[0]["email"]

        # UPDATE customer -> MUST update the existing row, NOT create a second row!
        w = sqlite3.connect(str(src_db))
        w.execute("UPDATE customers SET city = 'Mumbai' WHERE email = 'alice@example.com'")
        w.commit()
        w.close()

        sync_upd = pipe.run_cdc_sync(conn, cdc)
        assert sync_upd["events"]["updates"] == 1
        assert sync_upd["events"]["inserts"] == 0
        cust1 = pipe.reader.read_directory_polars(pipe.paths.processed_table_dir("customers")).to_dicts()
        assert len(cust1) == 1
        assert cust1[0]["city"] == "Mumbai"
        assert cust1[0]["email"] == cust0[0]["email"]

        # DELETE customer with before_image=None (minimal DELETE event) must still tokenize primary_key!
        from src.cdc import CDCEvent, make_event_id
        from src.governance import AccessContext

        del_ev = CDCEvent(
            event_id=make_event_id(
                tenant_id="t_b8",
                connection_id="b8",
                table_id="b8::main.customers",
                source_position="99",
                operation="DELETE",
                primary_key={"email": "alice@example.com"},
            ),
            tenant_id="t_b8",
            database_id=str(src_db),
            connection_id="b8",
            table_name="customers",
            table_id="b8::main.customers",
            primary_key={"email": "alice@example.com"},
            operation="DELETE",
            before_image=None,
            after_image=None,
            source_position="99",
            event_timestamp="2026-02-01T00:00:00Z",
        )
        eng_ctx = AccessContext(actor="p", role="DATA_ENGINEER", tenant_id="t_b8", purpose="transformation")
        gov_evs, suspended, _ = pipe.governance.govern_cdc_events(eng_ctx, [del_ev], primary_keys={"email"})
        assert suspended is False
        assert gov_evs[0].primary_key["email"] == cust0[0]["email"]
        assert "alice@example.com" not in str(gov_evs[0].primary_key)

        # Merge that DELETE event -> marks the single row deleted!
        m_res = pipe.merge.apply_cdc_events("customers", gov_evs, batch_id="del99", primary_keys=["email"], soft_delete=True)
        assert m_res.deletes_applied == 1
        cust2 = pipe.reader.read_directory_polars(pipe.paths.processed_table_dir("customers"))
        assert cust2.filter(~pl.col("_is_deleted")).height == 0

        # Also verify a FK column classified as RESTRICTED/MASK (e.g. phone/ssn PK+FK) is TOKENIZED, not dropped/masked
        pipe.registry.register_discovered_table(
            "b8",
            next(t for t in SchemaDiscoveryService().discover(conn) if t.table_name == "customers"),
        )
        from src.connectors.base_connector import DiscoveredColumn, DiscoveredForeignKey, DiscoveredTable
        pipe.registry.register_discovered_table(
            "b8",
            DiscoveredTable(
                database_name="x",
                schema_name="main",
                table_name="phone_users",
                columns=[
                    DiscoveredColumn(name="phone", ordinal_position=0, data_type="TEXT", is_primary_key=True),
                    DiscoveredColumn(name="note", ordinal_position=1, data_type="TEXT"),
                ],
                primary_keys=["phone"],
            ),
        )
        pipe.registry.register_discovered_table(
            "b8",
            DiscoveredTable(
                database_name="x",
                schema_name="main",
                table_name="calls",
                columns=[
                    DiscoveredColumn(name="call_id", ordinal_position=0, data_type="INT", is_primary_key=True),
                    DiscoveredColumn(name="caller_phone", ordinal_position=1, data_type="TEXT", is_foreign_key=True, fk_target="main.phone_users.phone"),
                ],
                primary_keys=["call_id"],
                foreign_keys=[
                    DiscoveredForeignKey(constrained_columns=["caller_phone"], referred_schema="main", referred_table="phone_users", referred_columns=["phone"])
                ],
            ),
        )
        r_u = pipe.governance.enforce_and_transform(
            eng_ctx, table_id="b8::main.phone_users", table_name="phone_users",
            rows=[{"phone": "9876543210", "note": "ok"}], action="write_processed", primary_keys={"phone"},
        )
        r_c = pipe.governance.enforce_and_transform(
            eng_ctx, table_id="b8::main.calls", table_name="calls",
            rows=[{"call_id": 1, "caller_phone": "9876543210"}], action="write_processed", primary_keys={"call_id"},
        )
        assert r_u.rows[0]["phone"].startswith("tok_")
        assert r_c.rows[0]["caller_phone"] == r_u.rows[0]["phone"]
    finally:
        conn.close()


# --- Bug 9: design_and_build_warehouse(full_rebuild=True) erases SCD2 history ---


def test_bug9_full_rebuild_preserves_existing_scd2_dimension_history(tmp_path: Path) -> None:
    src_db = tmp_path / "scd2_rebuild.db"
    c = sqlite3.connect(str(src_db))
    c.executescript(
        """
        CREATE TABLE customers (
            customer_id INTEGER PRIMARY KEY,
            city TEXT NOT NULL
        );
        CREATE TABLE orders (
            order_id INTEGER PRIMARY KEY,
            customer_id INTEGER NOT NULL,
            order_date TEXT NOT NULL,
            total_amount REAL NOT NULL
        );
        INSERT INTO customers VALUES (1, 'Bengaluru');
        INSERT INTO orders VALUES (10, 1, '2026-01-15', 100.0);
        """
    )
    c.commit()
    c.close()
    install_sqlite_cdc_triggers(src_db, "customers", ["customer_id"], ["customer_id", "city"])
    install_sqlite_cdc_triggers(src_db, "orders", ["order_id"], ["order_id", "customer_id", "order_date", "total_amount"])

    settings = PlatformSettings(storage_root=tmp_path / "storage")
    pipe = TenantPipeline("t_b9", settings=settings)
    conn = create_connector(
        ConnectionConfig(
            connection_id="b9",
            tenant_id="t_b9",
            name="B9",
            dialect="sqlite",
            database_name=str(src_db),
            read_only=True,
        )
    )
    cdc = SQLiteSimulatedCDCConnector(conn)  # type: ignore[arg-type]
    try:
        pipe.run_initial_load(conn, cdc_connector=cdc)
        pipe.design_and_build_warehouse(full_rebuild=True, project_name="B9BI")
        v1_dim = pipe.publisher.load_current_table("DimCustomer")
        assert v1_dim.height == 2  # Unknown + customer 1 (Bengaluru)

        w = sqlite3.connect(str(src_db))
        w.execute("UPDATE customers SET city = 'Hyderabad' WHERE customer_id = 1")
        w.commit()
        w.close()

        sync = pipe.run_cdc_sync(conn, cdc)
        assert sync["warehouse_update"]["scd2_new_versions"] == 1
        before_rebuild = pipe.publisher.load_current_table("DimCustomer")
        assert before_rebuild.height == 3  # Unknown + v1 Bengaluru (closed) + v2 Hyderabad (current)
        before_fact_sk = pipe.publisher.load_current_table("FactOrder")["customer_sk"][0]

        # Rebuilding the warehouse MUST preserve all 3 SCD2 dimension rows and historical fact SK!
        pipe.design_and_build_warehouse(full_rebuild=True, project_name="B9BI")
        after_rebuild = pipe.publisher.load_current_table("DimCustomer")
        assert after_rebuild.height == 3
        c1_rows = after_rebuild.filter(pl.col("customer_id") == 1).sort("version_number").to_dicts()
        assert [(r["city"], r["is_current"]) for r in c1_rows] == [
            ("Bengaluru", False),
            ("Hyderabad", True),
        ]
        after_fact_sk = pipe.publisher.load_current_table("FactOrder")["customer_sk"][0]
        assert after_fact_sk == before_fact_sk

        # Incompatible dimension key change without reset_history=True must fail loudly
        spec = pipe.load_star_schema_spec()
        bad_spec = spec.model_copy(deep=True)
        for d in bad_spec.dimensions:
            if d.name == "DimCustomer":
                d.natural_keys = ["new_customer_key"]
        with pytest.raises(ValueError, match="history"):
            pipe.warehouse.apply_source_deltas(bad_spec, {"customers": [{"customer_id": 1, "city": "Hyderabad"}]}, full_rebuild=True)
    finally:
        conn.close()


# --- Bug 10: Keyless table aborts entire CDC sync instead of isolating per-table failure ---


def test_bug10_keyless_table_is_isolated_and_reported_without_aborting_other_tables(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    src_db = tmp_path / "keyless_iso.db"
    c = sqlite3.connect(str(src_db))
    c.executescript(
        """
        CREATE TABLE a_keyless_logs (msg TEXT NOT NULL, created_at TEXT NOT NULL);
        CREATE TABLE orders (order_id INTEGER PRIMARY KEY, order_date TEXT NOT NULL, total_amount REAL NOT NULL);
        CREATE TABLE z_flaky (id INTEGER PRIMARY KEY, note TEXT NOT NULL);
        INSERT INTO a_keyless_logs VALUES ('init', '2026-01-01');
        INSERT INTO orders VALUES (1, '2026-01-01', 100.0);
        INSERT INTO z_flaky VALUES (1, 'ok');
        """
    )
    c.commit()
    c.close()
    install_sqlite_cdc_triggers(src_db, "a_keyless_logs", [], ["msg", "created_at"])
    install_sqlite_cdc_triggers(src_db, "orders", ["order_id"], ["order_id", "order_date", "total_amount"])
    install_sqlite_cdc_triggers(src_db, "z_flaky", ["id"], ["id", "note"])

    settings = PlatformSettings(storage_root=tmp_path / "storage")
    pipe = TenantPipeline("t_b10", settings=settings)
    conn = create_connector(
        ConnectionConfig(
            connection_id="b10",
            tenant_id="t_b10",
            name="B10",
            dialect="sqlite",
            database_name=str(src_db),
            read_only=True,
        )
    )
    cdc = SQLiteSimulatedCDCConnector(conn)  # type: ignore[arg-type]
    try:
        pipe.run_initial_load(conn, cdc_connector=cdc)
        pipe.design_and_build_warehouse(full_rebuild=True, project_name="B10BI")

        w = sqlite3.connect(str(src_db))
        w.execute("INSERT INTO a_keyless_logs VALUES ('new_log', '2026-02-01')")
        w.execute("INSERT INTO orders VALUES (2, '2026-02-01', 250.0)")
        w.execute("INSERT INTO z_flaky VALUES (2, 'boom')")
        w.commit()
        w.close()

        orig_extract = cdc.extract_changes

        def _extract_with_flaky(tbl, from_pos, batch_size=5000):
            if tbl.table_name == "z_flaky":
                raise RuntimeError("transient read error on z_flaky")
            return orig_extract(tbl, from_pos, batch_size=batch_size)

        monkeypatch.setattr(cdc, "extract_changes", _extract_with_flaky)

        sync = pipe.run_cdc_sync(conn, cdc)
        # Keyless and flaky tables are isolated and reported; healthy 'orders' still syncs!
        assert "a_keyless_logs" in sync["failed_tables"]
        assert "primary_keys" in sync["failed_tables"]["a_keyless_logs"]
        assert "z_flaky" in sync["failed_tables"]
        assert "transient read error" in sync["failed_tables"]["z_flaky"]
        assert sync["events"]["inserts"] == 1

        orders_df = pipe.reader.read_directory_polars(pipe.paths.processed_table_dir("orders"))
        assert sorted(orders_df["order_id"].to_list()) == [1, 2]
        assert pipe.publisher.load_current_table("FactOrder").height == 2

        # Checkpoints for failed tables MUST NOT advance
        assert pipe.checkpoints.get(cdc.connector_id, "b10::main.a_keyless_logs").last_committed_position == "0"
        assert pipe.checkpoints.get(cdc.connector_id, "b10::main.z_flaky").last_committed_position == "0"
        assert pipe.checkpoints.get(cdc.connector_id, "b10::main.orders").last_committed_position == "2"

        # Audit log records the per-table failures
        recent_actions = [a["action"] for a in pipe.audit.recent(limit=20)]
        assert "table_sync_failed" in recent_actions
    finally:
        conn.close()


# --- Bug 11: Mixed int/float/text crashes full load; CDC text turns numeric col to string ---


def test_bug11_mixed_types_quarantined_and_schema_unified_across_chunks_and_cdc(
    tmp_path: Path,
) -> None:
    src_db = tmp_path / "mixed_types.db"
    c = sqlite3.connect(str(src_db))
    c.executescript(
        """
        CREATE TABLE metrics (
            id INTEGER PRIMARY KEY,
            amount REAL,
            qty INTEGER
        );
        INSERT INTO metrics VALUES (1, 10, 2);
        INSERT INTO metrics VALUES (2, 2.5, 4);
        INSERT INTO metrics VALUES (3, 'bad_amount', 5);
        INSERT INTO metrics VALUES (4, 15.0, 'bad_qty');
        INSERT INTO metrics VALUES (5, 20, 3);
        """
    )
    c.commit()
    c.close()
    install_sqlite_cdc_triggers(src_db, "metrics", ["id"], ["id", "amount", "qty"])

    settings = PlatformSettings(storage_root=tmp_path / "storage")
    pipe = TenantPipeline("t_b11", settings=settings)
    conn = create_connector(
        ConnectionConfig(
            connection_id="b11",
            tenant_id="t_b11",
            name="B11",
            dialect="sqlite",
            database_name=str(src_db),
            read_only=True,
        )
    )
    cdc = SQLiteSimulatedCDCConnector(conn)  # type: ignore[arg-type]
    try:
        # batch_size=1 forces cross-chunk unification (chunk 1 int 10, chunk 2 float 2.5, chunk 3 str 'bad_amount')
        init_res = pipe.run_initial_load(conn, cdc_connector=cdc, batch_size=1)
        assert init_res["tables_loaded"] == 1

        proc_df = pipe.reader.read_directory_polars(pipe.paths.processed_table_dir("metrics"))
        assert proc_df.height == 3
        assert sorted(proc_df["id"].to_list()) == [1, 2, 5]
        assert proc_df.schema["amount"] == pl.Float64
        assert proc_df.schema["qty"] == pl.Int64

        q_files = list(pipe.paths.quarantine_table_dir("metrics").glob("*.parquet"))
        assert len(q_files) >= 1
        q_df = pipe.reader.read_directory_polars(pipe.paths.quarantine_table_dir("metrics"))
        assert q_df.height == 2

        # CDC text arriving into numeric column MUST be quarantined/DLQ'd and MUST NOT turn column to String!
        w = sqlite3.connect(str(src_db))
        w.execute("INSERT INTO metrics VALUES (6, 'oops_text', 1)")
        w.execute("INSERT INTO metrics VALUES (7, 30.25, 8)")
        w.commit()
        w.close()

        sync = pipe.run_cdc_sync(conn, cdc)
        assert sync["events"]["inserts"] == 1
        after_df = pipe.reader.read_directory_polars(pipe.paths.processed_table_dir("metrics"))
        assert after_df.schema["amount"] == pl.Float64
        assert after_df.schema["qty"] == pl.Int64
        assert sorted(after_df["id"].to_list()) == [1, 2, 5, 7]
        assert len(pipe.dlq.list_open()) == 1

        # Direct IncrementalMergeEngine call with text into numeric column must fail loudly, not stringify
        from src.cdc import CDCEvent, make_event_id

        bad_ev = CDCEvent(
            event_id=make_event_id(
                tenant_id="t_b11", connection_id="b11", table_id="b11::main.metrics",
                source_position="99", operation="INSERT", primary_key={"id": 99},
            ),
            tenant_id="t_b11", database_id=str(src_db), connection_id="b11",
            table_name="metrics", table_id="b11::main.metrics",
            primary_key={"id": 99}, operation="INSERT",
            after_image={"id": 99, "amount": "still_bad", "qty": 1},
            source_position="99", event_timestamp="2026-02-01T00:00:00Z",
        )
        with pytest.raises(ValueError, match="amount"):
            pipe.merge.apply_cdc_events("metrics", [bad_ev], batch_id="bad99", primary_keys=["id"])
    finally:
        conn.close()


# --- Bug 12: Broken date_to_surrogate_key parsing & unbounded DimDate sentinel expansion ---


def test_bug12_date_to_surrogate_key_validates_dates_and_bounds_dim_date_sentinel(
    tmp_path: Path,
) -> None:
    from datetime import date, datetime, timezone
    from src.modeling import (
        DimensionGenerator,
        DimensionSpec,
        FactSpec,
        RelationshipSpec,
        StarSchemaSpec,
        UNKNOWN_SK,
        date_to_surrogate_key,
    )
    from src.warehouse import IncrementalWarehouseTransformer

    # Invalid & ambiguous dates must return UNKNOWN_SK (-1)
    assert date_to_surrogate_key("2026-02-30") == UNKNOWN_SK
    assert date_to_surrogate_key("20260230") == UNKNOWN_SK
    assert date_to_surrogate_key("03/04/2026") == UNKNOWN_SK
    assert date_to_surrogate_key("2026-03-04T99:99:99Z") == UNKNOWN_SK
    assert date_to_surrogate_key("9999-12-31") == UNKNOWN_SK
    assert date_to_surrogate_key("0001-01-01") == UNKNOWN_SK
    assert date_to_surrogate_key(True) == UNKNOWN_SK
    assert date_to_surrogate_key("") == UNKNOWN_SK

    # Valid formats must parse accurately
    assert date_to_surrogate_key("2026-1-5") == 20260105
    assert date_to_surrogate_key("2026-03-04") == 20260304
    assert date_to_surrogate_key("2026-03-04T12:30:00Z") == 20260304
    assert date_to_surrogate_key("20260304") == 20260304
    assert date_to_surrogate_key(20260304) == 20260304
    assert date_to_surrogate_key(date(2026, 3, 4)) == 20260304
    assert date_to_surrogate_key(datetime(2026, 3, 4, 10, 0, tzinfo=timezone.utc)) == 20260304
    # 1700000000 == 2023-11-14T22:13:20Z (seconds) and *1000 (milliseconds)
    assert date_to_surrogate_key(1700000000) == 20231114
    assert date_to_surrogate_key(1700000000000) == 20231114
    assert date_to_surrogate_key(1700000000.5) == 20231114

    # build_dim_date rejects unbounded ranges explicitly
    with pytest.raises(ValueError, match="year"):
        DimensionGenerator().build_dim_date(start_year=2022, end_year=9999)

    # Year-9999 sentinel in a fact row must NOT blow up DimDate and must keep RI valid
    paths = PlatformSettings(storage_root=tmp_path / "storage").tenant_paths("t_b12")
    from src.config.control_plane import ControlPlaneDB

    cp = ControlPlaneDB.for_tenant(paths)
    wh = IncrementalWarehouseTransformer(paths, cp)
    spec = StarSchemaSpec(
        tenant_id="t_b12",
        dimensions=[
            DimensionSpec(
                name="DimDate",
                source_table="__generated__",
                surrogate_key="date_sk",
                natural_keys=["date_iso"],
                attributes=["date_iso", "year", "quarter", "month_number", "month_name", "year_month"],
                scd_type=0,
            ),
        ],
        facts=[
            FactSpec(
                name="FactSale",
                source_table="sales",
                grain_description="per sale_id",
                natural_keys=["sale_id"],
                date_column="sale_date",
                numeric_columns=["amount"],
            )
        ],
        relationships=[
            RelationshipSpec(
                from_table="FactSale", from_column="date_sk", to_table="DimDate", to_column="date_sk"
            )
        ],
    )
    res = wh.apply_source_deltas(
        spec,
        {
            "sales": [
                {"sale_id": 1, "sale_date": "2026-06-01", "amount": 50.0},
                {"sale_id": 2, "sale_date": "9999-12-31", "amount": 0.0},
            ]
        },
        full_rebuild=True,
    )
    assert res.ri_valid is True
    dd = wh.publisher.load_current_table("DimDate")
    assert dd.height < 5_000
    f = wh.publisher.load_current_table("FactSale")
    assert f.filter(pl.col("sale_id") == 2)["date_sk"][0] == UNKNOWN_SK


# --- Bug 13: Masking turns numeric 50000.0 into string "5*****0" ---


def test_bug13_masking_preserves_numeric_column_types(tmp_path: Path) -> None:
    from decimal import Decimal
    from src.config.control_plane import ControlPlaneDB
    from src.connectors import ConnectionConfig
    from src.connectors.base_connector import DiscoveredColumn, DiscoveredTable
    from src.governance import AccessContext, DataMasker, GovernanceService
    from src.metadata import MetadataRegistry

    masker = DataMasker("t_b13")
    assert masker.mask_value(50000.0, "salary") is None
    assert masker.mask_value(50000, "salary") is None
    assert masker.mask_value(Decimal("50000.00"), "salary") is None
    assert masker.mask_value(True, "flag") is None
    assert masker.mask_value("alice@example.com", "email") == "a***@example.com"
    assert masker.mask_value("9876543210", "phone") == "******3210"

    # End-to-end via GovernanceService: masked salary column stays non-string so Polars sum() works!
    paths = PlatformSettings(storage_root=tmp_path / "storage").tenant_paths("t_b13")
    cp = ControlPlaneDB.for_tenant(paths)
    reg = MetadataRegistry(cp, "t_b13")
    reg.register_connection(
        ConnectionConfig(
            connection_id="c1", tenant_id="t_b13", name="C1", dialect="sqlite", database_name="hr.db"
        )
    )
    reg.register_discovered_table(
        "c1",
        DiscoveredTable(
            database_name="hr",
            schema_name="main",
            table_name="payroll",
            columns=[
                DiscoveredColumn(name="emp_id", ordinal_position=0, data_type="INT", is_primary_key=True),
                DiscoveredColumn(name="salary", ordinal_position=1, data_type="REAL"),
            ],
            primary_keys=["emp_id"],
        ),
    )
    gov = GovernanceService(tenant_id="t_b13", control_plane=cp, registry=reg)
    analyst = AccessContext(actor="a", role="ANALYST", tenant_id="t_b13", purpose="analytics")
    res = gov.enforce_and_transform(
        analyst,
        table_id="c1::main.payroll",
        table_name="payroll",
        rows=[{"emp_id": 1, "salary": 50000.0}, {"emp_id": 2, "salary": 75000.0}],
        action="read_analytics",
        primary_keys={"emp_id"},
    )
    assert "salary" in res.masked_columns
    df = pl.DataFrame(res.rows)
    assert df.schema["salary"] != pl.String
    assert all(not isinstance(v, str) for v in df["salary"].to_list())


# --- Bug 14: Source deletes ignored by dimensions (scd_manager.apply_delta skips _is_deleted) ---


def test_bug14_dimension_handles_source_deletes_and_pk_change_closes_old_version() -> None:
    from src.modeling import DimensionSpec, SCDManager

    mgr = SCDManager()

    # 1. SCD2: delete closes active version and flags _is_deleted=True; re-insert bumps version_number
    dim2 = DimensionSpec(
        name="DimCustomer",
        source_table="customers",
        surrogate_key="customer_sk",
        natural_keys=["customer_id"],
        attributes=["city"],
        scd_type=2,
        scd2_tracked_columns=["city"],
    )
    df1, _ = mgr.apply_delta(
        dim2,
        pl.DataFrame(),
        [{"customer_id": 1, "city": "Bengaluru", "_cdc_event_ts": "2026-01-01T00:00:00+00:00", "_cdc_pos": "1"}],
    )
    df2, st2 = mgr.apply_delta(
        dim2,
        df1,
        [{"customer_id": 1, "city": "Bengaluru", "_is_deleted": True, "_cdc_event_ts": "2026-02-01T00:00:00+00:00", "_cdc_pos": "2"}],
    )
    assert st2.deletes == 1
    c1 = df2.filter(pl.col("customer_id") == 1).to_dicts()
    assert len(c1) == 1
    assert c1[0]["is_current"] is False
    assert c1[0]["_is_deleted"] is True
    assert c1[0]["effective_end_ts"] == "2026-02-01T00:00:00+00:00"

    # Replaying the delete is idempotent
    df2_rep, st2_rep = mgr.apply_delta(
        dim2,
        df2,
        [{"customer_id": 1, "city": "Bengaluru", "_is_deleted": True, "_cdc_event_ts": "2026-02-01T00:00:00+00:00", "_cdc_pos": "2"}],
    )
    assert st2_rep.deletes == 0
    assert df2_rep.height == df2.height

    # Re-inserting same natural key creates version 2 with distinct surrogate_key (no duplicate SK!)
    df3, st3 = mgr.apply_delta(
        dim2,
        df2_rep,
        [{"customer_id": 1, "city": "Mumbai", "_cdc_event_ts": "2026-03-01T00:00:00+00:00", "_cdc_pos": "3"}],
    )
    assert st3.inserts == 1
    c1_all = df3.filter(pl.col("customer_id") == 1).sort("version_number").to_dicts()
    assert [(r["version_number"], r["city"], r["is_current"], r["_is_deleted"]) for r in c1_all] == [
        (1, "Bengaluru", False, True),
        (2, "Mumbai", True, False),
    ]
    assert c1_all[0]["customer_sk"] != c1_all[1]["customer_sk"]

    # 2. SCD1: delete flags _is_deleted=True without hard-deleting row (preserves fact joins)
    dim1 = DimensionSpec(
        name="DimProduct",
        source_table="products",
        surrogate_key="product_sk",
        natural_keys=["product_id"],
        attributes=["name"],
        scd_type=1,
    )
    p1, _ = mgr.apply_delta(dim1, pl.DataFrame(), [{"product_id": 10, "name": "Widget"}])
    # Legacy dim DataFrame without _is_deleted column still works cleanly
    p1_legacy = p1.drop("_is_deleted") if "_is_deleted" in p1.columns else p1
    p2, pst = mgr.apply_delta(dim1, p1_legacy, [{"product_id": 10, "name": "Widget", "_is_deleted": True}])
    assert pst.deletes == 1
    row10 = p2.filter(pl.col("product_id") == 10).to_dicts()
    assert len(row10) == 1
    assert row10[0]["_is_deleted"] is True

    # 3. SCD2 delete of nonexistent key is ignored (no phantom tombstone)
    df_ph, st_ph = mgr.apply_delta(
        dim2, df1, [{"customer_id": 999, "city": "Ghost", "_is_deleted": True}]
    )
    assert st_ph.deletes == 0
    assert df_ph.filter(pl.col("customer_id") == 999).height == 0


# --- Bug 15: RI violations are recorded but snapshot is still published ---


def test_bug15_ri_violation_blocks_pointer_swap_and_records_rejected_version(tmp_path: Path) -> None:
    from src.config.control_plane import ControlPlaneDB
    from src.modeling import DimensionSpec, FactSpec, RelationshipSpec, StarSchemaSpec
    from src.monitoring import MetricsCollector
    from src.warehouse import IncrementalWarehouseTransformer

    paths = PlatformSettings(storage_root=tmp_path / "storage").tenant_paths("t_b15")
    cp = ControlPlaneDB.for_tenant(paths)
    wh = IncrementalWarehouseTransformer(paths, cp)
    spec = StarSchemaSpec(
        tenant_id="t_b15",
        dimensions=[
            DimensionSpec(
                name="DimCustomer",
                source_table="customers",
                surrogate_key="customer_sk",
                natural_keys=["customer_id"],
                attributes=["city"],
                scd_type=1,
            ),
        ],
        facts=[
            FactSpec(
                name="FactSale",
                source_table="sales",
                grain_description="per sale_id",
                natural_keys=["sale_id"],
                foreign_keys={"customer_id": "DimCustomer"},
                numeric_columns=["amount"],
            )
        ],
        relationships=[
            RelationshipSpec(
                from_table="FactSale",
                from_column="customer_sk",
                to_table="DimCustomer",
                to_column="customer_sk",
            )
        ],
    )

    # Initial valid snapshot v1
    r1 = wh.apply_source_deltas(
        spec,
        {
            "customers": [{"customer_id": 1, "city": "BLR"}],
            "sales": [{"sale_id": 100, "customer_id": 1, "amount": 50.0}],
        },
        full_rebuild=True,
    )
    assert r1.ri_valid is True
    assert r1.snapshot.version == 1

    # Introduce a bad relationship referencing a nonexistent column -> RI MUST fail and block pointer swap!
    bad_spec = spec.model_copy(deep=True)
    bad_spec.relationships.append(
        RelationshipSpec(
            from_table="FactSale",
            from_column="missing_sk",
            to_table="DimCustomer",
            to_column="customer_sk",
        )
    )
    with pytest.raises(RuntimeError, match="RI|integrity|Missing key"):
        wh.apply_source_deltas(
            bad_spec,
            {"sales": [{"sale_id": 101, "customer_id": 1, "amount": 25.0}]},
        )

    # _current.json MUST remain pinned at v1!
    ptr = wh.publisher.current_pointer()
    assert ptr is not None and ptr.version == 1
    assert wh.publisher.load_current_table("FactSale")["sale_id"].to_list() == [100]

    # warehouse_versions records REJECTED_RI with ri_valid=0, scd2_changes=0
    with cp.read() as conn:
        rows = [dict(r) for r in conn.execute("SELECT version, status, ri_valid, scd2_changes FROM warehouse_versions ORDER BY version").fetchall()]
    assert rows == [
        {"version": 1, "status": "PUBLISHED", "ri_valid": 1, "scd2_changes": 0},
        {"version": 2, "status": "REJECTED_RI", "ri_valid": 0, "scd2_changes": 0},
    ]

    # MetricsCollector keeps published_version=1 while surfacing referential_integrity_valid=False
    m = MetricsCollector(paths, cp).collect_all()
    assert m["warehouse"]["published_version"] == 1
    assert m["warehouse"]["referential_integrity_valid"] is False

    # Subsequent valid publish must succeed without PRIMARY KEY conflict on version 2!
    r3 = wh.apply_source_deltas(
        spec,
        {"sales": [{"sale_id": 101, "customer_id": 1, "amount": 25.0}]},
    )
    assert r3.snapshot.version == 3
    assert wh.publisher.current_pointer().version == 3


# --- Bug 16: Sensitivity-upgrade suspension clears itself on Run 2 ---


def test_bug16_sensitivity_upgrade_stays_suspended_until_explicit_audited_approval(
    tmp_path: Path,
) -> None:
    src_db = tmp_path / "gov_suspend.db"
    c = sqlite3.connect(str(src_db))
    c.executescript(
        """
        CREATE TABLE customers (customer_id INTEGER PRIMARY KEY, notes TEXT);
        INSERT INTO customers VALUES (1, 'VIP buyer');
        """
    )
    c.commit()
    c.close()
    install_sqlite_cdc_triggers(src_db, "customers", ["customer_id"], ["customer_id", "notes"])

    settings = PlatformSettings(storage_root=tmp_path / "storage")
    pipe = TenantPipeline("t_b16", settings=settings)
    conn = create_connector(
        ConnectionConfig(
            connection_id="b16",
            tenant_id="t_b16",
            name="B16",
            dialect="sqlite",
            database_name=str(src_db),
            read_only=True,
        )
    )
    cdc = SQLiteSimulatedCDCConnector(conn)  # type: ignore[arg-type]
    table_id = "b16::main.customers"
    try:
        pipe.run_initial_load(conn, cdc_connector=cdc)

        # Introduce SSN into previously benign 'notes' column
        w = sqlite3.connect(str(src_db))
        w.execute("UPDATE customers SET notes = 'SSN is 123-45-6789' WHERE customer_id = 1")
        w.commit()
        w.close()

        # Run 1 MUST suspend publication and keep checkpoint at "0"
        run1 = pipe.run_cdc_sync(conn, cdc)
        assert "customers" in run1["suspended_tables"]
        assert pipe.registry.get_table(table_id)["governance_status"] == "SUSPENDED_POLICY_REVIEW"
        assert pipe.checkpoints.get(cdc.connector_id, table_id).last_committed_position == "0"

        # Run 2 (no approval!) MUST STAY SUSPENDED and NOT publish or advance checkpoint!
        run2 = pipe.run_cdc_sync(conn, cdc)
        assert "customers" in run2["suspended_tables"]
        assert pipe.registry.get_table(table_id)["governance_status"] == "SUSPENDED_POLICY_REVIEW"
        assert pipe.checkpoints.get(cdc.connector_id, table_id).last_committed_position == "0"

        # Non-ADMIN role MUST be rejected from approving policy review
        with pytest.raises(PermissionError):
            pipe.governance.approve_policy_review(
                table_id,
                actor="analyst_bob",
                role="ANALYST",
                reason="try self-approve",
                audit_logger=pipe.audit,
            )
        assert pipe.registry.get_table(table_id)["governance_status"] == "SUSPENDED_POLICY_REVIEW"

        # ADMIN explicit audited approval clears suspension
        appr = pipe.governance.approve_policy_review(
            table_id,
            actor="sec_admin",
            role="ADMIN",
            reason="Reviewed; notes column is now classified RESTRICTED and dropped.",
            audit_logger=pipe.audit,
        )
        assert appr["governance_status"] == "APPROVED"
        assert pipe.registry.get_table(table_id)["governance_status"] == "APPROVED"
        assert any(a["action"] == "policy_review_approved" for a in pipe.audit.recent(limit=20))
        with pipe.cp.read() as db:
            gov_rows = [
                dict(r) for r in db.execute(
                    "SELECT action, decision, actor FROM governance_events WHERE action = 'approve_policy_review'"
                ).fetchall()
            ]
        assert any(r["decision"] == "APPROVED" and r["actor"] == "sec_admin" for r in gov_rows)

        # Run 3 after explicit approval publishes cleanly with SSN dropped/protected!
        run3 = pipe.run_cdc_sync(conn, cdc)
        assert run3["suspended_tables"] == []
        assert pipe.checkpoints.get(cdc.connector_id, table_id).last_committed_position == "1"
        proc_df = pipe.reader.read_directory_polars(pipe.paths.processed_table_dir("customers"))
        assert "123-45-6789" not in str(proc_df.to_dicts())
    finally:
        conn.close()


# --- Bug 17: Substring name rules misclassify 6 benign columns ---


def test_bug17_token_and_value_classification_avoids_false_positives_and_keeps_real_pii() -> None:
    from src.governance import DataClassifier

    clf = DataClassifier()

    # 6 benign columns that substring rules previously misclassified (patient_count was dropped as PHI!)
    benign_cases = [
        ("mobile_app_version", ["1.2.3", "2.0.1"]),
        ("sewage_fee", [15.5, 22.0]),
        ("adobe_id", [101, 102]),
        ("email_opt_in", [True, False]),
        ("shipping_address_id", [10, 20]),
        ("patient_count", [5, 12]),
    ]
    for col, vals in benign_cases:
        cc = clf.classify_column(col, vals)
        assert cc.classification == "INTERNAL", f"{col} misclassified as {cc.classification} ({cc.reasons})"
        assert cc.policy_action == "ALLOW", f"{col} got action {cc.policy_action} ({cc.reasons})"

    # If a benign-named column actually contains real PII values, Presidio MUST still catch it!
    sneaky_email = clf.classify_column("email_opt_in", ["alice@example.com"])
    assert sneaky_email.classification == "PII"
    assert sneaky_email.policy_action == "TOKENIZE"

    sneaky_ssn = clf.classify_column("patient_count", ["123-45-6789"])
    assert sneaky_ssn.classification == "RESTRICTED"

    # Real PII/PHI/PCI/credential columns must stay detected with no regression
    real_cases = [
        ("customer_email", ["a@b.com"], "PII", "TOKENIZE"),
        ("email_address", ["a@b.com"], "PII", "TOKENIZE"),
        ("user_phone", ["9876543210"], "PII", "MASK"),
        ("mobile_number", ["9876543210"], "PII", "MASK"),
        ("home_address", ["123 Main St"], "PII", "MASK"),
        ("fullName", ["Asha Rao"], "PII", "TOKENIZE"),
        ("dateOfBirth", ["1990-05-01"], "PII", "MASK"),
        ("patient_name", ["Jane Doe"], "PHI", "DROP"),
        ("patient_id", [42], "PHI", "DROP"),
        ("health_notes", ["ok"], "PHI", "DROP"),
        ("annual_salary", [50000.0], "CONFIDENTIAL", "MASK"),
        ("tax_id", ["AB12345"], "RESTRICTED", "TOKENIZE"),
        ("national_id", ["99887766"], "RESTRICTED", "TOKENIZE"),
        ("cc_cvv", ["123"], "PCI", "DROP"),
        ("app_pwd", ["secret"], "RESTRICTED", "DROP"),
    ]
    for col, vals, exp_cls, exp_act in real_cases:
        cc = clf.classify_column(col, vals)
        assert cc.classification == exp_cls, f"{col}: expected {exp_cls}, got {cc.classification}"
        assert cc.policy_action == exp_act, f"{col}: expected {exp_act}, got {cc.policy_action}"


# --- Bug 18: Raw CDC primary_key_json written unencrypted when encrypt_raw_cdc=True ---


def test_bug18_raw_cdc_primary_key_json_is_encrypted_when_enabled(tmp_path: Path) -> None:
    from src.cdc import CDCEvent, CDCEventProcessor, make_event_id
    from src.config import LocalEncryptedSecretsManager
    from src.config.control_plane import ControlPlaneDB
    from src.connectors.base_connector import DiscoveredColumn, DiscoveredTable
    from src.storage import ParquetReader

    src_db = tmp_path / "b18.db"
    sqlite3.connect(str(src_db)).close()
    conn = create_connector(
        ConnectionConfig(
            connection_id="b18", tenant_id="t_b18", name="B18", dialect="sqlite", database_name=str(src_db)
        )
    )
    cdc = SQLiteSimulatedCDCConnector(conn)  # type: ignore[arg-type]
    try:
        paths = PlatformSettings(storage_root=tmp_path / "storage").tenant_paths("t_b18")
        cp = ControlPlaneDB.for_tenant(paths)
        vault = LocalEncryptedSecretsManager(tmp_path / "storage", master_key="b18-key")
        proc = CDCEventProcessor(
            cdc_connector=cdc, tenant_paths=paths, control_plane=cp,
            secrets_manager=vault, encrypt_raw_cdc=True,
        )
        tbl = DiscoveredTable(
            database_name="b18", schema_name="main", table_name="users",
            columns=[
                DiscoveredColumn(name="email", ordinal_position=0, data_type="TEXT", is_primary_key=True),
                DiscoveredColumn(name="city", ordinal_position=1, data_type="TEXT"),
            ],
            primary_keys=["email"],
        )
        ev = CDCEvent(
            event_id=make_event_id(
                tenant_id="t_b18", connection_id="b18", table_id="b18::main.users",
                source_position="1", operation="INSERT", primary_key={"email": "secret.pk@example.com"},
            ),
            tenant_id="t_b18", database_id="b18", connection_id="b18",
            table_name="users", table_id="b18::main.users",
            primary_key={"email": "secret.pk@example.com"},
            operation="INSERT",
            after_image={"email": "secret.pk@example.com", "city": "BLR"},
            source_position="1", event_timestamp="2026-01-01T00:00:00Z",
        )
        res = proc.poll_and_land(tbl, "b18", override_events=[ev], override_end_position="1")
        assert res.raw_parquet_path is not None
        raw_df = ParquetReader().read_file_polars(Path(res.raw_parquet_path))
        pk_val = raw_df["primary_key_json"][0]
        assert "secret.pk@example.com" not in pk_val
        assert vault.decrypt_text(pk_val, "t_b18") == '{"email": "secret.pk@example.com"}'
    finally:
        conn.close()


# --- Bug 19: Postgres position "0" sorts AFTER every real LSN ---


def test_bug19_postgres_position_zero_normalized_for_lsn_sort_and_merge(tmp_path: Path) -> None:
    from src.cdc import CDCEvent, make_event_id
    from src.cdc.postgres_cdc import PostgresCDCConnector, parse_pg_lsn
    from src.connectors import PostgresConnector
    from src.connectors.base_connector import DiscoveredColumn, DiscoveredTable
    from src.processing import IncrementalMergeEngine

    pg = PostgresCDCConnector(
        PostgresConnector(
            ConnectionConfig(connection_id="pg19", tenant_id="t_b19", name="pg", dialect="postgresql", database_name="db")
        )
    )
    assert pg.position_sort_key("0") == (0, 0, 0)
    assert pg.position_sort_key("0") < pg.position_sort_key("0/1")
    assert pg.position_sort_key("0") < pg.position_sort_key("16/B374D848")
    assert pg.normalize_position(None) == "0/0"
    assert pg.normalize_position("0") == "0/0"
    assert pg.normalize_position("0/1234") == "0/1234"
    # parse_pg_lsn still rejects malformed LSNs
    with pytest.raises(ValueError):
        parse_pg_lsn("not-an-lsn")

    # _parse_wal2json_rows with from_position="0" must NOT skip real LSN events
    pg_tbl = DiscoveredTable(
        database_name="db", schema_name="public", table_name="orders",
        columns=[
            DiscoveredColumn(name="id", ordinal_position=0, data_type="INT", is_primary_key=True),
            DiscoveredColumn(name="amt", ordinal_position=1, data_type="REAL"),
        ],
        primary_keys=["id"],
    )
    evs = pg._parse_wal2json_rows(
        pg_tbl,
        [{
            "lsn": "0/1000", "xid": "1",
            "data": '{"change":[{"kind":"update","schema":"public","table":"orders","columnnames":["id","amt"],"columnvalues":[1,250.0]}]}',
        }],
        from_position="0",
    )
    assert len(evs) == 1

    # IncrementalMergeEngine with legacy _cdc_pos="0" must apply UPDATE at real LSN (not ignore as late)
    merge = IncrementalMergeEngine(PlatformSettings(storage_root=tmp_path / "m").tenant_paths("t_b19"))
    merge.publish_initial_snapshot("orders", [{"id": 1, "amt": 100.0}], batch_id="b0", primary_keys=["id"], snapshot_position="0")
    upd = CDCEvent(
        event_id=make_event_id(
            tenant_id="t_b19", connection_id="pg19", table_id="pg19::public.orders",
            source_position="0/1000", operation="UPDATE", primary_key={"id": 1},
        ),
        tenant_id="t_b19", database_id="db", connection_id="pg19", table_name="orders",
        table_id="pg19::public.orders", primary_key={"id": 1}, operation="UPDATE",
        after_image={"id": 1, "amt": 250.0}, source_position="0/1000",
        event_timestamp="2026-01-01T00:00:00Z",
    )
    m_res = merge.apply_cdc_events(
        "orders", [upd], batch_id="b1", primary_keys=["id"], position_sort_key=pg.position_sort_key,
    )
    assert m_res.late_events_ignored == 0
    assert m_res.updates_applied == 1
    df = merge.reader.read_directory_polars(merge.paths.processed_table_dir("orders"))
    assert df["amt"][0] == 250.0

    # run_initial_load with PostgresCDCConnector returning "0" stores "0/0"
    src_db = tmp_path / "b19.db"
    wc = sqlite3.connect(str(src_db))
    wc.executescript(
        "CREATE TABLE orders (id INTEGER PRIMARY KEY, amt REAL); INSERT INTO orders VALUES (1, 100.0);"
    )
    wc.commit()
    wc.close()
    sconn = create_connector(ConnectionConfig(
        connection_id="b19s", tenant_id="t_b19i", name="s", dialect="sqlite", database_name=str(src_db), read_only=True
    ))
    try:
        pipe = TenantPipeline("t_b19i", settings=PlatformSettings(storage_root=tmp_path / "s"))
        pg_init = PostgresCDCConnector(
            PostgresConnector(ConnectionConfig(connection_id="b19s", tenant_id="t_b19i", name="pg", dialect="postgresql", database_name="db"))
        )
        pg_init.capture_current_position = lambda: "0"  # type: ignore[method-assign]
        pipe.run_initial_load(sconn, cdc_connector=pg_init)
        cp = pipe.checkpoints.get(pg_init.connector_id, "b19s::main.orders")
        assert cp is not None and cp.last_committed_position == "0/0"
        proc_df = pipe.reader.read_directory_polars(pipe.paths.processed_table_dir("orders"))
        assert proc_df["_cdc_pos"][0] == "0/0"
    finally:
        sconn.close()


# --- Bug 20: Postgres slot peek-only / multi-table advance / unparseable or pgoutput rows ---


def test_bug20_postgres_slot_advance_after_commit_and_rejects_unparseable_rows(tmp_path: Path) -> None:
    from src.cdc.postgres_cdc import PostgresCDCConnector
    from src.connectors import PostgresConnector
    from src.connectors.base_connector import DiscoveredColumn, DiscoveredTable

    pg_db = PostgresConnector(
        ConnectionConfig(connection_id="pg20", tenant_id="t_b20", name="pg", dialect="postgresql", database_name="db")
    )
    pg = PostgresCDCConnector(pg_db, slot_name="shared_slot")
    tbl = DiscoveredTable(
        database_name="db", schema_name="public", table_name="orders",
        columns=[DiscoveredColumn(name="id", ordinal_position=0, data_type="INT", is_primary_key=True)],
        primary_keys=["id"],
    )

    # 1. pgoutput text, malformed JSON, non-wal2json-v1 dict, and unknown kind must ALL raise ValueError
    for bad_data in (
        "table public.orders: INSERT: id[integer]:1",
        "{not json",
        '{"action":"I","schema":"public","table":"orders"}',
        '{"change":[{"kind":"truncate","schema":"public","table":"orders"}]}',
    ):
        with pytest.raises(ValueError):
            pg._parse_wal2json_rows(tbl, [{"lsn": "0/2000", "xid": "1", "data": bad_data}], from_position="0/1000")

    # 2. advance_slot exists, never moves backwards, and calls dedicated non-RO connector method
    advanced_calls: list[tuple[str, str]] = []
    pg_db.execute_read_only = lambda sql, params=None: [{"slot_name": "shared_slot", "wal_status": "reserved", "flush_lsn": "0/1500"}]  # type: ignore[method-assign]
    pg_db.advance_replication_slot = lambda slot, lsn: (advanced_calls.append((slot, lsn)) or lsn)  # type: ignore[attr-defined]
    assert hasattr(pg, "advance_slot")
    assert pg.advance_slot("0/1000") == "0/1500"
    assert advanced_calls == []
    assert pg.advance_slot("0/2000") == "0/2000"
    assert advanced_calls == [("shared_slot", "0/2000")]

    # 3. Pipeline advances slot ONLY after durable commit, and only to min LSN across ALL tables sharing slot
    src_db = tmp_path / "b20.db"
    wc = sqlite3.connect(str(src_db))
    wc.executescript(
        """
        CREATE TABLE orders (id INTEGER PRIMARY KEY, amt REAL);
        CREATE TABLE items (id INTEGER PRIMARY KEY, qty INTEGER);
        INSERT INTO orders VALUES (1, 10.0);
        INSERT INTO items VALUES (1, 5);
        """
    )
    wc.commit()
    wc.close()
    sconn = create_connector(ConnectionConfig(
        connection_id="b20s", tenant_id="t_b20p", name="s", dialect="sqlite", database_name=str(src_db), read_only=True
    ))
    try:
        pipe = TenantPipeline("t_b20p", settings=PlatformSettings(storage_root=tmp_path / "s"))
        pg_pipe_db = PostgresConnector(
            ConnectionConfig(connection_id="b20s", tenant_id="t_b20p", name="pg", dialect="postgresql", database_name="db")
        )
        order_log: list[str] = []
        pg_pipe_db.execute_read_only = lambda sql, params=None: (  # type: ignore[method-assign]
            [{"slot_name": "shared_slot", "wal_status": "reserved", "flush_lsn": "0/1000"}]
            if "pg_replication_slots" in sql
            else (
                [
                    {"lsn": "0/2000", "xid": "1", "data": '{"change":[{"kind":"insert","schema":"main","table":"orders","columnnames":["id","amt"],"columnvalues":[2,20.0]}]}'},
                    {"lsn": "0/3000", "xid": "2", "data": '{"change":[{"kind":"insert","schema":"main","table":"orders","columnnames":["id","amt"],"columnvalues":[3,30.0]}]}'},
                ]
            )
        )
        pg_pipe_db.advance_replication_slot = lambda slot, lsn: (order_log.append(f"advance:{lsn}") or lsn)  # type: ignore[attr-defined]
        pg_cdc = PostgresCDCConnector(pg_pipe_db, slot_name="shared_slot")
        pg_cdc.capture_current_position = lambda: "0/1000"  # type: ignore[method-assign]

        pipe.run_initial_load(sconn, cdc_connector=pg_cdc)
        # Simulate items lagging at 0/1000 (failed during extract) while orders reaches 0/3000
        orig_extract = pg_cdc.extract_changes

        def _extract(t, fp, batch_size=5000):
            if t.table_name == "items":
                raise RuntimeError("items temporary failure")
            return orig_extract(t, fp, batch_size=batch_size)

        pg_cdc.extract_changes = _extract  # type: ignore[method-assign]
        res1 = pipe.run_cdc_sync(sconn, pg_cdc)
        assert "items" in res1["failed_tables"]
        assert order_log == []  # must NOT advance past lagging items at 0/1000!

        # Now both advance cleanly to 0/3000 -> slot advances after checkpoint commit
        pg_cdc.extract_changes = orig_extract  # type: ignore[method-assign]
        orig_finalize = None
        pipe.run_cdc_sync(sconn, pg_cdc)
        assert order_log == ["advance:0/3000"]
        assert pipe.checkpoints.get(pg_cdc.connector_id, "b20s::main.orders").last_committed_position == "0/3000"
        assert pipe.checkpoints.get(pg_cdc.connector_id, "b20s::main.items").last_committed_position == "0/3000"
    finally:
        sconn.close()


# --- Bug 21: SQL Server event_id uses batch-relative sequence_number ---


def test_bug21_sqlserver_event_id_independent_of_batch_position() -> None:
    from src.cdc.sqlserver_cdc import SQLServerCDCConnector
    from src.connectors import SQLServerConnector
    from src.connectors.base_connector import CDCCapability, DiscoveredColumn, DiscoveredTable

    ss_db = SQLServerConnector(
        ConnectionConfig(connection_id="ss21", tenant_id="t_b21", name="ss", dialect="sqlserver", database_name="db")
    )
    ss = SQLServerCDCConnector(ss_db)
    tbl = DiscoveredTable(
        database_name="db", schema_name="dbo", table_name="orders",
        columns=[
            DiscoveredColumn(name="id", ordinal_position=0, data_type="INT", is_primary_key=True),
            DiscoveredColumn(name="city", ordinal_position=1, data_type="VARCHAR(50)"),
        ],
        primary_keys=["id"],
        cdc_capability=CDCCapability(mechanism="sqlserver_cdc", is_native_log_cdc=True, enabled=True, details={"capture_instance": "dbo_orders"}),
    )
    row_a = {"__$operation": 2, "__$start_lsn": b"\x00\x01", "__$seqval": b"\x00\x01", "id": 1, "city": "LA"}
    row_b = {"__$operation": 2, "__$start_lsn": b"\x00\x02", "__$seqval": b"\x00\x02", "id": 2, "city": "NYC"}
    row_pk_b = {"__$operation": 3, "__$start_lsn": b"\x00\x03", "__$seqval": b"\x00\x03", "id": 2, "city": "NYC"}
    row_pk_a = {"__$operation": 4, "__$start_lsn": b"\x00\x03", "__$seqval": b"\x00\x03", "id": 9, "city": "BOS"}

    evs_full = ss._convert_cdc_rows(tbl, [row_a, row_b, row_pk_b, row_pk_a])
    evs_later = ss._convert_cdc_rows(tbl, [row_b, row_pk_b, row_pk_a])
    assert evs_full[1].event_id == evs_later[0].event_id
    # PK-change split events must also stay deterministic across batch offsets!
    assert evs_full[2].event_id == evs_later[1].event_id
    assert evs_full[3].event_id == evs_later[2].event_id

    # Change Tracking path: same row at different batch index produces identical event_id
    ct_tbl = tbl.model_copy(update={"cdc_capability": CDCCapability(mechanism="sqlserver_change_tracking", is_native_log_cdc=False, enabled=True)})
    ct_r1 = {"SYS_CHANGE_VERSION": 5, "SYS_CHANGE_OPERATION": "I", "__pk_id": 1, "id": 1, "city": "LA"}
    ct_r2 = {"SYS_CHANGE_VERSION": 5, "SYS_CHANGE_OPERATION": "U", "__pk_id": 2, "id": 2, "city": "NYC"}
    ct_rows = [ct_r1, ct_r2]

    def _ct_exec(sql, params=None):
        if "CHANGE_TRACKING_CURRENT_VERSION" in sql:
            return [{"cur_ver": 5}]
        if "CHANGE_TRACKING_MIN_VALID_VERSION" in sql:
            return [{"min_ver": 1}]
        return ct_rows

    ss_db.execute_read_only = _ct_exec  # type: ignore[method-assign]
    ct_full = ss._extract_change_tracking(ct_tbl, "4", batch_size=10)
    ct_rows = [ct_r2]
    ct_later = ss._extract_change_tracking(ct_tbl, "4", batch_size=10)
    assert ct_full.events[1].event_id == ct_later.events[0].event_id


# --- Bug 22: SQL Server CDC inclusive lower bound & TOP splitting tx / UPDATE pairs ---


def test_bug22_sqlserver_cdc_pages_on_lsn_seqval_and_keeps_update_pairs() -> None:
    from src.cdc.sqlserver_cdc import SQLServerCDCConnector, lsn_to_hex
    from src.connectors import SQLServerConnector
    from src.connectors.base_connector import CDCCapability, DiscoveredColumn, DiscoveredTable

    ss_db = SQLServerConnector(
        ConnectionConfig(connection_id="ss22", tenant_id="t_b22", name="ss", dialect="sqlserver", database_name="db")
    )
    ss = SQLServerCDCConnector(ss_db)
    tbl = DiscoveredTable(
        database_name="db", schema_name="dbo", table_name="orders",
        columns=[
            DiscoveredColumn(name="id", ordinal_position=0, data_type="INT", is_primary_key=True),
            DiscoveredColumn(name="amt", ordinal_position=1, data_type="REAL"),
        ],
        primary_keys=["id"],
        cdc_capability=CDCCapability(mechanism="sqlserver_cdc", is_native_log_cdc=True, enabled=True, details={"capture_instance": "dbo_orders"}),
    )

    # All 4 rows share the SAME __$start_lsn (0002), with an UPDATE pair (3+4) split right at batch_size=2!
    lsn1 = bytes.fromhex("00000000000000000001")
    lsn2 = bytes.fromhex("00000000000000000002")
    all_rows = [
        {"__$operation": 2, "__$start_lsn": lsn2, "__$seqval": bytes.fromhex("00000000000000000001"), "id": 1, "amt": 10.0},
        {"__$operation": 3, "__$start_lsn": lsn2, "__$seqval": bytes.fromhex("00000000000000000002"), "id": 1, "amt": 10.0},
        {"__$operation": 4, "__$start_lsn": lsn2, "__$seqval": bytes.fromhex("00000000000000000002"), "id": 1, "amt": 25.0},
        {"__$operation": 2, "__$start_lsn": lsn2, "__$seqval": bytes.fromhex("00000000000000000003"), "id": 2, "amt": 50.0},
    ]

    def _fake_sql(sql, params=None):
        import re
        if "fn_cdc_get_max_lsn" in sql:
            return [{"max_lsn": lsn2}]
        if "fn_cdc_get_min_lsn" in sql:
            return [{"min_lsn": lsn1}]
        top_m = re.search(r"TOP\s*\((\d+)\)", sql)
        lim = int(top_m.group(1)) if top_m else len(all_rows)
        # Apply WHERE filter on (__$start_lsn, __$seqval)
        gt_lsn_seq = re.search(r"__\$start_lsn\s*>\s*0x([0-9a-f]+)\s+OR\s*\(__\$start_lsn\s*=\s*0x([0-9a-f]+)\s+AND\s+__\$seqval\s*>\s*0x([0-9a-f]+)\)", sql, flags=re.I)
        gt_lsn = re.search(r"WHERE\s+__\$start_lsn\s*>\s*0x([0-9a-f]+)", sql, flags=re.I)
        pair_q = re.search(r"__\$start_lsn\s*=\s*0x([0-9a-f]+)\s+AND\s+__\$seqval\s*=\s*0x([0-9a-f]+)\s+AND\s+__\$operation\s*=\s*4", sql, flags=re.I)
        if pair_q:
            l_i, s_i = int(pair_q.group(1), 16), int(pair_q.group(2), 16)
            return [r for r in all_rows if int(lsn_to_hex(r["__$start_lsn"]), 16) == l_i and int(lsn_to_hex(r["__$seqval"]), 16) == s_i and r["__$operation"] == 4]
        filtered = all_rows
        if gt_lsn_seq:
            l_i, s_i = int(gt_lsn_seq.group(1), 16), int(gt_lsn_seq.group(3), 16)
            filtered = [r for r in all_rows if (int(lsn_to_hex(r["__$start_lsn"]), 16), int(lsn_to_hex(r["__$seqval"]), 16)) > (l_i, s_i)]
        elif gt_lsn:
            l_i = int(gt_lsn.group(1), 16)
            filtered = [r for r in all_rows if int(lsn_to_hex(r["__$start_lsn"]), 16) > l_i]
        return filtered[:lim]

    ss_db.execute_read_only = _fake_sql  # type: ignore[method-assign]

    # Page 1 starts from legacy plain hex LSN1, batch_size=2 cuts right between op=3 and op=4!
    b1 = ss.extract_changes(tbl, lsn_to_hex(lsn1), batch_size=2)
    assert [(e.operation, e.primary_key["id"]) for e in b1.events] == [("INSERT", 1), ("UPDATE", 1)]
    assert b1.events[1].before_image == {"id": 1, "amt": 10.0}
    assert b1.events[1].after_image == {"id": 1, "amt": 25.0}
    assert b1.has_more is True
    assert ":" in b1.end_position  # composite lsn:seqval cursor

    # Page 2 resumes mid-LSN2 (even though to_lsn == lsn2!) and finishes without looping
    assert ss.check_log_retention(tbl, b1.end_position) is True
    b2 = ss.extract_changes(tbl, b1.end_position, batch_size=2)
    assert [(e.operation, e.primary_key["id"]) for e in b2.events] == [("INSERT", 2)]
    assert b2.has_more is False
    assert b2.end_position == lsn_to_hex(lsn2)

    # Next poll returns empty (no infinite loop!)
    b3 = ss.extract_changes(tbl, b2.end_position, batch_size=2)
    assert b3.events == []
    assert b3.has_more is False


# --- Bug 23: SQL Server Change Tracking TOP cuts inside a version and skips the rest ---


def test_bug23_sqlserver_change_tracking_pages_on_version_and_primary_key() -> None:
    import re
    from src.cdc.sqlserver_cdc import SQLServerCDCConnector
    from src.connectors import SQLServerConnector
    from src.connectors.base_connector import CDCCapability, DiscoveredColumn, DiscoveredTable

    ss_db = SQLServerConnector(
        ConnectionConfig(connection_id="ss23", tenant_id="t_b23", name="ss", dialect="sqlserver", database_name="db")
    )
    ss = SQLServerCDCConnector(ss_db)
    tbl = DiscoveredTable(
        database_name="db", schema_name="dbo", table_name="items",
        columns=[
            DiscoveredColumn(name="store_id", ordinal_position=0, data_type="INT", is_primary_key=True),
            DiscoveredColumn(name="sku", ordinal_position=1, data_type="VARCHAR(20)", is_primary_key=True),
            DiscoveredColumn(name="qty", ordinal_position=2, data_type="INT"),
        ],
        primary_keys=["store_id", "sku"],
        cdc_capability=CDCCapability(mechanism="sqlserver_change_tracking", is_native_log_cdc=False, enabled=True),
    )

    # 3 changes share SYS_CHANGE_VERSION=5 across a composite PK; batch_size=2 splits version 5!
    ct_data = [
        {"SYS_CHANGE_VERSION": 5, "SYS_CHANGE_OPERATION": "I", "__pk_store_id": 1, "__pk_sku": "A", "store_id": 1, "sku": "A", "qty": 1},
        {"SYS_CHANGE_VERSION": 5, "SYS_CHANGE_OPERATION": "U", "__pk_store_id": 1, "__pk_sku": "B", "store_id": 1, "sku": "B", "qty": 2},
        {"SYS_CHANGE_VERSION": 5, "SYS_CHANGE_OPERATION": "I", "__pk_store_id": 2, "__pk_sku": "A", "store_id": 2, "sku": "A", "qty": 3},
    ]

    min_ver_holder = {"v": 1}

    def _fake_ct(sql, params=None):
        if "CHANGE_TRACKING_CURRENT_VERSION" in sql:
            return [{"cur_ver": 5}]
        if "CHANGE_TRACKING_MIN_VALID_VERSION" in sql:
            return [{"min_ver": min_ver_holder["v"]}]
        params = params or {}
        last_ver = int(params["last_ver"])
        rows = [r for r in ct_data if r["SYS_CHANGE_VERSION"] > last_ver]
        if "_ct_ver" in params:
            ct_v = int(params["_ct_ver"])
            # Evaluate composite keyset filter (store_id, sku)
            gt0 = params.get("_ct_gt_0")
            eq1_0 = params.get("_ct_eq_1_0")
            gt1 = params.get("_ct_gt_1")
            rows = [
                r for r in rows
                if r["SYS_CHANGE_VERSION"] > ct_v
                or (
                    r["SYS_CHANGE_VERSION"] == ct_v
                    and (r["__pk_store_id"] > gt0 or (r["__pk_store_id"] == eq1_0 and r["__pk_sku"] > gt1))
                )
            ]
        rows = sorted(rows, key=lambda r: (r["SYS_CHANGE_VERSION"], r["__pk_store_id"], r["__pk_sku"]))
        top_m = re.search(r"TOP\s*\((\d+)\)", sql)
        lim = int(top_m.group(1)) if top_m else len(rows)
        return rows[:lim]

    ss_db.execute_read_only = _fake_ct  # type: ignore[method-assign]

    # Page 1 starts at legacy plain version "4"
    b1 = ss.extract_changes(tbl, "4", batch_size=2)
    assert [(e.primary_key["store_id"], e.primary_key["sku"]) for e in b1.events] == [(1, "A"), (1, "B")]
    assert b1.has_more is True
    assert b1.end_position.startswith("5:")

    # Page 2 resumes mid-version 5 (even though cur_ver == 5!) and gets the 3rd row
    assert ss.check_log_retention(tbl, b1.end_position) is True
    b2 = ss.extract_changes(tbl, b1.end_position, batch_size=2)
    assert [(e.primary_key["store_id"], e.primary_key["sku"]) for e in b2.events] == [(2, "A")]
    assert b2.has_more is False
    assert b2.end_position == "5"

    # If min_valid_version advanced to 5, mid-version cursor requiring last_ver=4 must fail retention
    min_ver_holder["v"] = 5
    assert ss.check_log_retention(tbl, b1.end_position) is False

    # Unknown SYS_CHANGE_OPERATION must raise ValueError instead of silently defaulting to UPDATE
    min_ver_holder["v"] = 1
    ct_data[:] = [{"SYS_CHANGE_VERSION": 6, "SYS_CHANGE_OPERATION": "X", "__pk_store_id": 1, "__pk_sku": "Z", "store_id": 1, "sku": "Z", "qty": 0}]
    ss_db.execute_read_only = lambda sql, params=None: (  # type: ignore[method-assign]
        [{"cur_ver": 6}] if "CURRENT_VERSION" in sql else ([{"min_ver": 1}] if "MIN_VALID_VERSION" in sql else ct_data)
    )
    with pytest.raises(ValueError, match="SYS_CHANGE_OPERATION"):
        ss.extract_changes(tbl, "5", batch_size=2)


# --- Bug 24: MySQL position stalls when a binlog range has no events for a table ---


def test_bug24_mysql_advances_position_on_empty_binlog_range_without_race() -> None:
    from src.cdc.mysql_cdc import MySQLCDCConnector
    from src.connectors import MySQLConnector
    from src.connectors.base_connector import DiscoveredColumn, DiscoveredTable

    call_order: list[str] = []

    class _QuietProvider:
        def read_events(self, *, schema_name, table_name, log_file, log_pos, batch_size):
            call_order.append(f"read:{log_file}:{log_pos}")
            return []

    my_db = MySQLConnector(
        ConnectionConfig(connection_id="my24", tenant_id="t_b24", name="my", dialect="mysql", database_name="db")
    )
    tip = {"pos": ("mysql-bin.000005", 420)}

    def _fake_sql(sql, params=None):
        if "SHOW BINARY LOGS" in sql:
            return [{"Log_name": "mysql-bin.000003"}, {"Log_name": "mysql-bin.000005"}]
        if "SHOW BINARY LOG STATUS" in sql or "SHOW MASTER STATUS" in sql:
            call_order.append(f"tip:{tip['pos'][0]}:{tip['pos'][1]}")
            return [{"File": tip["pos"][0], "Position": tip["pos"][1]}]
        raise AssertionError(f"Unexpected SQL: {sql}")

    my_db.execute_read_only = _fake_sql  # type: ignore[method-assign]
    my = MySQLCDCConnector(my_db, stream_provider=_QuietProvider())
    tbl = DiscoveredTable(
        database_name="db", schema_name="db", table_name="quiet_tbl",
        columns=[DiscoveredColumn(name="id", ordinal_position=0, data_type="INT", is_primary_key=True)],
        primary_keys=["id"],
    )

    # Quiet table at mysql-bin.000003:100 must advance to tip captured BEFORE read_events
    fetch = my.extract_changes(tbl, "mysql-bin.000003:100", batch_size=100)
    assert fetch.events == []
    assert fetch.has_more is False
    assert fetch.end_position == "mysql-bin.000005:420"
    assert call_order == ["tip:mysql-bin.000005:420", "read:mysql-bin.000003:100"]

    # After mysql-bin.000003 is purged, the advanced checkpoint passes retention cleanly!
    my_db.execute_read_only = lambda sql, params=None: (  # type: ignore[method-assign]
        [{"Log_name": "mysql-bin.000005"}]
        if "SHOW BINARY LOGS" in sql
        else [{"File": "mysql-bin.000005", "Position": 500}]
    )
    assert my.check_log_retention(tbl, fetch.end_position) is True

    # Never move backwards if reported tip is behind start_pos
    tip["pos"] = ("mysql-bin.000002", 10)
    my_db.execute_read_only = _fake_sql  # type: ignore[method-assign]
    fetch_no_back = my.extract_changes(tbl, "mysql-bin.000003:100", batch_size=100)
    assert fetch_no_back.end_position == "mysql-bin.000003:100"


# --- Bug 25: PBIP points at analytics/<table>/v1 instead of stable current dir ---


def test_bug25_pbip_points_at_stable_current_dir_updated_on_v2(tmp_path: Path) -> None:
    import re
    src_db = tmp_path / "b25.db"
    wc = sqlite3.connect(str(src_db))
    wc.executescript(
        """
        CREATE TABLE orders (order_id INTEGER PRIMARY KEY, order_date TEXT NOT NULL, total_amount REAL NOT NULL);
        INSERT INTO orders VALUES (1, '2026-01-10', 100.0);
        """
    )
    wc.commit()
    wc.close()
    install_sqlite_cdc_triggers(src_db, "orders", ["order_id"], ["order_id", "order_date", "total_amount"])

    settings = PlatformSettings(storage_root=tmp_path / "storage")
    pipe = TenantPipeline("t_b25", settings=settings)
    conn = create_connector(ConnectionConfig(
        connection_id="b25", tenant_id="t_b25", name="B25", dialect="sqlite",
        database_name=str(src_db), read_only=True,
    ))
    cdc = SQLiteSimulatedCDCConnector(conn)  # type: ignore[arg-type]
    try:
        pipe.run_initial_load(conn, cdc_connector=cdc)
        build = pipe.design_and_build_warehouse(full_rebuild=True, project_name="B25BI")
        fact_tmdl = (
            Path(build["pbip"]["output_dir"])
            / "B25BI.SemanticModel" / "definition" / "tables" / "FactOrder.tmdl"
        ).read_text(encoding="utf-8")

        # TMDL must point at analytics/FactOrder/current (NOT /v1)
        assert re.search(r"FactOrder[/\\]+current", fact_tmdl), fact_tmdl
        assert not re.search(r"FactOrder[/\\]+v1\b", fact_tmdl), fact_tmdl

        cur_dir = pipe.publisher.current_table_dir("FactOrder")
        assert pipe.reader.read_directory_polars(cur_dir).height == 1

        # Metrics must NOT double-count current/ copies alongside v1/
        m_v1 = pipe.monitor.metrics.collect_all()
        v1_files = list((pipe.paths.analytics / "FactOrder" / "v1").glob("*.parquet"))
        dd_v1_files = list((pipe.paths.analytics / "DimDate" / "v1").glob("*.parquet"))
        expected_ana_bytes = sum(p.stat().st_size for p in v1_files + dd_v1_files)
        assert m_v1["storage"]["analytics_storage_bytes"] == expected_ana_bytes

        # Sync a new order -> publishes v2, updates current/ atomically, keeps v1 intact
        w = sqlite3.connect(str(src_db))
        w.execute("INSERT INTO orders VALUES (2, '2026-02-10', 250.0)")
        w.commit()
        w.close()
        sync = pipe.run_cdc_sync(conn, cdc)
        assert sync["warehouse_update"]["snapshot"]["version"] == 2
        assert pipe.reader.read_directory_polars(cur_dir).height == 2
        assert pipe.reader.read_directory_polars(pipe.paths.analytics / "FactOrder" / "v1").height == 1
        assert pipe.reader.read_directory_polars(pipe.paths.analytics / "FactOrder" / "v2").height == 2

        # Legacy tenant migration: delete current/ and verify PBIPGenerator recreates it cleanly
        import shutil
        shutil.rmtree(cur_dir)
        assert not cur_dir.exists()
        pipe.pbip.generate(pipe.load_star_schema_spec(), project_name="B25BI")
        assert pipe.reader.read_directory_polars(cur_dir).height == 2
    finally:
        conn.close()


# --- Bug 26: DimDate TMDL marks two columns isKey ---


def test_bug26_dimdate_tmdl_has_single_iskey_and_preserves_date_relationships(tmp_path: Path) -> None:
    import re
    from src.powerbi import ReportValidator

    src_db = tmp_path / "b26.db"
    wc = sqlite3.connect(str(src_db))
    wc.executescript(
        """
        CREATE TABLE orders (order_id INTEGER PRIMARY KEY, order_date TEXT NOT NULL, total_amount REAL NOT NULL);
        INSERT INTO orders VALUES (1, '2026-01-10', 100.0);
        """
    )
    wc.commit()
    wc.close()

    pipe = TenantPipeline("t_b26", settings=PlatformSettings(storage_root=tmp_path / "storage"))
    conn = create_connector(ConnectionConfig(
        connection_id="b26", tenant_id="t_b26", name="B26", dialect="sqlite",
        database_name=str(src_db), read_only=True,
    ))
    try:
        pipe.run_initial_load(conn)
        build = pipe.design_and_build_warehouse(full_rebuild=True, project_name="B26BI")
        sem_defn = Path(build["pbip"]["output_dir"]) / "B26BI.SemanticModel" / "definition"
        dd_tmdl = (sem_defn / "tables" / "DimDate.tmdl").read_text(encoding="utf-8")
        assert len(re.findall(r"^\t\tisKey\s*$", dd_tmdl, flags=re.M)) == 1
        # date_iso keeps isKey (required for dataCategory: Time); date_sk keeps isHidden and relationship target
        assert "column date_iso\n\t\tdataType: dateTime\n\t\tformatString: yyyy-mm-dd\n\t\tisKey" in dd_tmdl
        assert "column date_sk\n\t\tdataType: int64\n\t\tisHidden\n\t\tsummarizeBy: none" in dd_tmdl
        rels = (sem_defn / "relationships.tmdl").read_text(encoding="utf-8")
        assert "FactOrder.date_sk" in rels and "DimDate.date_sk" in rels
        assert build["pbip"]["validation"]["valid"] is True

        # Tampering DimDate to add a second isKey must fail ReportValidator
        bad_dd = dd_tmdl.replace(
            "column date_sk\n\t\tdataType: int64\n\t\tisHidden",
            "column date_sk\n\t\tdataType: int64\n\t\tisKey\n\t\tisHidden",
        )
        (sem_defn / "tables" / "DimDate.tmdl").write_text(bad_dd, encoding="utf-8")
        v_bad = ReportValidator().validate_project(Path(build["pbip"]["pbip_path"]))
        assert v_bad.valid is False
        assert any("isKey" in e for e in v_bad.errors)
    finally:
        conn.close()


# --- Bug 27: M doubled backslashes, RangeStart=2022-01-01 drops older facts, refreshPolicy w/o partition ---


def test_bug27_tmdl_m_paths_dynamic_rangestart_and_refreshpolicy_partition(tmp_path: Path) -> None:
    import re
    from src.powerbi import ReportValidator

    src_db = tmp_path / "b27.db"
    wc = sqlite3.connect(str(src_db))
    wc.executescript(
        """
        CREATE TABLE orders (order_id INTEGER PRIMARY KEY, order_date TEXT NOT NULL, total_amount REAL NOT NULL);
        INSERT INTO orders VALUES
            (1, '2018-05-10', 100.0),
            (2, '2032-12-31', 200.0);
        """
    )
    wc.commit()
    wc.close()

    pipe = TenantPipeline("t_b27", settings=PlatformSettings(storage_root=tmp_path / "storage"))
    conn = create_connector(ConnectionConfig(
        connection_id="b27", tenant_id="t_b27", name="B27", dialect="sqlite",
        database_name=str(src_db), read_only=True,
    ))
    try:
        pipe.run_initial_load(conn)
        build = pipe.design_and_build_warehouse(full_rebuild=True, project_name="B27BI")
        sem_defn = Path(build["pbip"]["output_dir"]) / "B27BI.SemanticModel" / "definition"
        fact_tmdl = (sem_defn / "tables" / "FactOrder.tmdl").read_text(encoding="utf-8")
        expr_tmdl = (sem_defn / "expressions.tmdl").read_text(encoding="utf-8")

        # 1. No doubled backslashes inside M Folder.Files("...") literal (M uses "" and #(...), not \)
        m_folder = re.search(r'Folder\.Files\("([^"]+)"\)', fact_tmdl)
        assert m_folder is not None
        folder_lit = m_folder.group(1)
        assert "\\\\" not in folder_lit, folder_lit
        expected_dir = str(pipe.publisher.current_table_dir("FactOrder").resolve())
        assert folder_lit == expected_dir

        # 2. RangeStart/RangeEnd cover actual 2018-05-10 .. 2032-12-31 rows (exclusive end = 2033-01-01)
        assert "expression RangeStart = #datetime(2018, 5, 10, 0, 0, 0)" in expr_tmdl, expr_tmdl
        assert "expression RangeEnd = #datetime(2033, 1, 1, 0, 0, 0)" in expr_tmdl, expr_tmdl
        assert "rollingWindowPeriods: 15" in fact_tmdl or int(re.search(r"rollingWindowPeriods:\s*(\d+)", fact_tmdl).group(1)) >= 15

        # 3. Fact table with refreshPolicy MUST also declare an initial M partition
        assert "\trefreshPolicy\n" in fact_tmdl
        assert "\tpartition FactOrder = m\n" in fact_tmdl, fact_tmdl
        assert "\t\tmode: import\n" in fact_tmdl
        assert build["pbip"]["validation"]["valid"] is True

        # Validator rejects a table with refreshPolicy and no partition
        no_part = fact_tmdl.split("\tpartition FactOrder = m")[0]
        (sem_defn / "tables" / "FactOrder.tmdl").write_text(no_part, encoding="utf-8")
        v_bad = ReportValidator().validate_project(Path(build["pbip"]["pbip_path"]), expect_incremental_refresh=True)
        assert v_bad.valid is False
        assert any("partition" in e.lower() for e in v_bad.errors)
    finally:
        conn.close()


# --- Bug 28: forecast_demand("NoSuchFact") silently falls back to spec.facts[0] ---


def test_bug28_forecast_demand_raises_on_unknown_or_missing_fact(tmp_path: Path) -> None:
    from src.modeling import FactSpec, StarSchemaSpec

    pipe = TenantPipeline("t_b28", settings=PlatformSettings(storage_root=tmp_path / "storage"))

    # 1. Empty facts list -> clear ValueError (not raw IndexError)
    pipe._spec_path.write_text(
        StarSchemaSpec(tenant_id="t_b28", facts=[]).model_dump_json(indent=2),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="No fact tables"):
        pipe.forecast_demand()

    # 2. Non-empty facts list with unknown fact_table -> clear ValueError naming missing + available facts
    pipe._spec_path.write_text(
        StarSchemaSpec(
            tenant_id="t_b28",
            facts=[
                FactSpec(
                    name="FactOrder", source_table="orders", grain_description="one row per order_id",
                    natural_keys=["order_id"], date_column="order_date", numeric_columns=["amount"],
                )
            ],
        ).model_dump_json(indent=2),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="NoSuchFact"):
        pipe.forecast_demand("NoSuchFact")


# --- Bug 29: CDC sync stops after 100 batches per table without reporting backlog ---


def test_bug29_cdc_sync_reports_backlog_when_batch_limit_hit(tmp_path: Path) -> None:
    from src.cdc import CDCEvent, make_event_id
    from src.cdc.base_cdc import CDCBatchFetch

    src_db = tmp_path / "b29.db"
    wc = sqlite3.connect(str(src_db))
    wc.executescript("CREATE TABLE orders (id INTEGER PRIMARY KEY, amt REAL); INSERT INTO orders VALUES (1, 10.0);")
    wc.commit()
    wc.close()
    install_sqlite_cdc_triggers(src_db, "orders", ["id"], ["id", "amt"])

    pipe = TenantPipeline("t_b29", settings=PlatformSettings(storage_root=tmp_path / "storage"))
    conn = create_connector(ConnectionConfig(
        connection_id="b29", tenant_id="t_b29", name="B29", dialect="sqlite",
        database_name=str(src_db), read_only=True,
    ))
    cdc = SQLiteSimulatedCDCConnector(conn)  # type: ignore[arg-type]
    try:
        pipe.run_initial_load(conn, cdc_connector=cdc)
        # Emit 101 fake single-row batches (default cap = 100)
        call_n = {"i": 0}

        def _infinite_extract(tbl, from_position, batch_size=5000):
            call_n["i"] += 1
            n = call_n["i"]
            ev = CDCEvent(
                event_id=make_event_id(
                    tenant_id="t_b29", connection_id="b29", table_id="b29::main.orders",
                    source_position=str(n), operation="INSERT", primary_key={"id": 100 + n},
                ),
                tenant_id="t_b29", database_id=str(src_db), connection_id="b29",
                table_name="orders", table_id="b29::main.orders",
                primary_key={"id": 100 + n}, operation="INSERT",
                after_image={"id": 100 + n, "amt": float(n)},
                source_position=str(n), event_timestamp="2026-01-01T00:00:00Z",
            )
            return CDCBatchFetch(
                events=[ev], start_position=from_position or "0", end_position=str(n), has_more=(n <= 101),
            )

        cdc.extract_changes = _infinite_extract  # type: ignore[method-assign]
        res = pipe.run_cdc_sync(conn, cdc, batch_size=1)
        assert call_n["i"] == 100
        assert res["has_backlog"] is True
        assert res["backlog_tables"] == ["orders"]
        assert any(a["action"] == "cdc_sync_backlog" and a["status"] == "PARTIAL" for a in pipe.audit.recent(limit=20))
    finally:
        conn.close()


# --- Bug 30: API lacks auth and POST /recover fails still-running batches ---


def test_bug30_api_requires_token_and_recover_only_fails_stale_batches(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from datetime import datetime, timedelta, timezone
    from fastapi.testclient import TestClient
    from typer.testing import CliRunner
    from src.api import create_app
    from src.cli import app as cli_app

    settings = PlatformSettings(storage_root=tmp_path / "storage")
    pipe = TenantPipeline("t_b30", settings=settings)
    fresh = pipe.batches.start_batch(connection_id="c", table_id="t", dataset_id="d", mode="CDC")
    stale = pipe.batches.start_batch(connection_id="c", table_id="t", dataset_id="d", mode="CDC")
    old_ts = (datetime.now(timezone.utc) - timedelta(hours=2)).isoformat()
    with pipe.cp.transaction() as c:
        c.execute("UPDATE batches SET start_timestamp = ? WHERE batch_id = ?", (old_ts, stale.batch_id))

    # 1. Without DB2PBIP_API_TOKEN: localhost GET still works, POST /recover fails closed (503)
    monkeypatch.delenv("DB2PBIP_API_TOKEN", raising=False)
    client_no_tok = TestClient(create_app(settings=settings))
    assert client_no_tok.get("/api/tenants").status_code == 200
    assert client_no_tok.post("/api/t_b30/recover").status_code in (401, 403, 503)
    # Neither batch should have been touched!
    assert pipe.batches.get_batch(fresh.batch_id).processing_status == "RUNNING"
    assert pipe.batches.get_batch(stale.batch_id).processing_status == "RUNNING"

    # 2. With token configured: GET and POST reject missing/wrong token; valid token recovers ONLY stale batch
    client_auth = TestClient(create_app(settings=settings, api_token="s3cr3t-tok"))
    assert client_auth.get("/api/tenants").status_code == 401
    assert client_auth.get("/api/tenants", headers={"Authorization": "Bearer wrong"}).status_code == 401
    assert client_auth.get("/api/tenants", headers={"X-API-Key": "s3cr3t-tok"}).status_code == 200
    assert client_auth.post("/api/t_b30/recover").status_code == 401
    assert client_auth.post("/api/does_not_exist/recover").status_code == 401  # no tenant leak before auth

    r_ok = client_auth.post(
        "/api/t_b30/recover", headers={"Authorization": "Bearer s3cr3t-tok"}
    )
    assert r_ok.status_code == 200
    assert r_ok.json()["recovered_batches"] == 1
    assert pipe.batches.get_batch(stale.batch_id).processing_status == "FAILED"
    assert pipe.batches.get_batch(fresh.batch_id).processing_status == "RUNNING"

    # 3. Direct stale_after_seconds=0 or None still recovers remaining RUNNING batch (backwards compat)
    assert pipe.recovery.recover_interrupted_batches(stale_after_seconds=3600) == 0
    assert pipe.recovery.recover_interrupted_batches() == 1
    assert pipe.batches.get_batch(fresh.batch_id).processing_status == "FAILED"

    # 4. CLI serve refuses non-localhost bind without DB2PBIP_API_TOKEN
    runner = CliRunner()
    res_cli = runner.invoke(cli_app, ["serve", "--host", "0.0.0.0", "--port", "9999"])
    assert res_cli.exit_code != 0
    assert "DB2PBIP_API_TOKEN" in res_cli.output


# --- Bug 31: Warehouse version race, per-process vault lock, crash during compaction ---


def test_bug31_cross_process_locks_crash_safe_compaction_and_recover_409(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import os
    import subprocess
    import sys
    from concurrent.futures import ThreadPoolExecutor
    from datetime import datetime, timedelta, timezone
    from fastapi.testclient import TestClient
    from src.api import create_app
    from src.config import FileLockBusyError, LocalEncryptedSecretsManager, file_lock
    from src.config.control_plane import ControlPlaneDB
    from src.config.settings import ParquetSettings
    from src.storage import ParquetCompactor, ParquetReader, ParquetWriter
    from src.warehouse import WarehouseSnapshotPublisher

    settings = PlatformSettings(storage_root=tmp_path / "storage")
    paths = settings.tenant_paths("t_b31")
    cp = ControlPlaneDB.for_tenant(paths)

    # 1. Cross-process secrets vault lock: 2 concurrent processes fetching tokenization_key MUST agree!
    vault_root = tmp_path / "vault_root"
    vault_root.mkdir()
    script = (
        "import sys; from pathlib import Path; "
        "from src.config import LocalEncryptedSecretsManager; "
        "v = LocalEncryptedSecretsManager(Path(sys.argv[1]), master_key='m31'); "
        "print(v.get_tokenization_key('t_b31').hex())"
    )
    procs = [
        subprocess.Popen([sys.executable, "-c", script, str(vault_root)], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        for _ in range(2)
    ]
    outs = []
    for p in procs:
        out, err = p.communicate(timeout=30)
        assert p.returncode == 0, err
        outs.append(out.strip())
    assert outs[0] == outs[1]
    assert len(outs[0]) == 64

    # 2. Concurrent publish_version calls produce strictly distinct versions (no PK collision / clobber)
    pub = WarehouseSnapshotPublisher(paths, cp)
    df1 = pl.DataFrame({"id": [1], "val": [10.0]})
    df2 = pl.DataFrame({"id": [2], "val": [20.0]})
    with ThreadPoolExecutor(max_workers=2) as pool:
        f1 = pool.submit(pub.publish_version, {"FactA": df1})
        f2 = pool.submit(pub.publish_version, {"FactB": df2})
        s1 = f1.result()
        s2 = f2.result()
    assert sorted([s1.version, s2.version]) == [1, 2]
    assert pub.current_pointer().version == 2

    # 3. Crash-safe compaction: simulate failure during swap -> ZERO duplicate rows, backup restored!
    p_settings = ParquetSettings(small_file_threshold_mb=1.0, compaction_min_files=2)
    writer = ParquetWriter(p_settings, control_plane=cp, tenant_id="t_b31")
    reader = ParquetReader()
    cmp_dir = paths.processed_table_dir("events")
    for i in range(3):
        writer.write_rows([{"id": i, "v": i}], cmp_dir / f"part-{i}.parquet", layer="processed", table_name="events")
    compactor = ParquetCompactor(p_settings, control_plane=cp, tenant_id="t_b31")

    orig_replace = os.replace
    replace_calls = {"n": 0}

    def _boom_on_second_replace(src, dst):
        replace_calls["n"] += 1
        if replace_calls["n"] == 2:
            raise OSError("simulated crash mid-swap")
        return orig_replace(src, dst)

    monkeypatch.setattr(os, "replace", _boom_on_second_replace)
    with pytest.raises(OSError, match="simulated crash mid-swap"):
        compactor.compact_directory(cmp_dir, layer="processed", table_name="events")
    monkeypatch.setattr(os, "replace", orig_replace)

    # Exact row count preserved (3, NOT 6!) and no leftover .staging dir inside cmp_dir
    assert reader.read_directory_polars(cmp_dir).height == 3
    res_ok = compactor.compact_directory(cmp_dir, layer="processed", table_name="events")
    assert res_ok.compacted is True
    assert res_ok.files_after == 1
    assert reader.read_directory_polars(cmp_dir).height == 3
    # Active parquet_files record must point to final cmp_dir path, NOT .staging!
    with cp.read() as conn:
        active = conn.execute(
            "SELECT file_path FROM parquet_files WHERE table_name = 'events' AND status = 'ACTIVE'"
        ).fetchall()
    assert len(active) == 1
    assert ".staging." not in active[0]["file_path"]
    assert Path(active[0]["file_path"]).exists()

    # 4. POST /api/{tenant_id}/recover returns 409 Conflict when tenant lock is held by an active run
    pipe = TenantPipeline("t_b31", settings=settings)
    stale = pipe.batches.start_batch(connection_id="c", table_id="t", dataset_id="d", mode="CDC")
    old_ts = (datetime.now(timezone.utc) - timedelta(hours=2)).isoformat()
    with pipe.cp.transaction() as c:
        c.execute("UPDATE batches SET start_timestamp = ? WHERE batch_id = ?", (old_ts, stale.batch_id))

    client = TestClient(create_app(settings=settings, api_token="tok31"))
    # Acquire lock from a separate process so our in-process TestClient sees it genuinely held!
    holder_script = (
        "import sys, time; from pathlib import Path; "
        "from src.config import file_lock; "
        "lp = Path(sys.argv[1]); "
        "\nwith file_lock(lp):\n"
        "    print('LOCKED', flush=True)\n"
        "    sys.stdin.readline()\n"
    )
    holder = subprocess.Popen(
        [sys.executable, "-c", holder_script, str(paths.lock_file)],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    try:
        assert holder.stdout.readline().strip() == "LOCKED"
        with pytest.raises(FileLockBusyError):
            with file_lock(paths.lock_file, blocking=False):
                pass
        r_409 = client.post("/api/t_b31/recover", headers={"Authorization": "Bearer tok31"})
        assert r_409.status_code == 409
        assert pipe.batches.get_batch(stale.batch_id).processing_status == "RUNNING"
    finally:
        holder.stdin.write("\n")
        holder.stdin.flush()
        holder.communicate(timeout=15)

    r_200 = client.post("/api/t_b31/recover", headers={"Authorization": "Bearer tok31"})
    assert r_200.status_code == 200
    assert r_200.json()["recovered_batches"] == 1
