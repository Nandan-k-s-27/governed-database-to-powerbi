"""Phase 3, 4 & 5 tests: Full Load, Batch/Retry/DLQ, CDC, Checkpoints, Parquet ZSTD & Compaction."""

from __future__ import annotations

import sqlite3
from pathlib import Path
import pytest

from src.batch import BatchExecutor, BatchManager, DeadLetterQueue
from src.cdc import (
    CDCEvent,
    CDCEventProcessor,
    CheckpointManager,
    SQLiteSimulatedCDCConnector,
    install_sqlite_cdc_triggers,
    make_event_id,
    parse_binlog_position,
    parse_pg_lsn,
)
from src.cdc.postgres_cdc import PostgresCDCConnector
from src.cdc.sqlserver_cdc import SQLServerCDCConnector
from src.config import LocalEncryptedSecretsManager, PlatformSettings
from src.config.control_plane import ControlPlaneDB
from src.config.settings import BatchSettings, ParquetSettings
from src.connectors import ConnectionConfig, PostgresConnector, SQLServerConnector, create_connector
from src.ingestion import ExtractionPlanner, FullLoadEngine
from src.metadata import MetadataRegistry, SchemaDiscoveryService
from src.storage import ParquetCompactor, ParquetReader, ParquetWriter, PartitionManager


def _make_source_with_cdc(db_path: Path) -> None:
    conn = sqlite3.connect(str(db_path))
    conn.executescript(
        """
        PRAGMA foreign_keys = ON;
        CREATE TABLE customers (
            customer_id INTEGER PRIMARY KEY,
            full_name TEXT NOT NULL,
            email TEXT,
            city TEXT
        );
        CREATE TABLE orders (
            order_id INTEGER PRIMARY KEY,
            customer_id INTEGER NOT NULL,
            order_date TEXT NOT NULL,
            amount REAL NOT NULL,
            FOREIGN KEY (customer_id) REFERENCES customers(customer_id)
        );
        INSERT INTO customers VALUES
            (1, 'Alice', 'alice@example.com', 'Bengaluru'),
            (2, 'Bob', 'bob@example.com', 'Mumbai'),
            (3, 'Cara', 'cara@example.com', 'Delhi');
        INSERT INTO orders VALUES
            (101, 1, '2026-01-05', 120.50),
            (102, 2, '2026-01-06', 85.00),
            (103, 1, '2026-01-07', 210.00);
        """
    )
    conn.commit()
    conn.close()
    install_sqlite_cdc_triggers(db_path, "customers", ["customer_id"], ["customer_id", "full_name", "email", "city"])
    install_sqlite_cdc_triggers(db_path, "orders", ["order_id"], ["order_id", "customer_id", "order_date", "amount"])


def test_full_load_cdc_checkpoints_dedup_and_raw_encryption(tmp_path: Path) -> None:
    src_db = tmp_path / "shop.db"
    _make_source_with_cdc(src_db)

    settings = PlatformSettings(storage_root=tmp_path / "storage")
    paths = settings.tenant_paths("tenant_001")
    cp = ControlPlaneDB.for_tenant(paths)
    vault = LocalEncryptedSecretsManager(settings.storage_root, master_key="test-key")
    registry = MetadataRegistry(cp, "tenant_001")

    cfg = ConnectionConfig(
        connection_id="shop", tenant_id="tenant_001", name="Shop",
        dialect="sqlite", database_name=str(src_db), read_only=True,
    )
    connector = create_connector(cfg)
    cdc_conn = SQLiteSimulatedCDCConnector(connector)  # type: ignore[arg-type]
    assert cdc_conn.is_native_log_cdc is False

    try:
        registry.register_connection(cfg, status="healthy")
        tables = SchemaDiscoveryService().discover(connector)
        by_name = {t.table_name: t for t in tables}
        assert by_name["customers"].extraction_strategy == "simulated_trigger_cdc"

        # Extraction planner puts parent customers before child orders
        levels = ExtractionPlanner().plan_levels(tables)
        assert [t.table_name for t in levels[0]] == ["customers"]
        assert [t.table_name for t in levels[1]] == ["orders"]

        # Controlled initial full load (batch_size=2 forces chunking!)
        full_loader = FullLoadEngine(
            connector=connector, tenant_paths=paths, control_plane=cp, registry=registry
        )
        load_results = full_loader.load_all(
            tables, batch_size=2, position_supplier=cdc_conn.capture_current_position
        )
        res_by_tbl = {r.table_name: r for r in load_results}
        assert res_by_tbl["customers"].row_count == 3
        assert res_by_tbl["customers"].chunk_count == 2
        assert res_by_tbl["orders"].row_count == 3

        # Mark snapshot completed in durable checkpoint store
        ckpts = CheckpointManager(cp, "tenant_001")
        for r in load_results:
            ckpts.mark_snapshot_completed(
                connector_id=cdc_conn.connector_id,
                connection_id="shop",
                table_id=r.table_id,
                snapshot_position=r.snapshot_position,
                committed_batch_id=r.batch_id,
            )

        # Verify refusal to advance checkpoint on uncommitted batch
        bm = BatchManager(cp, "tenant_001")
        uncommitted = bm.start_batch(
            connection_id="shop", table_id=res_by_tbl["customers"].table_id,
            dataset_id="customers", mode="CDC_INCREMENTAL",
        )
        with pytest.raises(RuntimeError, match="not COMMITTED"):
            ckpts.advance_checkpoint(
                connector_id=cdc_conn.connector_id,
                connection_id="shop",
                table_id=res_by_tbl["customers"].table_id,
                new_position="99",
                committed_batch_id=uncommitted.batch_id,
            )
        bm.fail_batch(uncommitted.batch_id, "simulated crash")

        # Generate INSERT, UPDATE, and DELETE events on source DB
        w = sqlite3.connect(str(src_db))
        w.execute("INSERT INTO customers VALUES (4, 'Dana', 'dana@example.com', 'Chennai')")
        w.execute("UPDATE customers SET city = 'Pune' WHERE customer_id = 1")
        w.execute("DELETE FROM customers WHERE customer_id = 3")
        w.commit()
        w.close()

        # Process CDC batch (encrypts raw PII payloads at rest!)
        proc = CDCEventProcessor(
            cdc_connector=cdc_conn, tenant_paths=paths, control_plane=cp,
            secrets_manager=vault, encrypt_raw_cdc=True,
        )
        cdc_res = proc.poll_and_land(by_name["customers"], "shop")
        assert cdc_res.insert_count == 1
        assert cdc_res.update_count == 1
        assert cdc_res.delete_count == 1
        assert cdc_res.duplicate_count == 0
        assert cdc_res.raw_parquet_path is not None

        # Verify raw CDC Parquet does NOT leak plaintext email on disk
        raw_df = ParquetReader().read_file_polars(Path(cdc_res.raw_parquet_path))
        joined = " ".join(str(v) for v in raw_df["after_image_payload"].to_list() if v)
        assert "dana@example.com" not in joined

        # Simulate replay / duplicate events (out-of-order + duplicate) -> 0 duplicates committed!
        replayed = list(reversed(cdc_res.events))
        replay_res = proc.poll_and_land(
            by_name["customers"], "shop",
            override_events=replayed,
            override_end_position=cdc_res.end_position,
        )
        assert replay_res.unique_count == 0
        assert replay_res.duplicate_count == 3

        # Simulate application restart: new CheckpointManager reads durable offset
        restarted_ckpts = CheckpointManager(cp, "tenant_001")
        ckpt = restarted_ckpts.get(cdc_conn.connector_id, res_by_tbl["customers"].table_id)
        assert ckpt is not None and ckpt.last_committed_position == "3"

        # Simulate source log expiration -> signals RESNAPSHOT_REQUIRED
        w = sqlite3.connect(str(src_db))
        w.execute("DELETE FROM _cdc_change_log")
        w.execute("INSERT INTO customers VALUES (5, 'Eli', 'eli@example.com', 'Jaipur')")
        w.execute("INSERT INTO customers VALUES (6, 'Fay', 'fay@example.com', 'Kochi')")
        w.execute("DELETE FROM _cdc_change_log WHERE seq_id = 4")
        w.commit()
        w.close()
        expired_res = proc.poll_and_land(by_name["customers"], "shop")
        assert expired_res.resnapshot_required is True
        assert restarted_ckpts.get(cdc_conn.connector_id, res_by_tbl["customers"].table_id).processing_status == "RESNAPSHOT_REQUIRED"
    finally:
        connector.close()


def test_batch_retry_and_dead_letter_encryption(tmp_path: Path) -> None:
    paths = PlatformSettings(storage_root=tmp_path).tenant_paths("t_dlq")
    cp = ControlPlaneDB.for_tenant(paths)
    vault = LocalEncryptedSecretsManager(tmp_path, master_key="k")
    bm = BatchManager(cp, "t_dlq")
    dlq = DeadLetterQueue(cp, "t_dlq", paths.dead_letter, secrets_manager=vault)
    executor = BatchExecutor(
        BatchSettings(max_retries=2, retry_base_delay_sec=0.01, retry_max_delay_sec=0.1),
        bm,
        dlq=dlq,
    )

    attempts = {"n": 0}
    b1 = bm.start_batch(connection_id="c", table_id="t", dataset_id="d", mode="CDC")

    def _flaky() -> str:
        attempts["n"] += 1
        if attempts["n"] < 2:
            raise ConnectionError("transient network blip")
        return "ok"

    assert executor.run_with_retry(b1.batch_id, "t", _flaky) == "ok"
    bm.commit_batch(b1.batch_id, record_count=1, retry_count=1)

    b2 = bm.start_batch(connection_id="c", table_id="t", dataset_id="d", mode="CDC")
    with pytest.raises(RuntimeError):
        executor.run_with_retry(
            b2.batch_id, "t",
            lambda: (_ for _ in ()).throw(RuntimeError("permanent failure")),
            dlq_payload={"email": "secret@example.com"},
        )
    open_dlq = dlq.list_open()
    assert len(open_dlq) == 1
    assert "secret@example.com" not in str(open_dlq[0])
    for f in paths.dead_letter.glob("*.json"):
        assert "secret@example.com" not in f.read_text(encoding="utf-8")
    assert dlq.read_payload(open_dlq[0]["dlq_id"]) == {"email": "secret@example.com"}


def test_parquet_zstd_compaction_and_partition_guard(tmp_path: Path) -> None:
    paths = PlatformSettings(storage_root=tmp_path).tenant_paths("t_pq")
    cp = ControlPlaneDB.for_tenant(paths)
    p_settings = ParquetSettings(small_file_threshold_mb=1.0, compaction_min_files=3)
    writer = ParquetWriter(p_settings, control_plane=cp, tenant_id="t_pq")
    reader = ParquetReader()

    tbl_dir = paths.processed_table_dir("sales")
    for i in range(4):
        writer.write_rows(
            [{"id": i * 10 + j, "region": "APAC", "val": float(j)} for j in range(10)],
            tbl_dir / f"part-{i}.parquet",
            layer="processed",
            table_name="sales",
        )
    meta_before = reader.read_metadata(tbl_dir / "part-0.parquet")
    assert meta_before["num_rows"] == 10
    assert meta_before["custom_metadata"]["db2pbip.tenant_id"] == "t_pq"

    compactor = ParquetCompactor(p_settings, control_plane=cp, tenant_id="t_pq")
    cmp_res = compactor.compact_directory(tbl_dir, layer="processed", table_name="sales")
    assert cmp_res.compacted is True
    assert cmp_res.files_before == 4
    assert cmp_res.files_after == 1
    assert reader.read_directory_polars(tbl_dir).height == 40

    # Refuse high-cardinality partitioning
    assert PartitionManager.should_partition(100_000, cardinality=50_000) is False
    assert PartitionManager.should_partition(10_000, cardinality=12) is False
    assert PartitionManager.should_partition(100_000, cardinality=24) is True
    assert PartitionManager.derive_year_month_partition("2026-04-15", "order_ym") == "order_ym=2026-04"


def test_native_cdc_parsers_for_sqlserver_postgres_mysql() -> None:
    assert parse_pg_lsn("16/B374D848") < parse_pg_lsn("17/00000001")
    assert parse_binlog_position("mysql-bin.000003:100") < parse_binlog_position("mysql-bin.000003:200")
    assert parse_binlog_position("mysql-bin.000003:999") < parse_binlog_position("mysql-bin.000004:1")

    from src.connectors.base_connector import DiscoveredColumn, DiscoveredTable
    tbl = DiscoveredTable(
        database_name="db", schema_name="dbo", table_name="cust",
        columns=[DiscoveredColumn(name="id", ordinal_position=0, data_type="INT", is_primary_key=True),
                 DiscoveredColumn(name="city", ordinal_position=1, data_type="VARCHAR(50)")],
        primary_keys=["id"],
    )
    ss = SQLServerCDCConnector(SQLServerConnector(ConnectionConfig(
        connection_id="ss", tenant_id="t", name="ss", dialect="sqlserver", database_name="db"
    )))
    events = ss._convert_cdc_rows(tbl, [
        {"__$operation": 2, "__$start_lsn": b"\x00\x01", "__$seqval": b"\x00\x01", "id": 1, "city": "LA"},
        {"__$operation": 3, "__$start_lsn": b"\x00\x02", "__$seqval": b"\x00\x02", "id": 1, "city": "LA"},
        {"__$operation": 4, "__$start_lsn": b"\x00\x02", "__$seqval": b"\x00\x02", "id": 1, "city": "NYC"},
        {"__$operation": 1, "__$start_lsn": b"\x00\x03", "__$seqval": b"\x00\x03", "id": 1, "city": "NYC"},
    ])
    assert [e.operation for e in events] == ["INSERT", "UPDATE", "DELETE"]
    assert events[1].before_image == {"id": 1, "city": "LA"}
    assert events[1].after_image == {"id": 1, "city": "NYC"}

    pg_tbl = tbl.model_copy(update={"schema_name": "public"})
    pg = PostgresCDCConnector(PostgresConnector(ConnectionConfig(
        connection_id="pg", tenant_id="t", name="pg", dialect="postgresql", database_name="db"
    )))
    pg_events = pg._parse_wal2json_rows(pg_tbl, [{
        "lsn": "0/16B3748",
        "xid": "42",
        "data": '{"change":[{"kind":"insert","schema":"public","table":"cust","columnnames":["id","city"],"columnvalues":[9,"BLR"]}]}',
    }], from_position="0/1000")
    assert len(pg_events) == 1 and pg_events[0].after_image == {"id": 9, "city": "BLR"}
