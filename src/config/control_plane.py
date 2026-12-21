"""Durable ACID SQLite (WAL) control-plane store isolated per tenant."""

from __future__ import annotations

import sqlite3
import threading
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterator

from .settings import TenantPaths


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


_SCHEMA_SQL = """
PRAGMA journal_mode = WAL;
PRAGMA synchronous = FULL;
PRAGMA foreign_keys = ON;
PRAGMA busy_timeout = 10000;

CREATE TABLE IF NOT EXISTS connections (
    connection_id       TEXT PRIMARY KEY,
    tenant_id           TEXT NOT NULL,
    name                TEXT NOT NULL,
    dialect             TEXT NOT NULL,
    host                TEXT,
    port                INTEGER,
    database_name       TEXT NOT NULL,
    username            TEXT,
    password_secret_ref TEXT,
    read_only           INTEGER NOT NULL DEFAULT 1,
    cdc_mode            TEXT NOT NULL DEFAULT 'auto',
    options_json        TEXT NOT NULL DEFAULT '{}',
    status              TEXT NOT NULL DEFAULT 'registered',
    last_health_check   TEXT,
    created_at          TEXT NOT NULL,
    updated_at          TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS metadata_tables (
    table_id                 TEXT PRIMARY KEY,
    tenant_id                TEXT NOT NULL,
    connection_id            TEXT NOT NULL,
    database_name            TEXT NOT NULL,
    schema_name              TEXT NOT NULL,
    table_name               TEXT NOT NULL,
    primary_keys_json        TEXT NOT NULL DEFAULT '[]',
    foreign_keys_json        TEXT NOT NULL DEFAULT '[]',
    unique_constraints_json  TEXT NOT NULL DEFAULT '[]',
    indexes_json             TEXT NOT NULL DEFAULT '[]',
    estimated_row_count      INTEGER,
    estimated_size_bytes     INTEGER,
    available_cdc_mechanism  TEXT NOT NULL DEFAULT 'none',
    cdc_config_json          TEXT NOT NULL DEFAULT '{}',
    extraction_strategy      TEXT NOT NULL DEFAULT 'full_reload',
    timestamp_column         TEXT,
    last_successful_extract  TEXT,
    schema_fingerprint       TEXT NOT NULL,
    dataset_version          INTEGER NOT NULL DEFAULT 1,
    governance_status        TEXT NOT NULL DEFAULT 'APPROVED',
    updated_at               TEXT NOT NULL,
    FOREIGN KEY (connection_id) REFERENCES connections(connection_id)
);

CREATE TABLE IF NOT EXISTS metadata_columns (
    table_id           TEXT NOT NULL,
    column_name        TEXT NOT NULL,
    ordinal_position   INTEGER NOT NULL,
    data_type          TEXT NOT NULL,
    nullable           INTEGER NOT NULL DEFAULT 1,
    is_primary_key     INTEGER NOT NULL DEFAULT 0,
    is_foreign_key     INTEGER NOT NULL DEFAULT 0,
    fk_target          TEXT,
    classification     TEXT NOT NULL DEFAULT 'UNCLASSIFIED',
    sensitivity_level  TEXT NOT NULL DEFAULT 'LOW',
    pii_entities_json  TEXT NOT NULL DEFAULT '[]',
    policy_action      TEXT NOT NULL DEFAULT 'ALLOW',
    PRIMARY KEY (table_id, column_name),
    FOREIGN KEY (table_id) REFERENCES metadata_tables(table_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS schema_snapshots (
    snapshot_id         INTEGER PRIMARY KEY AUTOINCREMENT,
    tenant_id           TEXT NOT NULL,
    table_id            TEXT NOT NULL,
    dataset_version     INTEGER NOT NULL,
    schema_fingerprint  TEXT NOT NULL,
    drift_class         TEXT NOT NULL,
    changes_json        TEXT NOT NULL DEFAULT '[]',
    schema_json         TEXT NOT NULL,
    status              TEXT NOT NULL DEFAULT 'APPLIED',
    created_at          TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS cdc_checkpoints (
    connector_id             TEXT NOT NULL,
    tenant_id                TEXT NOT NULL,
    connection_id            TEXT NOT NULL,
    table_id                 TEXT NOT NULL,
    last_committed_position  TEXT,
    snapshot_completed       INTEGER NOT NULL DEFAULT 0,
    last_batch_id            TEXT,
    last_extraction_time     TEXT,
    last_tx_position         TEXT,
    schema_version           INTEGER NOT NULL DEFAULT 1,
    processing_status        TEXT NOT NULL DEFAULT 'IDLE',
    updated_at               TEXT NOT NULL,
    PRIMARY KEY (connector_id, table_id)
);

CREATE TABLE IF NOT EXISTS batches (
    batch_id             TEXT PRIMARY KEY,
    tenant_id            TEXT NOT NULL,
    connection_id        TEXT NOT NULL,
    table_id             TEXT NOT NULL,
    dataset_id           TEXT NOT NULL,
    mode                 TEXT NOT NULL,
    start_position       TEXT,
    end_position         TEXT,
    record_count         INTEGER NOT NULL DEFAULT 0,
    insert_count         INTEGER NOT NULL DEFAULT 0,
    update_count         INTEGER NOT NULL DEFAULT 0,
    delete_count         INTEGER NOT NULL DEFAULT 0,
    processing_status    TEXT NOT NULL,
    retry_count          INTEGER NOT NULL DEFAULT 0,
    start_timestamp      TEXT NOT NULL,
    completion_timestamp TEXT,
    duration_ms          REAL,
    error_info           TEXT,
    manifest_path        TEXT
);

CREATE TABLE IF NOT EXISTS processed_events (
    event_id         TEXT PRIMARY KEY,
    tenant_id        TEXT NOT NULL,
    connection_id    TEXT NOT NULL,
    table_id         TEXT NOT NULL,
    batch_id         TEXT NOT NULL,
    source_position  TEXT,
    tx_id            TEXT,
    operation        TEXT NOT NULL,
    event_timestamp  TEXT,
    processed_at     TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_processed_events_table ON processed_events(table_id, processed_at);

CREATE TABLE IF NOT EXISTS dead_letter_events (
    dlq_id             TEXT PRIMARY KEY,
    tenant_id          TEXT NOT NULL,
    batch_id           TEXT NOT NULL,
    table_id           TEXT NOT NULL,
    event_id           TEXT,
    error_type         TEXT NOT NULL,
    error_message      TEXT NOT NULL,
    encrypted_payload  TEXT,
    retry_count        INTEGER NOT NULL DEFAULT 0,
    status             TEXT NOT NULL DEFAULT 'OPEN',
    created_at         TEXT NOT NULL,
    resolved_at        TEXT
);

CREATE TABLE IF NOT EXISTS quality_reports (
    report_id            TEXT PRIMARY KEY,
    tenant_id            TEXT NOT NULL,
    batch_id             TEXT NOT NULL,
    table_id             TEXT NOT NULL,
    total_records        INTEGER NOT NULL,
    valid_records        INTEGER NOT NULL,
    invalid_records      INTEGER NOT NULL,
    quarantined_records  INTEGER NOT NULL,
    quality_score        REAL NOT NULL,
    failed_rules_json    TEXT NOT NULL DEFAULT '[]',
    created_at           TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS governance_events (
    event_id        TEXT PRIMARY KEY,
    tenant_id       TEXT NOT NULL,
    actor           TEXT NOT NULL,
    actor_role      TEXT NOT NULL,
    action          TEXT NOT NULL,
    resource        TEXT NOT NULL,
    classification  TEXT,
    decision        TEXT NOT NULL,
    masked_count    INTEGER NOT NULL DEFAULT 0,
    pii_count       INTEGER NOT NULL DEFAULT 0,
    reason          TEXT,
    created_at      TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS warehouse_versions (
    version         INTEGER PRIMARY KEY,
    tenant_id       TEXT NOT NULL,
    status          TEXT NOT NULL,
    tables_json     TEXT NOT NULL,
    scd2_changes    INTEGER NOT NULL DEFAULT 0,
    ri_valid        INTEGER NOT NULL DEFAULT 1,
    checksum        TEXT NOT NULL,
    notes           TEXT,
    published_at    TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS powerbi_models (
    model_id           TEXT PRIMARY KEY,
    tenant_id          TEXT NOT NULL,
    project_name       TEXT NOT NULL,
    model_version      INTEGER NOT NULL,
    warehouse_version  INTEGER NOT NULL,
    output_path        TEXT NOT NULL,
    status             TEXT NOT NULL,
    validation_json    TEXT NOT NULL DEFAULT '{}',
    created_at         TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS audit_logs (
    seq           INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id      TEXT NOT NULL UNIQUE,
    tenant_id     TEXT NOT NULL,
    actor         TEXT NOT NULL,
    role          TEXT NOT NULL,
    layer         TEXT NOT NULL,
    action        TEXT NOT NULL,
    resource      TEXT NOT NULL,
    status        TEXT NOT NULL,
    details_json  TEXT NOT NULL DEFAULT '{}',
    prev_hash     TEXT NOT NULL,
    entry_hash    TEXT NOT NULL,
    created_at    TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS lineage_edges (
    edge_id        TEXT PRIMARY KEY,
    tenant_id      TEXT NOT NULL,
    run_id         TEXT NOT NULL,
    source_ref     TEXT NOT NULL,
    target_ref     TEXT NOT NULL,
    operation      TEXT NOT NULL,
    metadata_json  TEXT NOT NULL DEFAULT '{}',
    created_at     TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS storage_compaction_runs (
    run_id        TEXT PRIMARY KEY,
    tenant_id     TEXT NOT NULL,
    layer         TEXT NOT NULL,
    table_name    TEXT NOT NULL,
    files_before  INTEGER NOT NULL,
    files_after   INTEGER NOT NULL,
    bytes_before  INTEGER NOT NULL,
    bytes_after   INTEGER NOT NULL,
    created_at    TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS parquet_files (
    file_path       TEXT PRIMARY KEY,
    tenant_id       TEXT NOT NULL,
    layer           TEXT NOT NULL,
    table_name      TEXT NOT NULL,
    batch_id        TEXT,
    schema_version  INTEGER NOT NULL DEFAULT 1,
    row_count       INTEGER NOT NULL,
    size_bytes      INTEGER NOT NULL,
    sha256          TEXT NOT NULL,
    status          TEXT NOT NULL DEFAULT 'ACTIVE',
    created_at      TEXT NOT NULL
);
"""


class ControlPlaneDB:
    """Thread-safe, ACID SQLite WAL control-plane store for a single tenant."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._init_schema()

    @classmethod
    def for_tenant(cls, paths: TenantPaths) -> ControlPlaneDB:
        paths.ensure_dirs()
        return cls(paths.control_plane_db)

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), timeout=30.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode = WAL;")
        conn.execute("PRAGMA synchronous = FULL;")
        conn.execute("PRAGMA foreign_keys = ON;")
        conn.execute("PRAGMA busy_timeout = 10000;")
        return conn

    def _init_schema(self) -> None:
        with self._lock:
            conn = self._connect()
            try:
                conn.executescript(_SCHEMA_SQL)
            finally:
                conn.close()

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        """Run statements inside an explicit IMMEDIATE transaction."""
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE;")
                yield conn
                conn.execute("COMMIT;")
            except Exception:
                conn.execute("ROLLBACK;")
                raise
            finally:
                conn.close()

    @contextmanager
    def read(self) -> Iterator[sqlite3.Connection]:
        conn = self._connect()
        try:
            yield conn
        finally:
            conn.close()
