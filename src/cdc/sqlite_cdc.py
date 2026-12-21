"""Local SQLite trigger-based CDC simulator for realistic offline integration testing.

NOTE: This is explicitly a local test/dev CDC harness (is_native_log_cdc = False),
NOT native database WAL/LSN/binlog CDC.
"""

from __future__ import annotations

import json
import re
import sqlite3
from pathlib import Path
from typing import Any

from sqlalchemy import text

from src.config.control_plane import utc_now_iso
from src.connectors.base_connector import DiscoveredTable
from src.connectors.sqlite_connector import SQLiteConnector
from .base_cdc import (
    BaseCDCConnector,
    CDCBatchFetch,
    CDCEvent,
    CDCOperation,
    SourceLogExpiredError,
    expand_pk_change_events,
    make_event_id,
)

_SAFE_SQL_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _check_ident(name: str) -> str:
    if not _SAFE_SQL_IDENT.match(name):
        raise ValueError(f"Unsafe SQLite CDC trigger identifier: {name!r}")
    return name


def _decode_json_object(raw: str | None) -> dict[str, Any] | None:
    if raw is None:
        return None
    obj = json.loads(raw)
    if not isinstance(obj, dict):
        return obj
    return {
        k: (
            bytes.fromhex(v["__blob_hex__"])
            if isinstance(v, dict)
            and len(v) == 1
            and "__blob_hex__" in v
            and isinstance(v["__blob_hex__"], str)
            else v
        )
        for k, v in obj.items()
    }


def install_sqlite_cdc_triggers(
    db_path: Path,
    table_name: str,
    primary_keys: list[str],
    columns: list[str],
) -> None:
    """Install INSERT/UPDATE/DELETE triggers writing JSON before/after images to _cdc_change_log."""
    _check_ident(table_name)
    for c in list(primary_keys) + list(columns):
        _check_ident(c)
    conn = sqlite3.connect(str(db_path))
    try:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS _cdc_change_log (
                seq_id       INTEGER PRIMARY KEY AUTOINCREMENT,
                table_name   TEXT NOT NULL,
                operation    TEXT NOT NULL,
                pk_json      TEXT NOT NULL,
                before_json  TEXT,
                after_json   TEXT,
                tx_id        TEXT,
                event_ts     TEXT NOT NULL
            )
            """
        )

        def _json_obj(prefix: str, cols: list[str]) -> str:
            # SQLite json_object rejects BLOB values; wrap runtime BLOBs unambiguously as hex.
            pairs = ", ".join(
                f"'{c}', CASE WHEN typeof({prefix}.\"{c}\") = 'blob' "
                f"THEN json_object('__blob_hex__', hex({prefix}.\"{c}\")) "
                f"ELSE {prefix}.\"{c}\" END"
                for c in cols
            )
            return f"json_object({pairs})"

        pk_new = _json_obj("NEW", primary_keys) if primary_keys else _json_obj("NEW", columns)
        pk_old = _json_obj("OLD", primary_keys) if primary_keys else _json_obj("OLD", columns)
        row_new = _json_obj("NEW", columns)
        row_old = _json_obj("OLD", columns)
        ts_expr = "strftime('%Y-%m-%dT%H:%M:%fZ', 'now')"

        conn.executescript(
            f"""
            DROP TRIGGER IF EXISTS _cdc_{table_name}_ai;
            CREATE TRIGGER _cdc_{table_name}_ai AFTER INSERT ON "{table_name}"
            BEGIN
                INSERT INTO _cdc_change_log (table_name, operation, pk_json, before_json, after_json, event_ts)
                VALUES ('{table_name}', 'INSERT', {pk_new}, NULL, {row_new}, {ts_expr});
            END;

            DROP TRIGGER IF EXISTS _cdc_{table_name}_au;
            CREATE TRIGGER _cdc_{table_name}_au AFTER UPDATE ON "{table_name}"
            BEGIN
                INSERT INTO _cdc_change_log (table_name, operation, pk_json, before_json, after_json, event_ts)
                VALUES ('{table_name}', 'UPDATE', {pk_new}, {row_old}, {row_new}, {ts_expr});
            END;

            DROP TRIGGER IF EXISTS _cdc_{table_name}_ad;
            CREATE TRIGGER _cdc_{table_name}_ad AFTER DELETE ON "{table_name}"
            BEGIN
                INSERT INTO _cdc_change_log (table_name, operation, pk_json, before_json, after_json, event_ts)
                VALUES ('{table_name}', 'DELETE', {pk_old}, {row_old}, NULL, {ts_expr});
            END;
            """
        )
        conn.commit()
    finally:
        conn.close()


class SQLiteSimulatedCDCConnector(BaseCDCConnector):
    """Reads trigger-captured INSERT/UPDATE/DELETE events with before/after images."""

    is_native_log_cdc = False

    def __init__(self, db_connector: SQLiteConnector, connector_id: str | None = None) -> None:
        self.db = db_connector
        self.connector_id = connector_id or f"sqlite_sim_cdc::{db_connector.config.connection_id}"

    def _query(
        self, sql: str, params: dict[str, Any] | None = None, conn: Any | None = None
    ) -> list[dict[str, Any]]:
        if conn is not None:
            res = conn.execute(text(sql), params or {})
            return [dict(r._mapping) for r in res.fetchall()]
        return self.db.execute_read_only(sql, params)

    def _read_sqlite_sequence(self, conn: Any | None = None) -> int | None:
        has_seq = self._query(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'sqlite_sequence'",
            conn=conn,
        )
        if not has_seq:
            return None
        seq_rows = self._query(
            "SELECT seq FROM sqlite_sequence WHERE name = '_cdc_change_log'",
            conn=conn,
        )
        if not seq_rows or seq_rows[0]["seq"] is None:
            return None
        return int(seq_rows[0]["seq"])

    def capture_current_position(self, conn: Any | None = None) -> str:
        rows = self._query(
            "SELECT COALESCE(MAX(seq_id), 0) AS max_seq FROM _cdc_change_log",
            conn=conn,
        )
        max_seq = int(rows[0]["max_seq"]) if rows else 0
        seq_val = self._read_sqlite_sequence(conn=conn)
        return str(max(max_seq, seq_val or 0))

    def check_log_retention(self, table: DiscoveredTable, last_position: str) -> bool:
        try:
            last_i = int(last_position)
        except (TypeError, ValueError):
            return False
        if last_i < 0:
            return False
        rows = self.db.execute_read_only(
            "SELECT MIN(seq_id) AS min_seq, MAX(seq_id) AS max_seq FROM _cdc_change_log"
        )
        seq_val = self._read_sqlite_sequence()
        if not rows or rows[0]["min_seq"] is None:
            if seq_val is None:
                # Fresh never-written log is only valid from position 0; otherwise log/sequence was reset.
                return last_i == 0
            return seq_val == last_i
        min_i = int(rows[0]["min_seq"])
        max_i = int(rows[0]["max_seq"])
        if seq_val is not None and seq_val < last_i:
            return False
        if max_i < last_i:
            return False
        # If events were purged strictly past last_position + 1, retention expired.
        return last_i >= min_i - 1

    def extract_changes(
        self,
        table: DiscoveredTable,
        from_position: str | None,
        batch_size: int = 5_000,
    ) -> CDCBatchFetch:
        if from_position and not self.check_log_retention(table, from_position):
            raise SourceLogExpiredError(
                f"Simulated CDC log purged past position {from_position} for '{table.table_name}'."
            )

        start_seq = int(from_position) if from_position else 0
        rows = self.db.execute_read_only(
            """
            SELECT seq_id, table_name, operation, pk_json, before_json, after_json, tx_id, event_ts
            FROM _cdc_change_log
            WHERE table_name = :tbl AND seq_id > :after_seq
            ORDER BY seq_id ASC
            LIMIT :lim
            """,
            {"tbl": table.table_name, "after_seq": start_seq, "lim": int(batch_size)},
        )

        table_id = f"{self.db.config.connection_id}::{table.table_id}"
        events: list[CDCEvent] = []
        for r in rows:
            pos = str(int(r["seq_id"]))
            op: CDCOperation = r["operation"]  # type: ignore[assignment]
            pk = _decode_json_object(r["pk_json"]) or {}
            before = _decode_json_object(r["before_json"])
            after = _decode_json_object(r["after_json"])
            events.append(
                CDCEvent(
                    event_id=make_event_id(
                        tenant_id=self.db.config.tenant_id,
                        connection_id=self.db.config.connection_id,
                        table_id=table_id,
                        source_position=pos,
                        source_tx_id=r.get("tx_id"),
                        sequence_number=int(r["seq_id"]),
                        operation=op,
                        primary_key=pk,
                    ),
                    tenant_id=self.db.config.tenant_id,
                    database_id=self.db.config.database_name,
                    connection_id=self.db.config.connection_id,
                    table_name=table.table_name,
                    table_id=table_id,
                    primary_key=pk,
                    operation=op,
                    before_image=before,
                    after_image=after,
                    source_tx_id=r.get("tx_id"),
                    source_position=pos,
                    event_timestamp=str(r["event_ts"] or utc_now_iso()),
                    sequence_number=int(r["seq_id"]),
                )
            )
        events = expand_pk_change_events(events, table.primary_keys)
        end_pos = events[-1].source_position if events else str(start_seq)
        return CDCBatchFetch(
            events=events,
            start_position=str(start_seq),
            end_position=end_pos,
            has_more=(len(rows) >= batch_size),
        )
