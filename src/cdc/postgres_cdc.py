"""PostgreSQL logical replication / WAL-based CDC connector."""

from __future__ import annotations

import json
import re
from typing import Any

from src.config.control_plane import utc_now_iso
from src.connectors.base_connector import DiscoveredTable
from src.connectors.postgres_connector import PostgresConnector
from .base_cdc import (
    BaseCDCConnector,
    CDCBatchFetch,
    CDCEvent,
    CDCOperation,
    SourceLogExpiredError,
    expand_pk_change_events,
    make_event_id,
)


def parse_pg_lsn(lsn: str) -> tuple[int, int]:
    """Convert PostgreSQL LSN '16/B374D848' into sortable integer tuple."""
    parts = lsn.strip().split("/")
    if len(parts) != 2:
        raise ValueError(f"Invalid PostgreSQL LSN: {lsn!r}")
    return (int(parts[0], 16), int(parts[1], 16))


_WAL2JSON_OP: dict[str, CDCOperation] = {"insert": "INSERT", "update": "UPDATE", "delete": "DELETE"}


class PostgresCDCConnector(BaseCDCConnector):
    """Reads PostgreSQL logical replication slots (wal2json / pgoutput adapter)."""

    is_native_log_cdc = True

    def __init__(
        self,
        db_connector: PostgresConnector,
        slot_name: str | None = None,
        connector_id: str | None = None,
    ) -> None:
        self.db = db_connector
        self.slot_name = slot_name or db_connector.config.options.get("replication_slot", "db2pbip_slot")
        if not re.match(r"^[a-zA-Z0-9_]+$", self.slot_name):
            raise ValueError(f"Invalid PostgreSQL replication slot name: {self.slot_name!r}")
        self.connector_id = connector_id or f"postgres_cdc::{db_connector.config.connection_id}"

    def normalize_position(self, position: str | None) -> str:
        if position is None:
            return "0/0"
        cleaned = str(position).strip()
        return "0/0" if cleaned in ("", "0") else cleaned

    def position_sort_key(self, position: str) -> tuple:
        normalized = self.normalize_position(position)
        try:
            hi, lo = parse_pg_lsn(normalized)
            return (0, hi, lo)
        except ValueError:
            return (1, str(position))

    def capture_current_position(self) -> str:
        rows = self.db.execute_read_only("SELECT pg_current_wal_lsn()::text AS lsn")
        return str(rows[0]["lsn"]) if rows else "0/0"

    def check_log_retention(self, table: DiscoveredTable, last_position: str) -> bool:
        rows = self.db.execute_read_only(
            """
            SELECT slot_name, wal_status, confirmed_flush_lsn::text AS flush_lsn
            FROM pg_replication_slots
            WHERE slot_name = :slot_name
            """,
            {"slot_name": self.slot_name},
        )
        if not rows:
            return False
        wal_status = str(rows[0].get("wal_status") or "").lower()
        return wal_status != "lost"

    def extract_changes(
        self,
        table: DiscoveredTable,
        from_position: str | None,
        batch_size: int = 5_000,
    ) -> CDCBatchFetch:
        norm_from = self.normalize_position(from_position) if from_position is not None else None
        if norm_from and not self.check_log_retention(table, norm_from):
            raise SourceLogExpiredError(
                f"PostgreSQL replication slot '{self.slot_name}' is missing or WAL status is 'lost'."
            )

        rows = self.db.execute_read_only(
            """
            SELECT lsn::text AS lsn, xid::text AS xid, data
            FROM pg_logical_slot_peek_changes(:slot_name, NULL, :max_changes)
            """,
            {"slot_name": self.slot_name, "max_changes": int(batch_size)},
        )
        events = self._parse_wal2json_rows(table, rows, norm_from)
        if rows:
            max_row_lsn = max((str(r["lsn"]) for r in rows), key=self.position_sort_key)
            if norm_from and self.position_sort_key(max_row_lsn) < self.position_sort_key(norm_from):
                end_pos = norm_from
            else:
                end_pos = max_row_lsn
        else:
            end_pos = norm_from or self.capture_current_position()
        return CDCBatchFetch(
            events=events,
            start_position=norm_from,
            end_position=str(end_pos),
            has_more=(len(rows) >= batch_size),
        )

    def advance_slot(self, upto_lsn: str) -> str:
        """Advance slot forward to upto_lsn (never backwards). Call only after durable commit."""
        target = self.normalize_position(upto_lsn)
        parse_pg_lsn(target)
        rows = self.db.execute_read_only(
            """
            SELECT slot_name, wal_status, confirmed_flush_lsn::text AS flush_lsn
            FROM pg_replication_slots
            WHERE slot_name = :slot_name
            """,
            {"slot_name": self.slot_name},
        )
        if not rows:
            raise SourceLogExpiredError(
                f"PostgreSQL replication slot '{self.slot_name}' is missing."
            )
        cur_flush = rows[0].get("flush_lsn")
        if cur_flush is not None:
            cur_norm = self.normalize_position(str(cur_flush))
            if self.position_sort_key(target) <= self.position_sort_key(cur_norm):
                return cur_norm
        elif target == "0/0":
            return target
        return self.db.advance_replication_slot(self.slot_name, target)

    def _parse_wal2json_rows(
        self,
        table: DiscoveredTable,
        rows: list[dict[str, Any]],
        from_position: str | None,
    ) -> list[CDCEvent]:
        table_id = f"{self.db.config.connection_id}::{table.table_id}"
        from_key = self.position_sort_key(from_position) if from_position is not None else None
        events: list[CDCEvent] = []
        seq = 0
        for row in rows:
            lsn = str(row["lsn"])
            if from_key is not None and self.position_sort_key(lsn) <= from_key:
                continue
            tx_id = str(row.get("xid") or "")
            raw_data = row.get("data")
            try:
                doc = json.loads(raw_data) if isinstance(raw_data, str) else raw_data
            except Exception as exc:
                raise ValueError(
                    f"Unparseable PostgreSQL CDC payload at LSN {lsn} (slot '{self.slot_name}'): {exc}"
                ) from exc
            if not isinstance(doc, dict) or not isinstance(doc.get("change"), list):
                raise ValueError(
                    f"Unsupported PostgreSQL CDC payload format at LSN {lsn} "
                    f"(expected wal2json v1 JSON object with 'change' list; got {type(doc).__name__})."
                )
            for ch in doc["change"]:
                if not isinstance(ch, dict):
                    raise ValueError(
                        f"Invalid wal2json change entry at LSN {lsn}: expected dict, got {type(ch).__name__}."
                    )
                if ch.get("schema") != table.schema_name or ch.get("table") != table.table_name:
                    continue
                raw_kind = ch.get("kind")
                op = _WAL2JSON_OP.get(str(raw_kind or "").lower())
                if op is None:
                    raise ValueError(
                        f"Unsupported wal2json operation {raw_kind!r} at LSN {lsn} "
                        f"on {table.schema_name}.{table.table_name}."
                    )
                after = (
                    dict(zip(ch.get("columnnames", []), ch.get("columnvalues", [])))
                    if op in ("INSERT", "UPDATE")
                    else None
                )
                oldkeys = ch.get("oldkeys") or {}
                before = (
                    dict(zip(oldkeys.get("keynames", []), oldkeys.get("keyvalues", [])))
                    if oldkeys
                    else None
                )
                base_pk_src = after or before or {}
                pk = {k: base_pk_src.get(k) for k in table.primary_keys} if table.primary_keys else base_pk_src
                seq += 1
                events.append(
                    CDCEvent(
                        event_id=make_event_id(
                            tenant_id=self.db.config.tenant_id,
                            connection_id=self.db.config.connection_id,
                            table_id=table_id,
                            source_position=lsn,
                            source_tx_id=tx_id,
                            sequence_number=seq,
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
                        source_tx_id=tx_id,
                        source_position=lsn,
                        event_timestamp=doc.get("timestamp") or utc_now_iso(),
                        sequence_number=seq,
                    )
                )
        return expand_pk_change_events(events, table.primary_keys)
