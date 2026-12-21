"""MySQL row-based binary log CDC connector."""

from __future__ import annotations

from typing import Any, Protocol

from src.connectors.base_connector import DiscoveredTable
from src.connectors.mysql_connector import MySQLConnector
from .base_cdc import (
    BaseCDCConnector,
    CDCBatchFetch,
    CDCEvent,
    SourceLogExpiredError,
    expand_pk_change_events,
)


def parse_binlog_position(position: str) -> tuple[str, int]:
    """Parse 'mysql-bin.000003:1542' into sortable tuple."""
    if ":" not in position:
        return (position, 0)
    fname, offset = position.rsplit(":", 1)
    return (fname, int(offset))


class BinlogStreamProvider(Protocol):
    """Pluggable provider wrapping pymysqlreplication.BinLogStreamReader or Debezium."""

    def read_events(
        self,
        *,
        schema_name: str,
        table_name: str,
        log_file: str,
        log_pos: int,
        batch_size: int,
    ) -> list[CDCEvent]: ...


class MySQLCDCConnector(BaseCDCConnector):
    """Manages MySQL row-based binlog positions, retention validation, and stream extraction."""

    is_native_log_cdc = True

    def __init__(
        self,
        db_connector: MySQLConnector,
        stream_provider: BinlogStreamProvider | None = None,
        connector_id: str | None = None,
    ) -> None:
        self.db = db_connector
        self.stream_provider = stream_provider
        self.connector_id = connector_id or f"mysql_cdc::{db_connector.config.connection_id}"

    def position_sort_key(self, position: str) -> tuple:
        fname, off = parse_binlog_position(position)
        return (0, fname, off)

    def capture_current_position(self) -> str:
        # MySQL 8.0/8.4 compatibility
        try:
            rows = self.db.execute_read_only("SHOW BINARY LOG STATUS")
        except Exception:
            rows = self.db.execute_read_only("SHOW MASTER STATUS")
        if not rows:
            raise RuntimeError("MySQL binary logging is not enabled or user lacks REPLICATION CLIENT.")
        return f"{rows[0]['File']}:{rows[0]['Position']}"

    def check_log_retention(self, table: DiscoveredTable, last_position: str) -> bool:
        target_file, _ = parse_binlog_position(last_position)
        try:
            rows = self.db.execute_read_only("SHOW BINARY LOGS")
        except Exception:
            return False
        available = {str(r["Log_name"]) for r in rows}
        return target_file in available

    def extract_changes(
        self,
        table: DiscoveredTable,
        from_position: str | None,
        batch_size: int = 5_000,
    ) -> CDCBatchFetch:
        if from_position and not self.check_log_retention(table, from_position):
            raise SourceLogExpiredError(
                f"MySQL binlog file for position '{from_position}' has been purged."
            )
        if self.stream_provider is None:
            raise NotImplementedError(
                "MySQL binlog row streaming requires installing the 'mysql-replication' optional "
                "extra and supplying a BinlogStreamProvider (e.g., pymysqlreplication wrapper)."
            )
        # Capture binlog tip BEFORE reading so concurrent writes during read_events are never skipped.
        upper_pos = self.capture_current_position()
        start_pos = from_position or upper_pos
        log_file, log_pos = parse_binlog_position(start_pos)
        raw_events = self.stream_provider.read_events(
            schema_name=table.schema_name,
            table_name=table.table_name,
            log_file=log_file,
            log_pos=log_pos,
            batch_size=batch_size,
        )
        events = expand_pk_change_events(raw_events, table.primary_keys)
        if events:
            end_pos = max((e.source_position for e in events), key=self.position_sort_key)
        elif self.position_sort_key(upper_pos) > self.position_sort_key(start_pos):
            end_pos = upper_pos
        else:
            end_pos = start_pos
        return CDCBatchFetch(
            events=events,
            start_position=start_pos,
            end_position=end_pos,
            has_more=(len(raw_events) >= batch_size),
        )
