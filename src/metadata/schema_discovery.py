"""Metadata-driven schema discovery & safe extraction strategy selector."""

from __future__ import annotations

from src.connectors.base_connector import (
    BaseConnector,
    DiscoveredTable,
    ExtractionStrategy,
)


def select_extraction_strategy(table: DiscoveredTable) -> ExtractionStrategy:
    """Automatically choose the safest extraction strategy based on source capabilities.

    Never assumes every table has an ``updated_at`` column, and never mislabels
    timestamp polling as native log-based CDC.
    """
    cap = table.cdc_capability
    if cap.enabled:
        if cap.mechanism == "sqlserver_cdc":
            return "native_cdc"
        if cap.mechanism == "sqlserver_change_tracking":
            return "change_tracking"
        if cap.mechanism == "postgres_logical_replication":
            return "logical_replication"
        if cap.mechanism == "mysql_binlog":
            return "binlog_cdc"
        if cap.mechanism == "simulated_trigger_cdc":
            return "simulated_trigger_cdc"

    # Explicit temporal modification column fallback (NOT native CDC)
    if table.timestamp_column and table.primary_keys:
        return "timestamp_incremental"

    # No CDC and no reliable modification timestamp: safe keyset or full reload
    if table.primary_keys:
        return "keyset_full_refresh"
    return "full_reload"


class SchemaDiscoveryService:
    """Runs metadata inspection and enriches tables with selected extraction strategies."""

    def discover(
        self,
        connector: BaseConnector,
        schemas: list[str] | None = None,
    ) -> list[DiscoveredTable]:
        tables = connector.discover_tables(schemas=schemas)
        for tbl in tables:
            tbl.extraction_strategy = select_extraction_strategy(tbl)
        return tables
