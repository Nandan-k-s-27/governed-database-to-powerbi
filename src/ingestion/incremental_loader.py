"""Timestamp-based incremental fallback loader (explicitly NOT log-based CDC)."""

from __future__ import annotations

import uuid
from typing import Any

from src.connectors.base_connector import BaseConnector, DiscoveredTable


class TimestampIncrementalLoader:
    """Extracts rows with modification_ts >= last_watermark (at-least-once; dedup downstream).

    NOTE: Does NOT capture hard DELETE events and is NOT true log-based CDC.
    """

    def __init__(self, connector: BaseConnector) -> None:
        self.connector = connector

    def fetch_changes_since(
        self,
        table: DiscoveredTable,
        last_watermark: str | None,
        batch_size: int = 5_000,
    ) -> tuple[list[dict[str, Any]], str | None, str]:
        if not table.timestamp_column:
            raise ValueError(
                f"Table '{table.table_name}' has no reliable modification timestamp column."
            )
        ts_col = table.timestamp_column
        q_ts = ts_col.replace('"', '""')
        filter_sql = f'"{q_ts}" >= :_wm' if last_watermark is not None else None
        filter_params = {"_wm": last_watermark} if last_watermark is not None else None
        cols = [c.name for c in table.columns]
        all_rows: list[dict[str, Any]] = []
        max_wm = last_watermark

        for chunk in self.connector.iter_table_batches(
            table.schema_name,
            table.table_name,
            cols,
            batch_size=batch_size,
            order_by_columns=[ts_col] + [k for k in table.primary_keys if k != ts_col],
            filter_sql=filter_sql,
            filter_params=filter_params,
        ):
            for r in chunk:
                all_rows.append(r)
                val = r.get(ts_col)
                if val is not None:
                    s_val = str(val)
                    if max_wm is None or s_val > max_wm:
                        max_wm = s_val

        batch_id = f"ts_inc_{table.table_name}_{uuid.uuid4().hex[:10]}"
        return all_rows, max_wm, batch_id
