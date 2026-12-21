"""Deterministic, low-cardinality partition manager (avoids tiny-file explosions)."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from src.config.settings import validate_identifier


class PartitionManager:
    """Only partitions when cardinality is bounded (e.g., year_month on date columns)."""

    @staticmethod
    def should_partition(estimated_rows: int | None, cardinality: int | None = None) -> bool:
        if estimated_rows is not None and estimated_rows < 50_000:
            return False
        if cardinality is not None and cardinality > 500:
            # Refuse partitioning on high-cardinality identifiers (customer_id, order_id, etc.)
            return False
        return True

    @staticmethod
    def derive_year_month_partition(value: Any, column_name: str = "ym") -> str:
        col = validate_identifier(column_name, "partition_column")
        if value is None:
            return f"{col}=unknown"
        if isinstance(value, datetime):
            return f"{col}={value.strftime('%Y-%m')}"
        s = str(value).strip()
        if len(s) >= 7 and s[4] == "-":
            return f"{col}={s[:7]}"
        if len(s) >= 7 and s[4] == "/":
            return f"{col}={s[:4]}-{s[5:7]}"
        return f"{col}=unknown"
