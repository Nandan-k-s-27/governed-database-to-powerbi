"""Quarantine storage ensuring invalid records are never silently dropped."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from src.config.settings import TenantPaths
from src.storage.parquet_writer import ParquetWriteResult, ParquetWriter


class QuarantineStore:
    """Stores failed DQ rows in ZSTD Parquet under processed/_quarantine/<table>/."""

    def __init__(self, tenant_paths: TenantPaths, parquet_writer: ParquetWriter | None = None) -> None:
        self.paths = tenant_paths
        self.writer = parquet_writer or ParquetWriter(tenant_id=tenant_paths.tenant_id)

    def write_quarantined(
        self, table_name: str, batch_id: str, invalid_rows: list[dict[str, Any]]
    ) -> ParquetWriteResult | None:
        if not invalid_rows:
            return None
        # Normalize values safely to strings when mixed invalid types exist in a column
        cols = sorted({k for r in invalid_rows for k in r.keys()})
        normalized = [
            {c: (None if r.get(c) is None else str(r.get(c))) for c in cols}
            for r in invalid_rows
        ]
        target = self.paths.quarantine_table_dir(table_name) / f"{batch_id}.parquet"
        return self.writer.write_rows(
            normalized,
            target,
            layer="quarantine",
            table_name=table_name,
            batch_id=batch_id,
            register=True,
        )
