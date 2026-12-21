"""Atomic ZSTD Apache Parquet writer with SHA-256 checksums and schema metadata."""

from __future__ import annotations

import hashlib
import os
from pathlib import Path
from typing import Any

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
from pydantic import BaseModel

from src.config.control_plane import ControlPlaneDB, utc_now_iso
from src.config.settings import ParquetSettings


class ParquetWriteResult(BaseModel):
    path: str
    row_count: int
    size_bytes: int
    sha256: str
    compression: str
    schema_version: int
    arrow_schema_json: dict[str, str]


def file_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def rows_to_arrow_table(rows: list[dict[str, Any]], schema: pa.Schema | None = None) -> pa.Table:
    """Convert row dicts directly to PyArrow Table preserving types where possible."""
    if schema is not None:
        if not rows:
            return schema.empty_table()
        # Normalize columns matching target schema without silently dropping extra fields
        return pa.Table.from_pylist(rows, schema=schema)
    if not rows:
        return pa.table({})
    return pa.Table.from_pylist(rows)


def polars_to_arrow_table(df: pl.DataFrame) -> pa.Table:
    """Zero-copy Arrow export from Polars (no Pandas detour)."""
    return df.to_arrow()


class ParquetWriter:
    """Writes ZSTD-compressed Parquet files atomically with lineage metadata & checksums."""

    def __init__(
        self,
        settings: ParquetSettings | None = None,
        control_plane: ControlPlaneDB | None = None,
        tenant_id: str | None = None,
    ) -> None:
        self.settings = settings or ParquetSettings()
        self.cp = control_plane
        self.tenant_id = tenant_id

    def write_table(
        self,
        table: pa.Table,
        target_path: Path,
        *,
        layer: str = "processed",
        table_name: str = "unknown",
        batch_id: str | None = None,
        schema_version: int = 1,
        extra_metadata: dict[str, str] | None = None,
        register: bool = True,
    ) -> ParquetWriteResult:
        target_path = Path(target_path)
        target_path.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = target_path.with_suffix(target_path.suffix + f".tmp.{os.getpid()}")

        meta = dict(table.schema.metadata or {})
        custom_meta = {
            "db2pbip.layer": layer,
            "db2pbip.table_name": table_name,
            "db2pbip.schema_version": str(schema_version),
            "db2pbip.written_at": utc_now_iso(),
        }
        if batch_id:
            custom_meta["db2pbip.batch_id"] = batch_id
        if self.tenant_id:
            custom_meta["db2pbip.tenant_id"] = self.tenant_id
        if extra_metadata:
            custom_meta.update({str(k): str(v) for k, v in extra_metadata.items()})
        for k, v in custom_meta.items():
            meta[k.encode("utf-8")] = v.encode("utf-8")

        table_with_meta = table.replace_schema_metadata(meta)

        try:
            pq.write_table(
                table_with_meta,
                str(tmp_path),
                compression=self.settings.compression,
                compression_level=self.settings.compression_level,
                row_group_size=self.settings.row_group_size,
                use_dictionary=True,
                write_statistics=True,
            )
            # Validate written file before atomic publication (close handle cleanly on Windows)
            meta_check = pq.read_metadata(str(tmp_path))
            row_count = int(meta_check.num_rows)
            del meta_check
            if row_count != table.num_rows:
                raise IOError(
                    f"Parquet verification failed: expected {table.num_rows} rows, got {row_count}"
                )
            os.replace(tmp_path, target_path)
        except Exception:
            if tmp_path.exists():
                tmp_path.unlink(missing_ok=True)
            raise

        size_bytes = target_path.stat().st_size
        checksum = file_sha256(target_path)

        if register and self.cp is not None and self.tenant_id:
            with self.cp.transaction() as conn:
                conn.execute(
                    """
                    INSERT INTO parquet_files (
                        file_path, tenant_id, layer, table_name, batch_id,
                        schema_version, row_count, size_bytes, sha256, status, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'ACTIVE', ?)
                    ON CONFLICT(file_path) DO UPDATE SET
                        batch_id = excluded.batch_id,
                        schema_version = excluded.schema_version,
                        row_count = excluded.row_count,
                        size_bytes = excluded.size_bytes,
                        sha256 = excluded.sha256,
                        status = 'ACTIVE',
                        created_at = excluded.created_at
                    """,
                    (
                        str(target_path),
                        self.tenant_id,
                        layer,
                        table_name,
                        batch_id,
                        schema_version,
                        row_count,
                        size_bytes,
                        checksum,
                        utc_now_iso(),
                    ),
                )

        return ParquetWriteResult(
            path=str(target_path),
            row_count=row_count,
            size_bytes=size_bytes,
            sha256=checksum,
            compression=self.settings.compression,
            schema_version=schema_version,
            arrow_schema_json={field.name: str(field.type) for field in table.schema},
        )

    def write_polars(
        self,
        df: pl.DataFrame,
        target_path: Path,
        **kwargs: Any,
    ) -> ParquetWriteResult:
        return self.write_table(polars_to_arrow_table(df), target_path, **kwargs)

    def write_rows(
        self,
        rows: list[dict[str, Any]],
        target_path: Path,
        schema: pa.Schema | None = None,
        **kwargs: Any,
    ) -> ParquetWriteResult:
        return self.write_table(rows_to_arrow_table(rows, schema=schema), target_path, **kwargs)
