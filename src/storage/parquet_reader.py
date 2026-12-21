"""Safe Parquet reader supporting column projection, checksum verification, and Arrow/Polars."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq

from .parquet_writer import file_sha256


class ParquetReader:
    """Reads Parquet files/directories with projection pushdown and zero Pandas conversion."""

    def read_file_arrow(
        self, path: Path, columns: list[str] | None = None, verify_sha256: str | None = None
    ) -> pa.Table:
        path = Path(path)
        if verify_sha256:
            actual = file_sha256(path)
            if actual != verify_sha256:
                raise ValueError(
                    f"Checksum mismatch for {path}: expected {verify_sha256}, got {actual}"
                )
        return pq.read_table(str(path), columns=columns)

    def read_file_polars(
        self, path: Path, columns: list[str] | None = None, verify_sha256: str | None = None
    ) -> pl.DataFrame:
        return pl.from_arrow(
            self.read_file_arrow(path, columns=columns, verify_sha256=verify_sha256)
        )

    def read_directory_arrow(
        self, directory: Path, columns: list[str] | None = None
    ) -> pa.Table:
        directory = Path(directory)
        files = sorted(p for p in directory.rglob("*.parquet") if ".tmp." not in p.name)
        if not files:
            return pa.table({})
        tables = [pq.read_table(str(f), columns=columns) for f in files]
        if len(tables) == 1:
            return tables[0]
        return pa.concat_tables(tables, promote_options="permissive")

    def read_directory_polars(
        self, directory: Path, columns: list[str] | None = None
    ) -> pl.DataFrame:
        table = self.read_directory_arrow(directory, columns=columns)
        if table.num_columns == 0:
            return pl.DataFrame()
        return pl.from_arrow(table)

    def read_metadata(self, path: Path) -> dict[str, Any]:
        pf = pq.ParquetFile(str(path))
        kv = {
            k.decode("utf-8"): v.decode("utf-8")
            for k, v in (pf.schema_arrow.metadata or {}).items()
            if k.startswith(b"db2pbip.")
        }
        row_groups = [pf.metadata.row_group(i) for i in range(pf.metadata.num_row_groups)]
        compressed = sum(
            rg.column(j).total_compressed_size
            for rg in row_groups
            for j in range(rg.num_columns)
        )
        uncompressed = sum(
            rg.column(j).total_uncompressed_size
            for rg in row_groups
            for j in range(rg.num_columns)
        )
        return {
            "num_rows": pf.metadata.num_rows,
            "num_row_groups": pf.metadata.num_row_groups,
            "compressed_bytes": compressed,
            "uncompressed_bytes": uncompressed,
            "compression_ratio": round(uncompressed / compressed, 2) if compressed > 0 else 1.0,
            "custom_metadata": kv,
        }
