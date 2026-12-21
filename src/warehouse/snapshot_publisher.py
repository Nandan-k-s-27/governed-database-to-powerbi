"""Atomic versioned snapshot publisher for the analytical star-schema warehouse."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

import polars as pl
from pydantic import BaseModel, Field

from src.config.control_plane import ControlPlaneDB, utc_now_iso
from src.config.settings import TenantPaths
from src.storage.manifests import ManifestStore
from src.storage.parquet_reader import ParquetReader
from src.storage.parquet_writer import ParquetWriter


class ReferentialIntegrityError(RuntimeError):
    """Raised when warehouse referential integrity checks fail and publication is blocked."""


class PublishedWarehouseSnapshot(BaseModel):
    version: int
    tenant_id: str
    tables: dict[str, str] = Field(default_factory=dict)  # table_name -> parquet dir path
    row_counts: dict[str, int] = Field(default_factory=dict)
    checksum: str
    scd2_changes: int = 0
    ri_valid: bool = True
    published_at: str = Field(default_factory=utc_now_iso)


class WarehouseSnapshotPublisher:
    """Publishes versioned analytics/<table>/v<N>/ snapshots and atomically swaps _current.json."""

    def __init__(
        self,
        tenant_paths: TenantPaths,
        control_plane: ControlPlaneDB,
        parquet_writer: ParquetWriter | None = None,
        parquet_reader: ParquetReader | None = None,
    ) -> None:
        self.paths = tenant_paths
        self.cp = control_plane
        self.writer = parquet_writer or ParquetWriter(
            control_plane=control_plane, tenant_id=tenant_paths.tenant_id
        )
        self.reader = parquet_reader or ParquetReader()
        self.manifests = ManifestStore(tenant_paths.raw_manifests)

    def current_pointer(self) -> PublishedWarehouseSnapshot | None:
        data = self.manifests.read_pointer(self.paths.analytics_current_pointer)
        return PublishedWarehouseSnapshot.model_validate(data) if data else None

    def next_version(self) -> int:
        cur = self.current_pointer()
        ptr_next = (cur.version + 1) if cur else 1
        with self.cp.read() as conn:
            row = conn.execute(
                "SELECT COALESCE(MAX(version), 0) AS max_ver FROM warehouse_versions WHERE tenant_id = ?",
                (self.paths.tenant_id,),
            ).fetchone()
        db_next = (int(row["max_ver"]) + 1) if row else 1
        return max(ptr_next, db_next)

    def load_current_table(self, table_name: str) -> pl.DataFrame:
        cur = self.current_pointer()
        if cur is None or table_name not in cur.tables:
            return pl.DataFrame()
        t_dir = Path(cur.tables[table_name])
        if not t_dir.exists():
            return pl.DataFrame()
        return self.reader.read_directory_polars(t_dir)

    def publish_version(
        self,
        updated_tables: dict[str, pl.DataFrame],
        *,
        scd2_changes: int = 0,
        ri_valid: bool = True,
        notes: str = "",
        force_full_rebuild: bool = False,
    ) -> PublishedWarehouseSnapshot:
        """Write only updated tables to new v<N> dirs; reuse unchanged table pointers!"""
        prev = None if force_full_rebuild else self.current_pointer()
        version = self.next_version()

        if not ri_valid:
            published_at = utc_now_iso()
            rej_checksum = hashlib.sha256(f"REJECTED_RI:{version}:{notes}".encode("utf-8")).hexdigest()
            with self.cp.transaction() as conn:
                conn.execute(
                    """
                    INSERT INTO warehouse_versions (
                        version, tenant_id, status, tables_json, scd2_changes,
                        ri_valid, checksum, notes, published_at
                    ) VALUES (?, ?, 'REJECTED_RI', '{}', 0, 0, ?, ?, ?)
                    """,
                    (version, self.paths.tenant_id, rej_checksum, notes, published_at),
                )
            raise ReferentialIntegrityError(
                f"Referential integrity failed for warehouse snapshot v{version}; "
                f"pointer swap blocked: {notes or 'RI violation'}"
            )

        table_paths: dict[str, str] = dict(prev.tables) if prev else {}
        row_counts: dict[str, int] = dict(prev.row_counts) if prev else {}
        checksum_inputs: list[str] = []

        for tbl_name, df in sorted(updated_tables.items()):
            ver_dir = self.paths.analytics_table_dir(tbl_name) / f"v{version}"
            ver_dir.mkdir(parents=True, exist_ok=True)
            if not df.is_empty():
                w_res = self.writer.write_polars(
                    df,
                    ver_dir / "part-00000.parquet",
                    layer="analytics",
                    table_name=tbl_name,
                    batch_id=f"wh_v{version}",
                    schema_version=version,
                )
                checksum_inputs.append(f"{tbl_name}:{w_res.sha256}")
            else:
                checksum_inputs.append(f"{tbl_name}:EMPTY")
            table_paths[tbl_name] = str(ver_dir)
            row_counts[tbl_name] = df.height

        combined_checksum = hashlib.sha256(
            "|".join(sorted(checksum_inputs)).encode("utf-8")
        ).hexdigest()

        snap = PublishedWarehouseSnapshot(
            version=version,
            tenant_id=self.paths.tenant_id,
            tables=table_paths,
            row_counts=row_counts,
            checksum=combined_checksum,
            scd2_changes=scd2_changes,
            ri_valid=ri_valid,
        )

        # Atomic pointer swap ensures downstream readers never see partial star-schema updates
        self.manifests.write_pointer(self.paths.analytics_current_pointer, snap.model_dump())

        with self.cp.transaction() as conn:
            conn.execute(
                """
                INSERT INTO warehouse_versions (
                    version, tenant_id, status, tables_json, scd2_changes,
                    ri_valid, checksum, notes, published_at
                ) VALUES (?, ?, 'PUBLISHED', ?, ?, ?, ?, ?, ?)
                """,
                (
                    snap.version,
                    snap.tenant_id,
                    json.dumps(snap.tables, sort_keys=True),
                    snap.scd2_changes,
                    int(snap.ri_valid),
                    snap.checksum,
                    notes,
                    snap.published_at,
                ),
            )
        return snap
