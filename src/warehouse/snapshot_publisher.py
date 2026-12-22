"""Atomic versioned snapshot publisher for the analytical star-schema warehouse."""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import uuid
from pathlib import Path
from typing import Any

import polars as pl
from pydantic import BaseModel, Field

from src.config.control_plane import ControlPlaneDB, utc_now_iso
from src.config.locking import file_lock, restore_orphaned_backup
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

    def current_table_dir(self, table_name: str) -> Path:
        """Stable analytics directory updated atomically on each publish for external readers (PBIP)."""
        return self.paths.analytics_table_dir(table_name) / "current"

    def _stage_current_dir(self, table_name: str, source_ver_dir: Path) -> Path:
        tbl_root = self.paths.analytics_table_dir(table_name)
        tbl_root.mkdir(parents=True, exist_ok=True)
        staging = tbl_root / f".current.staging.{uuid.uuid4().hex[:8]}"
        staging.mkdir(parents=True, exist_ok=True)
        try:
            if source_ver_dir.exists():
                for src in sorted(source_ver_dir.glob("*.parquet")):
                    if ".tmp." in src.name:
                        continue
                    dst = staging / src.name
                    try:
                        os.link(src, dst)
                    except OSError:
                        shutil.copy2(src, dst)
        except Exception:
            shutil.rmtree(staging, ignore_errors=True)
            raise
        return staging

    def _atomic_swap_current_dir(self, table_name: str, source_ver_dir: Path) -> Path:
        """Atomically replace analytics/<table>/current/ with hardlinked/copied files from source_ver_dir."""
        cur_dir = self.current_table_dir(table_name)
        staging = self._stage_current_dir(table_name, source_ver_dir)
        backup = cur_dir.parent / f".current.backup.{uuid.uuid4().hex[:8]}"
        try:
            if cur_dir.exists():
                os.replace(cur_dir, backup)
            os.replace(staging, cur_dir)
            if backup.exists():
                shutil.rmtree(backup, ignore_errors=True)
        except Exception:
            if staging.exists():
                shutil.rmtree(staging, ignore_errors=True)
            if backup.exists() and not cur_dir.exists():
                os.replace(backup, cur_dir)
            raise
        return cur_dir

    def ensure_current_dirs(self) -> dict[str, str]:
        """Return stable current/ dirs for every published table, migrating legacy tenants lazily."""
        snap = self.current_pointer()
        if snap is None:
            return {}
        stable_paths: dict[str, str] = {}
        for tbl_name, ver_dir_str in snap.tables.items():
            cur_dir = self.current_table_dir(tbl_name)
            restore_orphaned_backup(cur_dir, ".current.backup.*")
            if not cur_dir.exists():
                self._atomic_swap_current_dir(tbl_name, Path(ver_dir_str))
            stable_paths[tbl_name] = str(cur_dir)
        return stable_paths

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
        with file_lock(self.paths.lock_file):
            return self._publish_version_locked(
                updated_tables,
                scd2_changes=scd2_changes,
                ri_valid=ri_valid,
                notes=notes,
                force_full_rebuild=force_full_rebuild,
            )

    def _publish_version_locked(
        self,
        updated_tables: dict[str, pl.DataFrame],
        *,
        scd2_changes: int = 0,
        ri_valid: bool = True,
        notes: str = "",
        force_full_rebuild: bool = False,
    ) -> PublishedWarehouseSnapshot:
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
        updated_ver_dirs: dict[str, Path] = {}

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
            updated_ver_dirs[tbl_name] = ver_dir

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

        # Stage and swap stable analytics/<table>/current/ dirs atomically, rolling back on any failure
        # before swapping _current.json so PBIP readers never see a newer partial publish.
        staged_current: list[tuple[str, Path, Path, Path]] = []
        swapped: list[tuple[Path, Path]] = []
        try:
            for tbl_name, ver_dir in updated_ver_dirs.items():
                cur_dir = self.current_table_dir(tbl_name)
                staging = self._stage_current_dir(tbl_name, ver_dir)
                backup = cur_dir.parent / f".current.backup.{uuid.uuid4().hex[:8]}"
                staged_current.append((tbl_name, cur_dir, staging, backup))
            for _, cur_dir, staging, backup in staged_current:
                if cur_dir.exists():
                    os.replace(cur_dir, backup)
                os.replace(staging, cur_dir)
                swapped.append((cur_dir, backup))

            # Atomic pointer swap ensures downstream readers never see partial star-schema updates
            self.manifests.write_pointer(self.paths.analytics_current_pointer, snap.model_dump())
        except Exception:
            for cur_dir, backup in reversed(swapped):
                shutil.rmtree(cur_dir, ignore_errors=True)
                if backup.exists():
                    os.replace(backup, cur_dir)
            for _, _, staging, _ in staged_current:
                if staging.exists():
                    shutil.rmtree(staging, ignore_errors=True)
            raise
        else:
            for _, backup in swapped:
                if backup.exists():
                    shutil.rmtree(backup, ignore_errors=True)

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
