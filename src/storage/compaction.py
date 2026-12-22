"""Small-file Parquet compaction & retention cleanup."""

from __future__ import annotations

import os
import shutil
import time
import uuid
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from pydantic import BaseModel

from src.config.control_plane import ControlPlaneDB, utc_now_iso
from src.config.locking import file_lock, restore_orphaned_backup
from src.config.settings import ParquetSettings
from .parquet_writer import ParquetWriter


def restore_compaction_backup(directory: Path) -> bool:
    """Restore a leaf directory if a crash interrupted a compaction swap."""
    directory = Path(directory)
    return restore_orphaned_backup(directory, f".{directory.name}.backup.*")


class CompactionResult(BaseModel):
    table_name: str
    layer: str
    files_before: int
    files_after: int
    bytes_before: int
    bytes_after: int
    compacted: bool
    removed_files: list[str] = []


class ParquetCompactor:
    """Compacts small Parquet files atomically without corrupting active readers."""

    def __init__(
        self,
        settings: ParquetSettings | None = None,
        control_plane: ControlPlaneDB | None = None,
        tenant_id: str | None = None,
    ) -> None:
        self.settings = settings or ParquetSettings()
        self.cp = control_plane
        self.tenant_id = tenant_id
        self.writer = ParquetWriter(self.settings, control_plane=control_plane, tenant_id=tenant_id)

    def compact_directory(
        self,
        directory: Path,
        *,
        layer: str,
        table_name: str,
        force: bool = False,
        schema_version: int = 1,
    ) -> CompactionResult:
        directory = Path(directory).resolve()
        # Keep lock file OUTSIDE the swapped directory so os.replace works on Windows.
        lock_path = directory.parent / f".{directory.name}.compact.lock"
        if not directory.parent.exists():
            return CompactionResult(
                table_name=table_name, layer=layer, files_before=0, files_after=0,
                bytes_before=0, bytes_after=0, compacted=False,
            )

        with file_lock(lock_path):
            restore_compaction_backup(directory)
            if not directory.exists():
                return CompactionResult(
                    table_name=table_name, layer=layer, files_before=0, files_after=0,
                    bytes_before=0, bytes_after=0, compacted=False,
                )
            if any(p.is_dir() and ".tmp." not in p.name for p in directory.iterdir()):
                raise ValueError(
                    f"compact_directory requires a leaf directory ('{directory}'); "
                    "use compact_recursive for partitioned trees."
                )

            # Compact per leaf directory so partitions stay isolated
            all_files = sorted(p for p in directory.glob("*.parquet") if ".tmp." not in p.name)
            threshold_bytes = int(self.settings.small_file_threshold_mb * 1024 * 1024)
            small_files = [p for p in all_files if p.stat().st_size < threshold_bytes]

            if not force and len(small_files) < self.settings.compaction_min_files:
                total_b = sum(p.stat().st_size for p in all_files)
                return CompactionResult(
                    table_name=table_name, layer=layer,
                    files_before=len(all_files), files_after=len(all_files),
                    bytes_before=total_b, bytes_after=total_b, compacted=False,
                )

            targets = all_files if force else small_files
            target_set = {p.resolve() for p in targets}
            non_targets = [p for p in all_files if p.resolve() not in target_set]
            other_files = [
                p for p in directory.iterdir()
                if p.is_file() and p.suffix != ".parquet" and ".tmp." not in p.name
            ]
            bytes_before = sum(p.stat().st_size for p in targets)
            tables = [pq.read_table(str(p)) for p in targets]
            expected_rows = sum(int(t.num_rows) for t in tables)
            combined = pa.concat_tables(tables, promote_options="permissive") if len(tables) > 1 else tables[0]

            compacted_name = f"part-compacted-{uuid.uuid4().hex[:12]}.parquet"
            final_compacted_path = directory / compacted_name
            staging = directory.parent / f".{directory.name}.staging.{uuid.uuid4().hex[:8]}"
            backup = directory.parent / f".{directory.name}.backup.{uuid.uuid4().hex[:8]}"
            staging.mkdir(parents=True, exist_ok=True)
            swapped = False
            try:
                staged_compacted = staging / compacted_name
                res = self.writer.write_table(
                    combined,
                    staged_compacted,
                    layer=layer,
                    table_name=table_name,
                    batch_id=f"compact_{uuid.uuid4().hex[:8]}",
                    schema_version=schema_version,
                    register=False,
                )
                if res.row_count != expected_rows:
                    raise IOError(
                        f"Compaction verification failed for '{table_name}': "
                        f"expected {expected_rows} rows, got {res.row_count}"
                    )
                for keep_file in non_targets + other_files:
                    dst = staging / keep_file.name
                    try:
                        os.link(keep_file, dst)
                    except OSError:
                        shutil.copy2(keep_file, dst)

                # Atomic directory swap prevents readers from ever seeing old + compacted rows together.
                os.replace(directory, backup)
                swapped = True
                os.replace(staging, directory)
                shutil.rmtree(backup, ignore_errors=True)
            except Exception:
                if staging.exists():
                    shutil.rmtree(staging, ignore_errors=True)
                if swapped and backup.exists() and not directory.exists():
                    os.replace(backup, directory)
                raise

            removed = [str(p) for p in targets]
            remaining_after = len(non_targets) + 1
            if self.cp is not None and self.tenant_id:
                now = utc_now_iso()
                with self.cp.transaction() as conn:
                    for old_p in removed:
                        conn.execute(
                            "UPDATE parquet_files SET status = 'COMPACTED' WHERE file_path = ?",
                            (old_p,),
                        )
                    conn.execute(
                        """
                        INSERT INTO parquet_files (
                            file_path, tenant_id, layer, table_name, batch_id,
                            schema_version, row_count, size_bytes, sha256, status, created_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'ACTIVE', ?)
                        ON CONFLICT(file_path) DO UPDATE SET
                            schema_version = excluded.schema_version,
                            row_count = excluded.row_count,
                            size_bytes = excluded.size_bytes,
                            sha256 = excluded.sha256,
                            status = 'ACTIVE',
                            created_at = excluded.created_at
                        """,
                        (
                            str(final_compacted_path),
                            self.tenant_id,
                            layer,
                            table_name,
                            f"compact_{uuid.uuid4().hex[:8]}",
                            schema_version,
                            res.row_count,
                            res.size_bytes,
                            res.sha256,
                            now,
                        ),
                    )
                    conn.execute(
                        """
                        INSERT INTO storage_compaction_runs (
                            run_id, tenant_id, layer, table_name,
                            files_before, files_after, bytes_before, bytes_after, created_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            f"cmp_{uuid.uuid4().hex[:12]}",
                            self.tenant_id,
                            layer,
                            table_name,
                            len(targets),
                            1,
                            bytes_before,
                            res.size_bytes,
                            now,
                        ),
                    )

            return CompactionResult(
                table_name=table_name,
                layer=layer,
                files_before=len(all_files),
                files_after=remaining_after,
                bytes_before=bytes_before,
                bytes_after=res.size_bytes,
                compacted=True,
                removed_files=removed,
            )

    def compact_recursive(
        self,
        root_dir: Path,
        *,
        layer: str,
        table_name: str,
        force: bool = False,
        schema_version: int = 1,
    ) -> list[CompactionResult]:
        """Compact each partition leaf directory independently without mixing partitions."""
        root_dir = Path(root_dir)
        if not root_dir.exists():
            return []
        leaf_dirs = sorted({p.parent for p in root_dir.rglob("*.parquet") if ".tmp." not in p.name})
        return [
            self.compact_directory(
                d, layer=layer, table_name=table_name, force=force, schema_version=schema_version
            )
            for d in leaf_dirs
        ]

    def apply_retention(self, directory: Path, max_age_days: int) -> int:
        """Delete parquet files strictly older than max_age_days (raw CDC retention policy)."""
        directory = Path(directory)
        if not directory.exists():
            return 0
        cutoff = time.time() - (max_age_days * 86400)
        removed = 0
        for p in directory.rglob("*.parquet"):
            if p.stat().st_mtime < cutoff:
                p.unlink(missing_ok=True)
                removed += 1
        return removed
