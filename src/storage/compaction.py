"""Small-file Parquet compaction & retention cleanup."""

from __future__ import annotations

import time
import uuid
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from pydantic import BaseModel

from src.config.control_plane import ControlPlaneDB, utc_now_iso
from src.config.settings import ParquetSettings
from .parquet_writer import ParquetWriter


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
        directory = Path(directory)
        if not directory.exists():
            return CompactionResult(
                table_name=table_name, layer=layer, files_before=0, files_after=0,
                bytes_before=0, bytes_after=0, compacted=False,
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
        bytes_before = sum(p.stat().st_size for p in targets)
        tables = [pq.read_table(str(p)) for p in targets]
        combined = pa.concat_tables(tables, promote_options="permissive") if len(tables) > 1 else tables[0]

        compacted_name = f"part-compacted-{uuid.uuid4().hex[:12]}.parquet"
        compacted_path = directory / compacted_name
        res = self.writer.write_table(
            combined,
            compacted_path,
            layer=layer,
            table_name=table_name,
            batch_id=f"compact_{uuid.uuid4().hex[:8]}",
            schema_version=schema_version,
        )

        # Remove old files only AFTER new compacted file is atomically published and verified
        removed: list[str] = []
        for old_file in targets:
            if old_file.resolve() != compacted_path.resolve():
                old_file.unlink(missing_ok=True)
                removed.append(str(old_file))

        remaining_after = len(all_files) - len(removed) + 1
        if self.cp is not None and self.tenant_id:
            with self.cp.transaction() as conn:
                for old_p in removed:
                    conn.execute(
                        "UPDATE parquet_files SET status = 'COMPACTED' WHERE file_path = ?",
                        (old_p,),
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
                        utc_now_iso(),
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
