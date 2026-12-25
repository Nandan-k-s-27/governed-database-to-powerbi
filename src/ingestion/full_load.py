"""Bounded-memory initial full-load engine writing ZSTD Parquet raw snapshots."""

from __future__ import annotations

import inspect
import uuid
from typing import Any

from pydantic import BaseModel, Field

from src.batch.batch_manager import BatchManager
from src.config.control_plane import ControlPlaneDB, utc_now_iso
from src.config.settings import BatchSettings, TenantPaths
from src.connectors.base_connector import BaseConnector, DiscoveredTable
from src.connectors.sqlalchemy_connector import SQLAlchemyBaseConnector
from src.metadata.metadata_registry import MetadataRegistry
from src.quality.quarantine import QuarantineStore
from src.quality.reconciliation import Reconciler
from src.storage.manifests import BatchManifest, ManifestFileEntry, ManifestStore
from src.storage.parquet_writer import (
    ParquetWriter,
    coerce_rows_to_arrow_types,
    sql_type_to_arrow,
)
from .extraction_planner import ExtractionPlanner
from .snapshot_manager import SnapshotManager


class TableLoadResult(BaseModel):
    table_id: str
    table_name: str
    batch_id: str
    manifest_id: str
    row_count: int
    source_row_count: int | None = None
    quarantined_count: int = 0
    chunk_count: int
    files: list[str] = Field(default_factory=list)
    snapshot_position: str | None = None
    strategy: str


def _call_position_supplier(supplier: Any, snap_conn: Any) -> str | None:
    try:
        sig = inspect.signature(supplier)
    except (TypeError, ValueError):
        return supplier()
    if "conn" in sig.parameters or any(
        p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
    ):
        return supplier(conn=snap_conn)
    return supplier()


class FullLoadEngine:
    """Extracts source tables in controlled, keyset-paginated batches into RAW Parquet."""

    def __init__(
        self,
        *,
        connector: BaseConnector,
        tenant_paths: TenantPaths,
        control_plane: ControlPlaneDB,
        registry: MetadataRegistry,
        batch_settings: BatchSettings | None = None,
        parquet_writer: ParquetWriter | None = None,
    ) -> None:
        self.connector = connector
        self.paths = tenant_paths
        self.cp = control_plane
        self.registry = registry
        self.batch_settings = batch_settings or BatchSettings()
        self.writer = parquet_writer or ParquetWriter(
            control_plane=control_plane, tenant_id=tenant_paths.tenant_id
        )
        self.batch_manager = BatchManager(control_plane, tenant_paths.tenant_id)
        self.manifests = ManifestStore(tenant_paths.raw_manifests)
        self.quarantine = QuarantineStore(tenant_paths, parquet_writer=self.writer)
        self.planner = ExtractionPlanner()
        self.snapshot_mgr = SnapshotManager(connector)

    def load_all(
        self,
        tables: list[DiscoveredTable],
        *,
        batch_size: int | None = None,
        position_supplier: Any | None = None,
    ) -> list[TableLoadResult]:
        ordered = self.planner.plan_flat(tables)
        results: list[TableLoadResult] = []
        bs = min(batch_size or self.batch_settings.default_batch_size, self.batch_settings.max_batch_size)

        with self.snapshot_mgr.open_consistent_snapshot() as snap_conn:
            # Capture source log/watermark position inside the snapshot boundary if supplied
            snapshot_pos = (
                _call_position_supplier(position_supplier, snap_conn)
                if callable(position_supplier)
                else None
            )
            for table in ordered:
                res = self._load_single_table(
                    table,
                    batch_size=bs,
                    snap_conn=snap_conn,
                    snapshot_position=snapshot_pos,
                )
                results.append(res)
        return results

    def load_table(
        self,
        table: DiscoveredTable,
        *,
        batch_size: int | None = None,
        snapshot_position: str | None = None,
    ) -> TableLoadResult:
        bs = min(batch_size or self.batch_settings.default_batch_size, self.batch_settings.max_batch_size)
        with self.snapshot_mgr.open_consistent_snapshot() as snap_conn:
            return self._load_single_table(
                table, batch_size=bs, snap_conn=snap_conn, snapshot_position=snapshot_position
            )

    def _load_single_table(
        self,
        table: DiscoveredTable,
        *,
        batch_size: int,
        snap_conn: Any,
        snapshot_position: str | None,
    ) -> TableLoadResult:
        conn_id = self.connector.config.connection_id
        table_id = f"{conn_id}::{table.table_id}"
        batch_id = f"full_{table.table_name}_{uuid.uuid4().hex[:10]}"
        self.batch_manager.start_batch(
            connection_id=conn_id,
            table_id=table_id,
            dataset_id=table.table_name,
            mode="FULL_LOAD",
            start_position=snapshot_position,
            batch_id=batch_id,
        )

        cols = [c.name for c in table.columns]
        order_cols = table.primary_keys if table.primary_keys else None
        out_dir = self.paths.raw_snapshot_dir(table.table_name) / batch_id
        out_dir.mkdir(parents=True, exist_ok=True)

        entries: list[ManifestFileEntry] = []
        total_rows = 0
        total_quarantined = 0
        total_bytes = 0
        chunk_idx = 0
        type_map = {
            c.name: dt
            for c in table.columns
            if (dt := sql_type_to_arrow(c.data_type)) is not None
        }

        try:
            if isinstance(self.connector, SQLAlchemyBaseConnector):
                it = self.connector.iter_table_batches(
                    table.schema_name,
                    table.table_name,
                    cols,
                    batch_size=batch_size,
                    order_by_columns=order_cols,
                    conn=snap_conn,
                )
            else:
                it = self.connector.iter_table_batches(
                    table.schema_name,
                    table.table_name,
                    cols,
                    batch_size=batch_size,
                    order_by_columns=order_cols,
                )

            for rows in it:
                chunk_idx += 1
                valid_chunk, bad_chunk = coerce_rows_to_arrow_types(rows, type_map)
                if bad_chunk:
                    keys = set(table.primary_keys)
                    redacted = [
                        {
                            k: v if k.startswith("_dq_") or v is None or (k in keys and isinstance(v, int))
                            else "[REDACTED]"
                            for k, v in bad.items()
                        }
                        for bad in bad_chunk
                    ]
                    self.quarantine.write_quarantined(
                        table.table_name, f"{batch_id}_c{chunk_idx:05d}", redacted
                    )
                    total_quarantined += len(bad_chunk)
                if not valid_chunk:
                    continue
                part_path = out_dir / f"part-{chunk_idx:05d}.parquet"
                w_res = self.writer.write_rows(
                    valid_chunk,
                    part_path,
                    column_types=type_map or None,
                    layer="raw_snapshot",
                    table_name=table.table_name,
                    batch_id=batch_id,
                    extra_metadata={"source_table_id": table_id},
                )
                entries.append(
                    ManifestFileEntry(
                        path=w_res.path,
                        row_count=w_res.row_count,
                        size_bytes=w_res.size_bytes,
                        sha256=w_res.sha256,
                    )
                )
                total_rows += w_res.row_count
                total_bytes += w_res.size_bytes

            source_count: int | None = None
            if isinstance(self.connector, SQLAlchemyBaseConnector):
                source_count = self.connector.count_table_rows(
                    table.schema_name, table.table_name, conn=snap_conn
                )
                rec = Reconciler.reconcile_snapshot(source_count, total_rows, total_quarantined)
                if not rec.balanced:
                    raise RuntimeError(rec.message)

            # Write manifest even for empty tables to prove snapshot completed cleanly
            manifest_id = f"manifest_{batch_id}"
            manifest = BatchManifest(
                manifest_id=manifest_id,
                tenant_id=self.paths.tenant_id,
                layer="raw_snapshot",
                table_name=table.table_name,
                batch_id=batch_id,
                files=entries,
                total_rows=total_rows,
                total_bytes=total_bytes,
                status="COMMITTED",
                metadata={
                    "table_id": table_id,
                    "extraction_strategy": table.extraction_strategy,
                    "snapshot_position": snapshot_position,
                    "primary_keys": table.primary_keys,
                    "columns": cols,
                    "source_row_count": source_count,
                    "quarantined_count": total_quarantined,
                },
            )
            m_path = self.manifests.write(manifest)

            self.batch_manager.commit_batch(
                batch_id,
                end_position=snapshot_position,
                record_count=total_rows,
                insert_count=total_rows,
                manifest_path=str(m_path),
            )
            self.registry.mark_extracted(table_id)

            return TableLoadResult(
                table_id=table_id,
                table_name=table.table_name,
                batch_id=batch_id,
                manifest_id=manifest_id,
                row_count=total_rows,
                source_row_count=source_count,
                quarantined_count=total_quarantined,
                chunk_count=chunk_idx,
                files=[e.path for e in entries],
                snapshot_position=snapshot_position,
                strategy=table.extraction_strategy,
            )
        except Exception as exc:
            self.batch_manager.fail_batch(batch_id, f"{type(exc).__name__}: {exc}")
            raise
