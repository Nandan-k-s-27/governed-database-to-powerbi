"""CDC event processor: raw encrypted landing, deduplication, ordering, durable checkpoints."""

from __future__ import annotations

import json
import uuid
from typing import Any

from pydantic import BaseModel, Field

from src.batch.batch_manager import BatchManager
from src.config.control_plane import ControlPlaneDB, utc_now_iso
from src.config.secrets import LocalEncryptedSecretsManager
from src.config.settings import TenantPaths
from src.connectors.base_connector import DiscoveredTable
from src.storage.manifests import BatchManifest, ManifestFileEntry, ManifestStore
from src.storage.parquet_writer import ParquetWriter
from .base_cdc import BaseCDCConnector, CDCEvent, CheckpointGapError, SourceLogExpiredError
from .checkpoint_manager import CheckpointManager
from .event_deduplicator import EventDeduplicator


class CDCProcessResult(BaseModel):
    table_id: str
    table_name: str
    batch_id: str
    received_count: int = 0
    unique_count: int = 0
    duplicate_count: int = 0
    insert_count: int = 0
    update_count: int = 0
    delete_count: int = 0
    start_position: str | None = None
    end_position: str | None = None
    raw_parquet_path: str | None = None
    manifest_path: str | None = None
    events: list[CDCEvent] = Field(default_factory=list)
    has_more: bool = False
    resnapshot_required: bool = False


class CDCEventProcessor:
    """Pulls, deduplicates, encrypts/persists RAW CDC events, and commits offsets safely."""

    def __init__(
        self,
        *,
        cdc_connector: BaseCDCConnector,
        tenant_paths: TenantPaths,
        control_plane: ControlPlaneDB,
        secrets_manager: LocalEncryptedSecretsManager | None = None,
        parquet_writer: ParquetWriter | None = None,
        encrypt_raw_cdc: bool = True,
    ) -> None:
        self.cdc = cdc_connector
        self.paths = tenant_paths
        self.cp = control_plane
        self.secrets = secrets_manager
        self.encrypt_raw_cdc = encrypt_raw_cdc
        self.writer = parquet_writer or ParquetWriter(
            control_plane=control_plane, tenant_id=tenant_paths.tenant_id
        )
        self.checkpoints = CheckpointManager(control_plane, tenant_paths.tenant_id)
        self.dedup = EventDeduplicator(control_plane, tenant_paths.tenant_id)
        self.batch_manager = BatchManager(control_plane, tenant_paths.tenant_id)
        self.manifests = ManifestStore(tenant_paths.raw_manifests)

    def poll_and_land(
        self,
        table: DiscoveredTable,
        connection_id: str,
        *,
        batch_size: int = 5_000,
        schema_version: int = 1,
        commit_checkpoint: bool = True,
        override_events: list[CDCEvent] | None = None,
        override_end_position: str | None = None,
        override_from_position: str | None = None,
    ) -> CDCProcessResult:
        """Fetch incremental changes, land raw Parquet (encrypted payloads), dedup & order.

        If downstream governance/DQ/merge must succeed before advancing the offset,
        call with ``commit_checkpoint=False`` and call ``finalize_batch(...)`` after
        downstream publication succeeds.
        """
        table_id = f"{connection_id}::{table.table_id}"
        cp = self.checkpoints.get(self.cdc.connector_id, table_id)
        from_pos = (
            override_from_position
            if override_from_position is not None
            else (cp.last_committed_position if cp else None)
        )
        batch_id = f"cdc_{table.table_name}_{uuid.uuid4().hex[:10]}"

        has_more = False
        try:
            if override_events is not None:
                raw_events = list(override_events)
                end_pos = override_end_position or (raw_events[-1].source_position if raw_events else from_pos)
            else:
                fetch = self.cdc.extract_changes(table, from_pos, batch_size=batch_size)
                raw_events = fetch.events
                end_pos = fetch.end_position
                has_more = fetch.has_more
        except SourceLogExpiredError:
            if cp is not None:
                self.checkpoints.set_status(self.cdc.connector_id, table_id, "RESNAPSHOT_REQUIRED")
            return CDCProcessResult(
                table_id=table_id,
                table_name=table.table_name,
                batch_id=batch_id,
                start_position=from_pos,
                end_position=from_pos,
                resnapshot_required=True,
            )

        self.batch_manager.start_batch(
            connection_id=connection_id,
            table_id=table_id,
            dataset_id=table.table_name,
            mode="CDC_INCREMENTAL",
            start_position=from_pos,
            batch_id=batch_id,
        )

        # Deterministic ordering preserves transaction sequence even for out-of-order inputs
        ordered_events = sorted(
            raw_events,
            key=lambda e: (
                self.cdc.position_sort_key(e.source_position),
                e.sequence_number,
                e.event_timestamp,
                0 if e.operation == "DELETE" else 1,
            ),
        )
        unique_events, dup_count = self.dedup.filter_new(ordered_events)

        ins_cnt = sum(1 for e in unique_events if e.operation == "INSERT")
        upd_cnt = sum(1 for e in unique_events if e.operation == "UPDATE")
        del_cnt = sum(1 for e in unique_events if e.operation == "DELETE")

        raw_path_str: str | None = None
        manifest_path_str: str | None = None
        if unique_events:
            rows = [self._serialize_event_for_raw(e) for e in unique_events]
            raw_path = self.paths.raw_cdc_dir(table.table_name) / f"{batch_id}.parquet"
            w_res = self.writer.write_rows(
                rows,
                raw_path,
                layer="raw_cdc",
                table_name=table.table_name,
                batch_id=batch_id,
                schema_version=schema_version,
                extra_metadata={"encrypted_payloads": str(bool(self.encrypt_raw_cdc and self.secrets))},
            )
            raw_path_str = w_res.path
            manifest = BatchManifest(
                manifest_id=f"manifest_{batch_id}",
                tenant_id=self.paths.tenant_id,
                layer="raw_cdc",
                table_name=table.table_name,
                batch_id=batch_id,
                schema_version=schema_version,
                files=[
                    ManifestFileEntry(
                        path=w_res.path,
                        row_count=w_res.row_count,
                        size_bytes=w_res.size_bytes,
                        sha256=w_res.sha256,
                    )
                ],
                total_rows=w_res.row_count,
                total_bytes=w_res.size_bytes,
                status="COMMITTED" if commit_checkpoint else "STAGED",
                metadata={
                    "start_position": from_pos,
                    "end_position": end_pos,
                    "duplicate_count": dup_count,
                    "encrypted": bool(self.encrypt_raw_cdc and self.secrets),
                },
            )
            manifest_path_str = str(self.manifests.write(manifest))

        result = CDCProcessResult(
            table_id=table_id,
            table_name=table.table_name,
            batch_id=batch_id,
            received_count=len(raw_events),
            unique_count=len(unique_events),
            duplicate_count=dup_count,
            insert_count=ins_cnt,
            update_count=upd_cnt,
            delete_count=del_cnt,
            start_position=from_pos,
            end_position=end_pos,
            raw_parquet_path=raw_path_str,
            manifest_path=manifest_path_str,
            events=unique_events,
            has_more=has_more,
        )

        if commit_checkpoint:
            self.finalize_batch(
                result=result,
                connection_id=connection_id,
                schema_version=schema_version,
                manifest_path=manifest_path_str,
                expected_previous_position=from_pos,
            )
        return result

    def finalize_batch(
        self,
        *,
        result: CDCProcessResult,
        connection_id: str,
        schema_version: int = 1,
        manifest_path: str | None = None,
        expected_previous_position: str | None = None,
    ) -> None:
        """Atomically commit batch, processed event IDs, AND checkpoint in ONE transaction."""
        now = utc_now_iso()
        t0 = self.batch_manager._timers.pop(result.batch_id, None)
        import time as _time
        dur_ms = round((_time.perf_counter() - t0) * 1000.0, 2) if t0 is not None else None
        m_path = manifest_path if manifest_path is not None else result.manifest_path

        with self.cp.transaction() as conn:
            conn.execute(
                """
                UPDATE batches
                SET end_position = ?, record_count = ?, insert_count = ?,
                    update_count = ?, delete_count = ?, processing_status = 'COMMITTED',
                    completion_timestamp = ?, duration_ms = ?, manifest_path = ?, error_info = NULL
                WHERE batch_id = ? AND tenant_id = ?
                """,
                (
                    result.end_position,
                    result.unique_count,
                    result.insert_count,
                    result.update_count,
                    result.delete_count,
                    now,
                    dur_ms,
                    m_path,
                    result.batch_id,
                    self.paths.tenant_id,
                ),
            )
            if result.events:
                conn.executemany(
                    """
                    INSERT OR IGNORE INTO processed_events (
                        event_id, tenant_id, connection_id, table_id, batch_id,
                        source_position, tx_id, operation, event_timestamp, processed_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    [
                        (
                            ev.event_id,
                            self.paths.tenant_id,
                            ev.connection_id,
                            ev.table_id,
                            result.batch_id,
                            ev.source_position,
                            ev.source_tx_id,
                            ev.operation,
                            ev.event_timestamp,
                            now,
                        )
                        for ev in result.events
                    ],
                )
            if result.end_position is not None:
                existing = conn.execute(
                    "SELECT last_committed_position, snapshot_completed FROM cdc_checkpoints "
                    "WHERE connector_id = ? AND table_id = ?",
                    (self.cdc.connector_id, result.table_id),
                ).fetchone()
                if existing and expected_previous_position is not None:
                    if existing["last_committed_position"] != expected_previous_position:
                        raise CheckpointGapError(
                            f"Checkpoint drift on '{result.table_id}': expected {expected_previous_position}, "
                            f"found {existing['last_committed_position']}"
                        )
                snap_done = int(existing["snapshot_completed"]) if existing else 0
                conn.execute(
                    """
                    INSERT INTO cdc_checkpoints (
                        connector_id, tenant_id, connection_id, table_id,
                        last_committed_position, snapshot_completed, last_batch_id,
                        last_extraction_time, last_tx_position, schema_version,
                        processing_status, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'READY', ?)
                    ON CONFLICT(connector_id, table_id) DO UPDATE SET
                        last_committed_position = excluded.last_committed_position,
                        last_batch_id = excluded.last_batch_id,
                        last_extraction_time = excluded.last_extraction_time,
                        last_tx_position = COALESCE(excluded.last_tx_position, cdc_checkpoints.last_tx_position),
                        schema_version = excluded.schema_version,
                        processing_status = 'READY',
                        updated_at = excluded.updated_at
                    """,
                    (
                        self.cdc.connector_id,
                        self.paths.tenant_id,
                        connection_id,
                        result.table_id,
                        result.end_position,
                        snap_done,
                        result.batch_id,
                        now,
                        result.end_position,
                        schema_version,
                        now,
                    ),
                )

    def _serialize_event_for_raw(self, ev: CDCEvent) -> dict[str, Any]:
        before_str = json.dumps(ev.before_image, default=str, sort_keys=True) if ev.before_image is not None else None
        after_str = json.dumps(ev.after_image, default=str, sort_keys=True) if ev.after_image is not None else None
        pk_str = json.dumps(ev.primary_key, default=str, sort_keys=True)

        if self.encrypt_raw_cdc and self.secrets is not None:
            pk_str = self.secrets.encrypt_text(pk_str, self.paths.tenant_id)
            before_str = self.secrets.encrypt_text(before_str, self.paths.tenant_id) if before_str is not None else None
            after_str = self.secrets.encrypt_text(after_str, self.paths.tenant_id) if after_str is not None else None

        return {
            "event_id": ev.event_id,
            "tenant_id": ev.tenant_id,
            "database_id": ev.database_id,
            "table_name": ev.table_name,
            "primary_key_json": pk_str,
            "operation": ev.operation,
            "before_image_payload": before_str,
            "after_image_payload": after_str,
            "source_tx_id": ev.source_tx_id,
            "source_position": ev.source_position,
            "event_timestamp": ev.event_timestamp,
            "extraction_timestamp": ev.extraction_timestamp,
            "sequence_number": ev.sequence_number,
        }
