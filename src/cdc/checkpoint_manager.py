"""Durable CDC checkpoint & offset management with strict commit-before-advance guard."""

from __future__ import annotations

from pydantic import BaseModel

from src.config.control_plane import ControlPlaneDB, utc_now_iso
from .base_cdc import CheckpointGapError


class CheckpointRecord(BaseModel):
    connector_id: str
    tenant_id: str
    connection_id: str
    table_id: str
    last_committed_position: str | None = None
    snapshot_completed: bool = False
    last_batch_id: str | None = None
    last_extraction_time: str | None = None
    last_tx_position: str | None = None
    schema_version: int = 1
    processing_status: str = "IDLE"
    updated_at: str


class CheckpointManager:
    """Persists CDC offsets durably; refuses advancing before batch commit."""

    def __init__(self, control_plane: ControlPlaneDB, tenant_id: str) -> None:
        self.cp = control_plane
        self.tenant_id = tenant_id

    def get(self, connector_id: str, table_id: str) -> CheckpointRecord | None:
        with self.cp.read() as conn:
            row = conn.execute(
                """
                SELECT * FROM cdc_checkpoints
                WHERE connector_id = ? AND table_id = ? AND tenant_id = ?
                """,
                (connector_id, table_id, self.tenant_id),
            ).fetchone()
            if not row:
                return None
            d = dict(row)
            d["snapshot_completed"] = bool(d["snapshot_completed"])
            return CheckpointRecord(**d)

    def mark_snapshot_completed(
        self,
        *,
        connector_id: str,
        connection_id: str,
        table_id: str,
        snapshot_position: str | None,
        committed_batch_id: str,
        schema_version: int = 1,
    ) -> CheckpointRecord:
        now = utc_now_iso()
        with self.cp.transaction() as conn:
            b = conn.execute(
                "SELECT processing_status FROM batches WHERE batch_id = ? AND tenant_id = ?",
                (committed_batch_id, self.tenant_id),
            ).fetchone()
            if not b or b["processing_status"] != "COMMITTED":
                raise RuntimeError(
                    f"Cannot mark snapshot completed: batch '{committed_batch_id}' is not COMMITTED."
                )
            conn.execute(
                """
                INSERT INTO cdc_checkpoints (
                    connector_id, tenant_id, connection_id, table_id,
                    last_committed_position, snapshot_completed, last_batch_id,
                    last_extraction_time, last_tx_position, schema_version,
                    processing_status, updated_at
                ) VALUES (?, ?, ?, ?, ?, 1, ?, ?, ?, ?, 'READY', ?)
                ON CONFLICT(connector_id, table_id) DO UPDATE SET
                    last_committed_position = excluded.last_committed_position,
                    snapshot_completed = 1,
                    last_batch_id = excluded.last_batch_id,
                    last_extraction_time = excluded.last_extraction_time,
                    last_tx_position = excluded.last_tx_position,
                    schema_version = excluded.schema_version,
                    processing_status = 'READY',
                    updated_at = excluded.updated_at
                """,
                (
                    connector_id,
                    self.tenant_id,
                    connection_id,
                    table_id,
                    snapshot_position,
                    committed_batch_id,
                    now,
                    snapshot_position,
                    schema_version,
                    now,
                ),
            )
        return self.get(connector_id, table_id)  # type: ignore[return-value]

    def advance_checkpoint(
        self,
        *,
        connector_id: str,
        connection_id: str,
        table_id: str,
        new_position: str,
        committed_batch_id: str,
        last_tx_position: str | None = None,
        schema_version: int = 1,
        expected_previous_position: str | None = None,
    ) -> CheckpointRecord:
        """Advance offset ONLY after confirming ``committed_batch_id`` is durably COMMITTED."""
        now = utc_now_iso()
        with self.cp.transaction() as conn:
            b = conn.execute(
                "SELECT processing_status FROM batches WHERE batch_id = ? AND tenant_id = ?",
                (committed_batch_id, self.tenant_id),
            ).fetchone()
            if not b or b["processing_status"] != "COMMITTED":
                raise RuntimeError(
                    f"Refusing to advance checkpoint for '{table_id}': batch '{committed_batch_id}' is not COMMITTED."
                )

            existing = conn.execute(
                "SELECT last_committed_position, snapshot_completed FROM cdc_checkpoints "
                "WHERE connector_id = ? AND table_id = ?",
                (connector_id, table_id),
            ).fetchone()
            if existing and expected_previous_position is not None:
                if existing["last_committed_position"] != expected_previous_position:
                    raise CheckpointGapError(
                        f"Checkpoint drift on '{table_id}': expected {expected_previous_position}, "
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
                    connector_id,
                    self.tenant_id,
                    connection_id,
                    table_id,
                    new_position,
                    snap_done,
                    committed_batch_id,
                    now,
                    last_tx_position or new_position,
                    schema_version,
                    now,
                ),
            )
        return self.get(connector_id, table_id)  # type: ignore[return-value]

    def set_status(self, connector_id: str, table_id: str, status: str) -> None:
        with self.cp.transaction() as conn:
            conn.execute(
                """
                UPDATE cdc_checkpoints SET processing_status = ?, updated_at = ?
                WHERE connector_id = ? AND table_id = ? AND tenant_id = ?
                """,
                (status, utc_now_iso(), connector_id, table_id, self.tenant_id),
            )

    def detect_numeric_gap(self, last_position: str | None, event_positions: list[str]) -> bool:
        """Detect unexpected gaps for monotonic integer sequences."""
        if last_position is None or not event_positions:
            return False
        try:
            last_i = int(last_position)
            first_i = min(int(p) for p in event_positions)
            return first_i > last_i + 1
        except ValueError:
            return False

    def list_all(self) -> list[CheckpointRecord]:
        with self.cp.read() as conn:
            rows = conn.execute(
                "SELECT * FROM cdc_checkpoints WHERE tenant_id = ? ORDER BY table_id",
                (self.tenant_id,),
            ).fetchall()
            out = []
            for r in rows:
                d = dict(r)
                d["snapshot_completed"] = bool(d["snapshot_completed"])
                out.append(CheckpointRecord(**d))
            return out
