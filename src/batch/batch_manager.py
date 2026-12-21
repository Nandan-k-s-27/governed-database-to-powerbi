"""Durable batch lifecycle tracking in ControlPlaneDB."""

from __future__ import annotations

import time
import uuid
from typing import Any

from pydantic import BaseModel

from src.config.control_plane import ControlPlaneDB, utc_now_iso


class BatchRecord(BaseModel):
    batch_id: str
    tenant_id: str
    connection_id: str
    table_id: str
    dataset_id: str
    mode: str
    start_position: str | None = None
    end_position: str | None = None
    record_count: int = 0
    insert_count: int = 0
    update_count: int = 0
    delete_count: int = 0
    processing_status: str = "RUNNING"
    retry_count: int = 0
    start_timestamp: str
    completion_timestamp: str | None = None
    duration_ms: float | None = None
    error_info: str | None = None
    manifest_path: str | None = None


class BatchManager:
    """Creates, updates, commits, fails, and queries durable batch records."""

    def __init__(self, control_plane: ControlPlaneDB, tenant_id: str) -> None:
        self.cp = control_plane
        self.tenant_id = tenant_id
        self._timers: dict[str, float] = {}

    def start_batch(
        self,
        *,
        connection_id: str,
        table_id: str,
        dataset_id: str,
        mode: str,
        start_position: str | None = None,
        batch_id: str | None = None,
    ) -> BatchRecord:
        bid = batch_id or f"batch_{uuid.uuid4().hex[:16]}"
        now = utc_now_iso()
        self._timers[bid] = time.perf_counter()
        rec = BatchRecord(
            batch_id=bid,
            tenant_id=self.tenant_id,
            connection_id=connection_id,
            table_id=table_id,
            dataset_id=dataset_id,
            mode=mode,
            start_position=start_position,
            processing_status="RUNNING",
            start_timestamp=now,
        )
        with self.cp.transaction() as conn:
            conn.execute(
                """
                INSERT INTO batches (
                    batch_id, tenant_id, connection_id, table_id, dataset_id, mode,
                    start_position, processing_status, retry_count, start_timestamp
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 'RUNNING', 0, ?)
                """,
                (
                    rec.batch_id,
                    rec.tenant_id,
                    rec.connection_id,
                    rec.table_id,
                    rec.dataset_id,
                    rec.mode,
                    rec.start_position,
                    rec.start_timestamp,
                ),
            )
        return rec

    def record_retry(self, batch_id: str, retry_count: int, error_info: str) -> None:
        with self.cp.transaction() as conn:
            conn.execute(
                """
                UPDATE batches
                SET processing_status = 'RETRYING', retry_count = ?, error_info = ?
                WHERE batch_id = ? AND tenant_id = ?
                """,
                (retry_count, error_info[:1000], batch_id, self.tenant_id),
            )

    def commit_batch(
        self,
        batch_id: str,
        *,
        end_position: str | None = None,
        record_count: int = 0,
        insert_count: int = 0,
        update_count: int = 0,
        delete_count: int = 0,
        retry_count: int = 0,
        manifest_path: str | None = None,
    ) -> BatchRecord:
        now = utc_now_iso()
        t0 = self._timers.pop(batch_id, None)
        dur_ms = round((time.perf_counter() - t0) * 1000.0, 2) if t0 is not None else None
        with self.cp.transaction() as conn:
            conn.execute(
                """
                UPDATE batches
                SET end_position = ?, record_count = ?, insert_count = ?,
                    update_count = ?, delete_count = ?, processing_status = 'COMMITTED',
                    retry_count = ?, completion_timestamp = ?, duration_ms = ?,
                    manifest_path = ?, error_info = NULL
                WHERE batch_id = ? AND tenant_id = ?
                """,
                (
                    end_position,
                    record_count,
                    insert_count,
                    update_count,
                    delete_count,
                    retry_count,
                    now,
                    dur_ms,
                    manifest_path,
                    batch_id,
                    self.tenant_id,
                ),
            )
        return self.get_batch(batch_id)  # type: ignore[return-value]

    def fail_batch(
        self,
        batch_id: str,
        error_info: str,
        *,
        retry_count: int = 0,
        status: str = "FAILED",
    ) -> None:
        now = utc_now_iso()
        t0 = self._timers.pop(batch_id, None)
        dur_ms = round((time.perf_counter() - t0) * 1000.0, 2) if t0 is not None else None
        with self.cp.transaction() as conn:
            conn.execute(
                """
                UPDATE batches
                SET processing_status = ?, retry_count = ?, completion_timestamp = ?,
                    duration_ms = ?, error_info = ?
                WHERE batch_id = ? AND tenant_id = ?
                """,
                (status, retry_count, now, dur_ms, error_info[:2000], batch_id, self.tenant_id),
            )

    def get_batch(self, batch_id: str) -> BatchRecord | None:
        with self.cp.read() as conn:
            row = conn.execute(
                "SELECT * FROM batches WHERE batch_id = ? AND tenant_id = ?",
                (batch_id, self.tenant_id),
            ).fetchone()
            return BatchRecord(**dict(row)) if row else None

    def list_batches(self, status: str | None = None, limit: int = 100) -> list[dict[str, Any]]:
        with self.cp.read() as conn:
            if status:
                rows = conn.execute(
                    """
                    SELECT * FROM batches WHERE tenant_id = ? AND processing_status = ?
                    ORDER BY start_timestamp DESC LIMIT ?
                    """,
                    (self.tenant_id, status, limit),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM batches WHERE tenant_id = ? ORDER BY start_timestamp DESC LIMIT ?",
                    (self.tenant_id, limit),
                ).fetchall()
            return [dict(r) for r in rows]
