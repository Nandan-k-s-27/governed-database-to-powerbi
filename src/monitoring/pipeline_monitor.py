"""Pipeline monitor & failure recovery manager (stuck batches, DLQ, resnapshot)."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

from src.audit.audit_logger import AuditLogger
from src.cdc.checkpoint_manager import CheckpointManager
from src.config.control_plane import ControlPlaneDB, utc_now_iso
from src.config.settings import TenantPaths
from .metrics import MetricsCollector


class PipelineMonitor:
    """Inspects health, checkpoints, failed batches, and suspended tables."""

    def __init__(self, tenant_paths: TenantPaths, control_plane: ControlPlaneDB) -> None:
        self.paths = tenant_paths
        self.cp = control_plane
        self.metrics = MetricsCollector(tenant_paths, control_plane)
        self.checkpoints = CheckpointManager(control_plane, tenant_paths.tenant_id)

    def health_summary(self) -> dict[str, Any]:
        snap = self.metrics.collect_all()
        with self.cp.read() as conn:
            stuck = conn.execute(
                "SELECT batch_id, table_id, start_timestamp FROM batches WHERE processing_status = 'RUNNING'"
            ).fetchall()
            suspended = conn.execute(
                "SELECT table_id, governance_status FROM metadata_tables WHERE governance_status LIKE 'SUSPENDED%'"
            ).fetchall()
            resnap = conn.execute(
                "SELECT connector_id, table_id FROM cdc_checkpoints WHERE processing_status = 'RESNAPSHOT_REQUIRED'"
            ).fetchall()
        issues = len(stuck) + len(suspended) + len(resnap) + snap["batch_processing"]["open_dead_letter_events"]
        return {
            "status": "DEGRADED" if issues > 0 else "HEALTHY",
            "stuck_running_batches": [dict(r) for r in stuck],
            "suspended_tables": [dict(r) for r in suspended],
            "resnapshot_required_tables": [dict(r) for r in resnap],
            "open_dlq_count": snap["batch_processing"]["open_dead_letter_events"],
            "metrics": snap,
        }


class RecoveryManager:
    """Marks abandoned RUNNING batches for recovery & clears checkpoint flags after resnapshot."""

    def __init__(
        self,
        control_plane: ControlPlaneDB,
        tenant_id: str,
        audit_logger: AuditLogger | None = None,
    ) -> None:
        self.cp = control_plane
        self.tenant_id = tenant_id
        self.audit = audit_logger

    def recover_interrupted_batches(
        self,
        *,
        stale_after_seconds: float | None = None,
    ) -> int:
        """Transition orphaned RUNNING batches after crash into FAILED.

        When ``stale_after_seconds`` is set, only RUNNING batches started at or before
        ``now - stale_after_seconds`` are recovered so active runs are not interrupted.
        """
        if stale_after_seconds is not None and stale_after_seconds < 0:
            raise ValueError("stale_after_seconds must be >= 0.")
        now_dt = datetime.now(timezone.utc)
        now = now_dt.isoformat()
        with self.cp.transaction() as conn:
            if stale_after_seconds is None:
                cur = conn.execute(
                    """
                    UPDATE batches
                    SET processing_status = 'FAILED',
                        completion_timestamp = ?,
                        error_info = 'Recovered after unclean shutdown; checkpoint NOT advanced.'
                    WHERE tenant_id = ? AND processing_status = 'RUNNING'
                    """,
                    (now, self.tenant_id),
                )
                count = int(cur.rowcount)
            else:
                cutoff = now_dt - timedelta(seconds=stale_after_seconds)
                rows = conn.execute(
                    """
                    SELECT batch_id, start_timestamp FROM batches
                    WHERE tenant_id = ? AND processing_status = 'RUNNING'
                    """,
                    (self.tenant_id,),
                ).fetchall()
                stale_ids: list[str] = []
                for r in rows:
                    raw_ts = str(r["start_timestamp"] or "").strip()
                    if not raw_ts:
                        continue
                    parsed = datetime.fromisoformat(raw_ts.replace("Z", "+00:00"))
                    if parsed.tzinfo is None:
                        parsed = parsed.replace(tzinfo=timezone.utc)
                    if parsed <= cutoff:
                        stale_ids.append(str(r["batch_id"]))
                count = 0
                for i in range(0, len(stale_ids), 500):
                    chunk = stale_ids[i : i + 500]
                    placeholders = ",".join("?" for _ in chunk)
                    cur = conn.execute(
                        f"""
                        UPDATE batches
                        SET processing_status = 'FAILED',
                            completion_timestamp = ?,
                            error_info = 'Recovered stale batch after unclean shutdown; checkpoint NOT advanced.'
                        WHERE tenant_id = ? AND processing_status = 'RUNNING'
                          AND batch_id IN ({placeholders})
                        """,
                        [now, self.tenant_id, *chunk],
                    )
                    count += int(cur.rowcount)
        if self.audit and count:
            details: dict[str, Any] = {"recovered_count": count}
            if stale_after_seconds is not None:
                details["stale_after_seconds"] = stale_after_seconds
            self.audit.log(
                actor="recovery_manager", role="ADMIN", layer="recovery",
                action="recover_interrupted_batches", resource="batches",
                status="RECOVERED", details=details,
            )
        return count

    def reset_for_resnapshot(self, connector_id: str, table_id: str) -> None:
        """Controlled reset allowing a fresh snapshot when source log retention expires."""
        with self.cp.transaction() as conn:
            conn.execute(
                """
                UPDATE cdc_checkpoints
                SET last_committed_position = NULL,
                    snapshot_completed = 0,
                    processing_status = 'RESNAPSHOT_IN_PROGRESS',
                    updated_at = ?
                WHERE tenant_id = ? AND connector_id = ? AND table_id = ?
                """,
                (utc_now_iso(), self.tenant_id, connector_id, table_id),
            )
        if self.audit:
            self.audit.log(
                actor="recovery_manager", role="ADMIN", layer="recovery",
                action="reset_for_resnapshot", resource=table_id,
                status="RESET", details={"connector_id": connector_id},
            )
