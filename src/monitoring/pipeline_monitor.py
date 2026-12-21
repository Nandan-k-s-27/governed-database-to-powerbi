"""Pipeline monitor & failure recovery manager (stuck batches, DLQ, resnapshot)."""

from __future__ import annotations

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

    def recover_interrupted_batches(self) -> int:
        """Transition any orphaned RUNNING batches after crash into RECOVERABLE_FAILED."""
        now = utc_now_iso()
        with self.cp.transaction() as conn:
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
        if self.audit and count:
            self.audit.log(
                actor="recovery_manager", role="ADMIN", layer="recovery",
                action="recover_interrupted_batches", resource="batches",
                status="RECOVERED", details={"recovered_count": count},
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
