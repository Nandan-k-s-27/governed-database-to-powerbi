"""Real backend metrics collector (ZERO fabricated statistics)."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

from src.config.control_plane import ControlPlaneDB
from src.config.settings import TenantPaths
from src.storage.manifests import ManifestStore


def _dir_parquet_stats(directory: Path) -> tuple[int, int, int]:
    """Return (file_count, total_bytes, uncompressed_bytes) from real Parquet files."""
    if not directory.exists():
        return 0, 0, 0
    count = 0
    total_bytes = 0
    uncomp_bytes = 0
    for p in directory.rglob("*.parquet"):
        if ".tmp." in p.name:
            continue
        rel_parts = p.relative_to(directory).parts
        if any(
            part == "current" or ".staging." in part or ".backup." in part
            for part in rel_parts
        ):
            continue
        count += 1
        total_bytes += p.stat().st_size
        try:
            meta = pq.read_metadata(str(p))
            for i in range(meta.num_row_groups):
                rg = meta.row_group(i)
                for j in range(rg.num_columns):
                    uncomp_bytes += int(rg.column(j).total_uncompressed_size)
            del meta
        except Exception:
            pass
    return count, total_bytes, uncomp_bytes


class MetricsCollector:
    """Queries live ControlPlaneDB tables and filesystem Parquet stats."""

    def __init__(self, tenant_paths: TenantPaths, control_plane: ControlPlaneDB) -> None:
        self.paths = tenant_paths
        self.cp = control_plane
        self.manifests = ManifestStore(tenant_paths.raw_manifests)

    def collect_all(self) -> dict[str, Any]:
        with self.cp.read() as conn:
            total_dbs = conn.execute("SELECT COUNT(*) FROM connections").fetchone()[0]
            connected_dbs = conn.execute(
                "SELECT COUNT(*) FROM connections WHERE status = 'healthy'"
            ).fetchone()[0]
            tables_discovered = conn.execute("SELECT COUNT(*) FROM metadata_tables").fetchone()[0]
            snap_done = conn.execute(
                "SELECT COUNT(*) FROM cdc_checkpoints WHERE snapshot_completed = 1"
            ).fetchone()[0]
            cdc_received = conn.execute(
                "SELECT COALESCE(SUM(record_count), 0) FROM batches WHERE mode = 'CDC_INCREMENTAL'"
            ).fetchone()[0]
            cdc_processed = conn.execute("SELECT COUNT(*) FROM processed_events").fetchone()[0]
            totals_iud = conn.execute(
                """
                SELECT COALESCE(SUM(insert_count), 0),
                       COALESCE(SUM(update_count), 0),
                       COALESCE(SUM(delete_count), 0)
                FROM batches WHERE processing_status = 'COMMITTED'
                """
            ).fetchone()

            batch_total = conn.execute("SELECT COUNT(*) FROM batches").fetchone()[0]
            batch_ok = conn.execute(
                "SELECT COUNT(*) FROM batches WHERE processing_status = 'COMMITTED'"
            ).fetchone()[0]
            batch_fail = conn.execute(
                "SELECT COUNT(*) FROM batches WHERE processing_status IN ('FAILED', 'DEAD_LETTERED')"
            ).fetchone()[0]
            retry_total = conn.execute(
                "SELECT COALESCE(SUM(retry_count), 0) FROM batches"
            ).fetchone()[0]
            avg_dur_ms = conn.execute(
                "SELECT COALESCE(AVG(duration_ms), 0) FROM batches WHERE duration_ms IS NOT NULL"
            ).fetchone()[0]
            total_dur_sec = (
                conn.execute(
                    "SELECT COALESCE(SUM(duration_ms), 0) FROM batches WHERE duration_ms IS NOT NULL"
                ).fetchone()[0]
                / 1000.0
            )
            total_recs = conn.execute(
                "SELECT COALESCE(SUM(record_count), 0) FROM batches WHERE processing_status = 'COMMITTED'"
            ).fetchone()[0]
            cur_status_row = conn.execute(
                "SELECT processing_status FROM batches ORDER BY start_timestamp DESC LIMIT 1"
            ).fetchone()
            dlq_open = conn.execute(
                "SELECT COUNT(*) FROM dead_letter_events WHERE status = 'OPEN'"
            ).fetchone()[0]

            dq_row = conn.execute(
                """
                SELECT COALESCE(SUM(valid_records), 0),
                       COALESCE(SUM(invalid_records), 0),
                       COALESCE(SUM(quarantined_records), 0),
                       COALESCE(AVG(quality_score), 100.0)
                FROM quality_reports
                """
            ).fetchone()
            dq_failed_rules = conn.execute(
                "SELECT COUNT(*) FROM quality_reports WHERE failed_rules_json != '[]'"
            ).fetchone()[0]

            sensitive_cols = conn.execute(
                """
                SELECT COUNT(*) FROM metadata_columns
                WHERE classification IN ('PII', 'PCI', 'PHI', 'RESTRICTED', 'CONFIDENTIAL')
                """
            ).fetchone()[0]
            pii_det = conn.execute(
                "SELECT COALESCE(SUM(pii_count), 0) FROM governance_events"
            ).fetchone()[0]
            gov_allowed = conn.execute(
                "SELECT COUNT(*) FROM governance_events WHERE decision IN ('ALLOWED', 'MASKED')"
            ).fetchone()[0]
            gov_blocked = conn.execute(
                "SELECT COUNT(*) FROM governance_events WHERE decision IN ('BLOCKED', 'SUSPENDED')"
            ).fetchone()[0]
            gov_masked = conn.execute(
                "SELECT COALESCE(SUM(masked_count), 0) FROM governance_events"
            ).fetchone()[0]

            wh_latest = conn.execute(
                "SELECT * FROM warehouse_versions WHERE status = 'PUBLISHED' ORDER BY version DESC LIMIT 1"
            ).fetchone()
            wh_attempt = conn.execute(
                "SELECT ri_valid FROM warehouse_versions ORDER BY version DESC LIMIT 1"
            ).fetchone()
            scd2_total = conn.execute(
                "SELECT COALESCE(SUM(scd2_changes), 0) FROM warehouse_versions WHERE status = 'PUBLISHED'"
            ).fetchone()[0]
            cmp_runs = conn.execute("SELECT COUNT(*) FROM storage_compaction_runs").fetchone()[0]
            pbi_latest = conn.execute(
                "SELECT * FROM powerbi_models ORDER BY created_at DESC LIMIT 1"
            ).fetchone()

        raw_cnt, raw_b, raw_uncomp = _dir_parquet_stats(self.paths.raw)
        proc_cnt, proc_b, proc_uncomp = _dir_parquet_stats(self.paths.processed)
        ana_cnt, ana_b, ana_uncomp = _dir_parquet_stats(self.paths.analytics)
        total_cnt = raw_cnt + proc_cnt + ana_cnt
        total_b = raw_b + proc_b + ana_b
        total_uncomp = raw_uncomp + proc_uncomp + ana_uncomp

        wh_ptr = self.manifests.read_pointer(self.paths.analytics_current_pointer)
        wh_tables = list((wh_ptr or {}).get("tables", {}).keys())
        fact_tables = [t for t in wh_tables if t.startswith("Fact")]
        dim_tables = [t for t in wh_tables if t.startswith("Dim")]

        return {
            "tenant_id": self.paths.tenant_id,
            "ingestion": {
                "total_databases": int(total_dbs),
                "connected_databases": int(connected_dbs),
                "tables_discovered": int(tables_discovered),
                "initial_load_completed_tables": int(snap_done),
                "initial_load_progress_pct": round((snap_done / tables_discovered) * 100.0, 1) if tables_discovered else 0.0,
                "cdc_events_received": int(cdc_received),
                "cdc_events_processed": int(cdc_processed),
                "records_inserted": int(totals_iud[0]),
                "records_updated": int(totals_iud[1]),
                "records_deleted": int(totals_iud[2]),
            },
            "batch_processing": {
                "total_batches": int(batch_total),
                "successful_batches": int(batch_ok),
                "failed_batches": int(batch_fail),
                "retry_count": int(retry_total),
                "open_dead_letter_events": int(dlq_open),
                "avg_processing_time_ms": round(float(avg_dur_ms), 2),
                "records_per_second": round(total_recs / total_dur_sec, 2) if total_dur_sec > 0 else 0.0,
                "current_status": cur_status_row["processing_status"] if cur_status_row else "IDLE",
            },
            "storage": {
                "raw_storage_bytes": int(raw_b),
                "processed_storage_bytes": int(proc_b),
                "analytics_storage_bytes": int(ana_b),
                "parquet_file_count": int(total_cnt),
                "avg_file_size_bytes": int(total_b / total_cnt) if total_cnt else 0,
                "compression_ratio": round(total_uncomp / total_b, 2) if total_b else 1.0,
                "compaction_runs": int(cmp_runs),
            },
            "data_quality": {
                "valid_records": int(dq_row[0]),
                "invalid_records": int(dq_row[1]),
                "quarantined_records": int(dq_row[2]),
                "avg_quality_score": round(float(dq_row[3]), 2),
                "batches_with_failed_rules": int(dq_failed_rules),
            },
            "governance": {
                "sensitive_columns": int(sensitive_cols),
                "pii_detections": int(pii_det),
                "allowed_requests": int(gov_allowed),
                "blocked_or_suspended_requests": int(gov_blocked),
                "masked_records": int(gov_masked),
            },
            "warehouse": {
                "published_version": int(wh_latest["version"]) if wh_latest else 0,
                "fact_tables": fact_tables,
                "dimension_tables": dim_tables,
                "fact_count": len(fact_tables),
                "dimension_count": len(dim_tables),
                "scd2_changes": int(scd2_total),
                "referential_integrity_valid": bool(wh_attempt["ri_valid"]) if wh_attempt else True,
            },
            "powerbi": {
                "model_generation_status": pbi_latest["status"] if pbi_latest else "NOT_GENERATED",
                "project_name": pbi_latest["project_name"] if pbi_latest else None,
                "model_version": int(pbi_latest["model_version"]) if pbi_latest else 0,
                "output_path": pbi_latest["output_path"] if pbi_latest else None,
                "last_generated_at": pbi_latest["created_at"] if pbi_latest else None,
            },
        }
