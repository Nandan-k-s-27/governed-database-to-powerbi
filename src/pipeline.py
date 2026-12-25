"""End-to-end tenant pipeline orchestrator connecting every layer cleanly."""

from __future__ import annotations

import json
import re
import shutil
import uuid
from pathlib import Path
from typing import Any

import polars as pl
import pyarrow as pa

from src.audit import AuditLogger, LineageTracker
from src.batch import BatchManager, DeadLetterQueue
from src.cdc import BaseCDCConnector, CDCEventProcessor, CheckpointManager
from src.cdc.base_cdc import pk_change_parts
from src.config import LocalEncryptedSecretsManager, PlatformSettings, file_lock
from src.config.control_plane import ControlPlaneDB
from src.connectors import BaseConnector, DiscoveredTable
from src.governance import AccessContext, GovernanceService, PresidioPIIDetector
from src.ingestion import FullLoadEngine
from src.metadata import MetadataRegistry, SchemaDiscoveryService
from src.modeling import (
    AIDataUnderstandingAgent,
    DemandForecastResult,
    DemandForecaster,
    SanitizedDataService,
    StarSchemaDesigner,
    StarSchemaSpec,
)
from src.monitoring import PipelineMonitor, RecoveryManager
from src.powerbi import PBIPBuildResult, PBIPGenerator
from src.processing import DuckDBEngine, IncrementalMergeEngine
from src.quality import DataQualityEngine, QualityRule, QuarantineStore, Reconciler
from src.storage import ParquetCompactor, ParquetReader, ParquetWriter
from src.storage.parquet_writer import coerce_rows_to_arrow_types, sql_type_to_arrow
from src.warehouse import IncrementalTransformResult, IncrementalWarehouseTransformer, WarehouseSnapshotPublisher


_FREE_TEXT_COLUMN = re.compile(r"note|remark|comment|feedback|message", re.I)


class TenantPipeline:
    """Single-tenant orchestrated BI pipeline enforcing governance at every hop."""

    def __init__(
        self,
        tenant_id: str,
        settings: PlatformSettings | None = None,
        secrets_manager: LocalEncryptedSecretsManager | None = None,
    ) -> None:
        self.settings = settings or PlatformSettings()
        self.tenant_id = tenant_id
        self.paths = self.settings.tenant_paths(tenant_id)
        self.paths.ensure_dirs()
        self.cp = ControlPlaneDB.for_tenant(self.paths)
        self.secrets = secrets_manager or LocalEncryptedSecretsManager(self.settings.storage_root)

        self.detector = PresidioPIIDetector()
        self.registry = MetadataRegistry(self.cp, tenant_id)
        self.governance = GovernanceService(
            tenant_id=tenant_id,
            control_plane=self.cp,
            registry=self.registry,
            secrets_manager=self.secrets,
            detector=self.detector,
        )
        self.dq = DataQualityEngine(self.cp, tenant_id)
        self.quarantine = QuarantineStore(self.paths)
        self.writer = ParquetWriter(self.settings.parquet, control_plane=self.cp, tenant_id=tenant_id)
        self.reader = ParquetReader()
        self.compactor = ParquetCompactor(self.settings.parquet, control_plane=self.cp, tenant_id=tenant_id)
        self.merge = IncrementalMergeEngine(self.paths, parquet_writer=self.writer, parquet_reader=self.reader)
        self.duckdb = DuckDBEngine(self.paths, self.settings.duckdb)
        self.audit = AuditLogger(self.cp, tenant_id, self.paths.audit_log, detector=self.detector)
        self.lineage = LineageTracker(self.cp, tenant_id, self.paths.lineage_log)
        self.checkpoints = CheckpointManager(self.cp, tenant_id)
        self.batches = BatchManager(self.cp, tenant_id)
        self.dlq = DeadLetterQueue(self.cp, tenant_id, self.paths.dead_letter, secrets_manager=self.secrets)
        self.sanitized = SanitizedDataService(
            tenant_id=tenant_id,
            tenant_paths=self.paths,
            registry=self.registry,
            governance=self.governance,
            max_sample_rows=self.settings.ai.max_sample_rows,
        )
        self.ai_agent = AIDataUnderstandingAgent(settings=self.settings.ai)
        self.designer = StarSchemaDesigner(self.sanitized, ai_agent=self.ai_agent)
        self.warehouse = IncrementalWarehouseTransformer(self.paths, self.cp)
        self.publisher = WarehouseSnapshotPublisher(self.paths, self.cp, self.writer, self.reader)
        self.pbip = PBIPGenerator(self.paths, self.cp)
        self.forecaster = DemandForecaster()
        self.monitor = PipelineMonitor(self.paths, self.cp)
        self.recovery = RecoveryManager(self.cp, tenant_id, audit_logger=self.audit)
        self._spec_path = self.paths.metadata / "star_schema_spec.json"

    def run_initial_load(
        self,
        connector: BaseConnector,
        cdc_connector: BaseCDCConnector | None = None,
        *,
        batch_size: int | None = None,
        quality_rules_by_table: dict[str, list[QualityRule]] | None = None,
        hidden_columns: list[str] | None = None,
        hide_free_text: bool = False,
    ) -> dict[str, Any]:
        with file_lock(self.paths.lock_file):
            try:
                return self._run_initial_load_locked(
                    connector,
                    cdc_connector=cdc_connector,
                    batch_size=batch_size,
                    quality_rules_by_table=quality_rules_by_table,
                    hidden_columns=hidden_columns,
                    hide_free_text=hide_free_text,
                )
            finally:
                # Raw snapshots hold ungoverned source rows; never keep them, even on failure.
                shutil.rmtree(self.paths.raw_snapshots, ignore_errors=True)
                self.paths.raw_snapshots.mkdir(parents=True, exist_ok=True)

    def _run_initial_load_locked(
        self,
        connector: BaseConnector,
        cdc_connector: BaseCDCConnector | None = None,
        *,
        batch_size: int | None = None,
        quality_rules_by_table: dict[str, list[QualityRule]] | None = None,
        hidden_columns: list[str] | None = None,
        hide_free_text: bool = False,
    ) -> dict[str, Any]:
        run_id = f"run_init_{uuid.uuid4().hex[:10]}"
        self.registry.register_connection(connector.config)
        health = connector.health_check()
        self.registry.update_connection_health(connector.config.connection_id, health.healthy)
        if not health.healthy:
            raise RuntimeError(f"Source database unhealthy: {health.error}")

        tables = SchemaDiscoveryService().discover(connector)
        by_name = {t.table_name: t for t in tables}
        drifts = {}
        for t in tables:
            d = self.registry.register_discovered_table(connector.config.connection_id, t)
            drifts[t.table_name] = d.drift_class

        # Owner-declared private columns. Validated up front: a typo must not silently expose data.
        hidden = list(hidden_columns or [])
        if hide_free_text:
            # Notes and comments can contain anything about anyone; no detector can vouch for them.
            hidden += [
                f"{t.table_name}.{c.name}"
                for t in tables
                for c in t.columns
                if _FREE_TEXT_COLUMN.search(c.name) and sql_type_to_arrow(c.data_type) == pa.string()
            ]
        newly_hidden = False
        for spec in hidden:
            tname, _, col = spec.partition(".")
            tbl = by_name.get(tname)
            if tbl is None or col not in {c.name for c in tbl.columns}:
                raise ValueError(f"Unknown column to hide: '{spec}' (expected table.column).")
            table_id = f"{connector.config.connection_id}::{tbl.table_id}"
            newly_hidden |= any(
                c["column_name"] == col and c["policy_action"] != "DROP"
                for c in self.registry.get_columns(table_id)
            )
            self.registry.update_column_governance(table_id, col, "RESTRICTED", "CRITICAL", [], "DROP")
        if newly_hidden:
            # Earlier snapshots and history may still hold the column; derived data is rebuilt from source.
            for derived in (self.paths.processed, self.paths.analytics):
                shutil.rmtree(derived, ignore_errors=True)
            self.paths.analytics_db.unlink(missing_ok=True)
            self.paths.ensure_dirs()

        full_loader = FullLoadEngine(
            connector=connector, tenant_paths=self.paths, control_plane=self.cp,
            registry=self.registry, batch_settings=self.settings.batch, parquet_writer=self.writer,
        )
        pos_fn = cdc_connector.capture_current_position if cdc_connector else None
        load_results = full_loader.load_all(tables, batch_size=batch_size, position_supplier=pos_fn)

        eng_ctx = AccessContext(
            actor="pipeline_init", role="DATA_ENGINEER",
            tenant_id=self.tenant_id, purpose="transformation",
        )
        rules_map = quality_rules_by_table or {}
        processed_deltas: dict[str, list[dict[str, Any]]] = {}

        for lr in load_results:
            t_meta = by_name[lr.table_name]
            raw_dir = self.paths.raw_snapshot_dir(lr.table_name) / lr.batch_id
            raw_rows = self.reader.read_directory_polars(raw_dir).to_dicts() if lr.row_count > 0 else []

            # Governance BEFORE processed publication
            gov_res = self.governance.enforce_and_transform(
                eng_ctx,
                table_id=lr.table_id,
                table_name=lr.table_name,
                rows=raw_rows,
                action="write_processed",
                primary_keys=set(t_meta.primary_keys),
            )
            if gov_res.suspended_for_review:
                self.audit.log(
                    actor="pipeline_init", role="DATA_ENGINEER", layer="governance",
                    action="initial_publish_suspended", resource=lr.table_id, status="SUSPENDED",
                    details={"upgraded_columns": gov_res.upgraded_columns},
                )
                continue

            # Data Quality validation + quarantine
            rules = list(rules_map.get(lr.table_name, []))
            if t_meta.primary_keys and not any(r.rule_type == "unique_pk" for r in rules):
                rules.append(QualityRule(rule_id=f"{lr.table_name}_pk", rule_type="unique_pk", columns=t_meta.primary_keys))
            dq_out = self.dq.validate_batch(
                batch_id=lr.batch_id, table_id=lr.table_id, rows=gov_res.rows, rules=rules
            )
            if dq_out.invalid_rows:
                self.quarantine.write_quarantined(lr.table_name, lr.batch_id, dq_out.invalid_rows)

            expected_source_count = (
                lr.source_row_count if lr.source_row_count is not None else lr.row_count
            )
            rec = Reconciler.reconcile_snapshot(
                expected_source_count,
                len(dq_out.valid_rows),
                len(dq_out.invalid_rows) + lr.quarantined_count,
            )
            if not rec.balanced:
                raise RuntimeError(rec.message)

            init_pos = (
                cdc_connector.normalize_position(lr.snapshot_position)
                if cdc_connector is not None
                else (lr.snapshot_position or "0")
            )
            self.merge.publish_initial_snapshot(
                lr.table_name, dq_out.valid_rows,
                batch_id=lr.batch_id, primary_keys=t_meta.primary_keys,
                snapshot_position=init_pos,
            )
            processed_deltas[lr.table_name] = dq_out.valid_rows

            if cdc_connector is not None:
                self.checkpoints.mark_snapshot_completed(
                    connector_id=cdc_connector.connector_id,
                    connection_id=connector.config.connection_id,
                    table_id=lr.table_id,
                    snapshot_position=init_pos,
                    committed_batch_id=lr.batch_id,
                )

            self.lineage.record(
                run_id=run_id,
                source_ref=f"source:{lr.table_id}",
                target_ref=f"processed:{lr.table_name}",
                operation="INITIAL_LOAD_GOVERNED",
                metadata={"batch_id": lr.batch_id, "rows": len(dq_out.valid_rows), "quarantined": len(dq_out.invalid_rows)},
            )
            self.audit.log(
                actor="pipeline_init", role="DATA_ENGINEER", layer="ingestion",
                action="initial_load_table", resource=lr.table_id, status="COMMITTED",
                details={"rows": len(dq_out.valid_rows), "quarantined": len(dq_out.invalid_rows)},
            )

        return {
            "run_id": run_id,
            "tables_loaded": len(load_results),
            "drifts": drifts,
            "processed_deltas": processed_deltas,
        }

    def run_cdc_sync(
        self,
        connector: BaseConnector,
        cdc_connector: BaseCDCConnector,
        *,
        tables: list[DiscoveredTable] | None = None,
        batch_size: int = 5_000,
        soft_delete_facts: bool = True,
        max_batches_per_table: int = 100,
    ) -> dict[str, Any]:
        with file_lock(self.paths.lock_file):
            return self._run_cdc_sync_locked(
                connector,
                cdc_connector,
                tables=tables,
                batch_size=batch_size,
                soft_delete_facts=soft_delete_facts,
                max_batches_per_table=max_batches_per_table,
            )

    def _run_cdc_sync_locked(
        self,
        connector: BaseConnector,
        cdc_connector: BaseCDCConnector,
        *,
        tables: list[DiscoveredTable] | None = None,
        batch_size: int = 5_000,
        soft_delete_facts: bool = True,
        max_batches_per_table: int = 100,
    ) -> dict[str, Any]:
        if max_batches_per_table < 1:
            raise ValueError("max_batches_per_table must be >= 1.")
        run_id = f"run_cdc_{uuid.uuid4().hex[:10]}"
        discovered = tables or SchemaDiscoveryService().discover(connector)
        proc = CDCEventProcessor(
            cdc_connector=cdc_connector,
            tenant_paths=self.paths,
            control_plane=self.cp,
            secrets_manager=self.secrets,
            parquet_writer=self.writer,
            encrypt_raw_cdc=self.settings.encrypt_raw_cdc,
        )
        eng_ctx = AccessContext(
            actor="pipeline_cdc", role="DATA_ENGINEER",
            tenant_id=self.tenant_id, purpose="transformation",
        )

        deltas_for_wh: dict[str, list[dict[str, Any]]] = {}
        pending_batches: list[tuple[DiscoveredTable, Any, str | None, list[Any]]] = []
        suspended_tables: list[str] = []
        resnapshot_tables: list[str] = []
        backlog_tables: list[str] = []
        failed_tables: dict[str, str] = {}
        event_counts = {"received": 0, "unique": 0, "duplicates": 0, "inserts": 0, "updates": 0, "deletes": 0}
        wh_res: IncrementalTransformResult | None = None

        try:
            for tbl in discovered:
                table_id = f"{connector.config.connection_id}::{tbl.table_id}"
                if not tbl.primary_keys:
                    msg = f"Keyless table '{tbl.table_name}' requires primary_keys for CDC merge (use full refresh)."
                    failed_tables[tbl.table_name] = f"ValueError: {msg}"
                    self.audit.log(
                        actor="pipeline_cdc", role="DATA_ENGINEER", layer="cdc",
                        action="table_sync_failed", resource=table_id, status="FAILED",
                        details={"error_type": "ValueError", "error": msg},
                    )
                    continue

                cp_before = self.checkpoints.get(cdc_connector.connector_id, table_id)
                cur_pos = cp_before.last_committed_position if cp_before else None
                tbl_pending_start = len(pending_batches)
                tbl_counts_snapshot = dict(event_counts)
                seen_event_ids: set[str] = set()
                try:
                    for _ in range(max_batches_per_table):
                        batch_prev_pos = cur_pos
                        res = proc.poll_and_land(
                            tbl,
                            connector.config.connection_id,
                            batch_size=batch_size,
                            commit_checkpoint=False,
                            override_from_position=cur_pos,
                        )
                        if res.resnapshot_required:
                            # Discard uncommitted batches for this table so checkpoint/status stay RESNAPSHOT_REQUIRED.
                            for _, pf_res, _, _ in pending_batches[tbl_pending_start:]:
                                self.batches.fail_batch(
                                    pf_res.batch_id,
                                    f"Aborted: source log expired for '{tbl.table_name}'",
                                    status="FAILED",
                                )
                            del pending_batches[tbl_pending_start:]
                            deltas_for_wh.pop(tbl.table_name, None)
                            event_counts = tbl_counts_snapshot
                            resnapshot_tables.append(tbl.table_name)
                            self.audit.log(
                                actor="pipeline_cdc", role="DATA_ENGINEER", layer="cdc",
                                action="resnapshot_required", resource=table_id, status="HALTED",
                            )
                            break

                        event_counts["received"] += res.received_count
                        event_counts["unique"] += res.unique_count
                        event_counts["duplicates"] += res.duplicate_count

                        if not res.events:
                            pending_batches.append((tbl, res, batch_prev_pos, []))
                            break

                        # Prevent intra-run overlap when draining multiple uncommitted batches.
                        batch_events = [ev for ev in res.events if ev.event_id not in seen_event_ids]
                        seen_event_ids.update(ev.event_id for ev in batch_events)

                        # Validate CDC ops
                        valid_events, bad_events = self.dq.validate_cdc_events(batch_events)
                        for be in bad_events:
                            self.dlq.enqueue(
                                batch_id=res.batch_id, table_id=table_id, event_id=be.event_id,
                                error_type="InvalidCDCEvent", error_message="Missing PK or required image",
                                payload=be.model_dump(),
                            )
                        if bad_events:
                            self.audit.log(
                                actor="pipeline_cdc", role="DATA_ENGINEER", layer="quality",
                                action="invalid_cdc_events_dlq", resource=table_id, status="DEAD_LETTERED",
                                details={"count": len(bad_events), "batch_id": res.batch_id},
                            )

                        # Enforce governance on BOTH before_image and after_image of every CDC event!
                        gov_events, suspended, upgraded = self.governance.govern_cdc_events(
                            eng_ctx, valid_events, primary_keys=set(tbl.primary_keys)
                        )
                        if suspended:
                            suspended_tables.append(tbl.table_name)
                            self.batches.fail_batch(
                                res.batch_id, f"Suspended: sensitivity upgrade on {upgraded}", status="FAILED"
                            )
                            self.audit.log(
                                actor="pipeline_cdc", role="DATA_ENGINEER", layer="governance",
                                action="cdc_publication_suspended", resource=table_id, status="SUSPENDED",
                                details={"upgraded_columns": upgraded},
                            )
                            # Checkpoint intentionally NOT advanced!
                            break

                        # Enforce source metadata schema types on CDC payloads (quarantine/DLQ mismatches)
                        gov_meta_cols = {
                            c["column_name"]: c for c in self.registry.get_columns(table_id)
                        }
                        cdc_type_map = {
                            c.name: dt
                            for c in tbl.columns
                            if (dt := sql_type_to_arrow(c.data_type)) is not None
                            and gov_meta_cols.get(c.name, {}).get("policy_action") not in ("TOKENIZE", "DROP")
                            and gov_meta_cols.get(c.name, {}).get("classification") not in ("PII", "PCI", "PHI", "RESTRICTED")
                        }
                        if cdc_type_map:
                            typed_events = []
                            type_bad_events = []
                            for ev in gov_events:
                                if ev.operation == "DELETE" or ev.after_image is None:
                                    typed_events.append(ev)
                                    continue
                                ok_rows, bad_rows = coerce_rows_to_arrow_types([ev.after_image], cdc_type_map)
                                if bad_rows:
                                    type_bad_events.append((ev, bad_rows[0]["_dq_failed_rules"]))
                                else:
                                    typed_events.append(ev.model_copy(update={"after_image": ok_rows[0]}))
                            for be, reason_json in type_bad_events:
                                self.dlq.enqueue(
                                    batch_id=res.batch_id, table_id=table_id, event_id=be.event_id,
                                    error_type="SchemaTypeMismatch", error_message=f"Type mismatch: {reason_json}",
                                    payload=be.model_dump(),
                                )
                            if type_bad_events:
                                self.audit.log(
                                    actor="pipeline_cdc", role="DATA_ENGINEER", layer="quality",
                                    action="invalid_cdc_events_dlq", resource=table_id, status="DEAD_LETTERED",
                                    details={"count": len(type_bad_events), "batch_id": res.batch_id, "reason": "SchemaTypeMismatch"},
                                )
                            gov_events = typed_events

                        # Build minimal delta rows for incremental star-schema update
                        delta_rows = deltas_for_wh.setdefault(tbl.table_name, [])
                        for ev in gov_events:
                            if ev.operation == "DELETE":
                                row = dict(ev.before_image or ev.primary_key)
                                row["_is_deleted"] = True
                                row["_cdc_event_ts"] = ev.event_timestamp
                                row["_cdc_pos"] = ev.source_position
                                delta_rows.append(row)
                            else:
                                if ev.operation == "UPDATE" and pk_change_parts(
                                    ev.before_image, ev.after_image, ev.primary_key, tbl.primary_keys
                                ) is not None:
                                    del_row = dict(ev.before_image or {})
                                    del_row["_is_deleted"] = True
                                    del_row["_cdc_event_ts"] = ev.event_timestamp
                                    del_row["_cdc_pos"] = ev.source_position
                                    delta_rows.append(del_row)
                                row = dict(ev.after_image or {})
                                row["_is_deleted"] = False
                                row["_cdc_event_ts"] = ev.event_timestamp
                                row["_cdc_pos"] = ev.source_position
                                delta_rows.append(row)

                        pending_batches.append((tbl, res, batch_prev_pos, gov_events))
                        cur_pos = res.end_position
                        if not res.has_more:
                            break
                    else:
                        backlog_tables.append(tbl.table_name)
                        self.audit.log(
                            actor="pipeline_cdc", role="DATA_ENGINEER", layer="cdc",
                            action="cdc_sync_backlog", resource=table_id, status="PARTIAL",
                            details={"max_batches_per_table": max_batches_per_table, "position": cur_pos},
                        )
                except Exception as tbl_exc:
                    for _, pf_res, _, _ in pending_batches[tbl_pending_start:]:
                        self.batches.fail_batch(
                            pf_res.batch_id,
                            f"Table sync failed: {type(tbl_exc).__name__}: {tbl_exc}",
                            status="FAILED",
                        )
                    del pending_batches[tbl_pending_start:]
                    deltas_for_wh.pop(tbl.table_name, None)
                    event_counts = tbl_counts_snapshot
                    err_str = f"{type(tbl_exc).__name__}: {tbl_exc}"
                    failed_tables[tbl.table_name] = err_str
                    self.audit.log(
                        actor="pipeline_cdc", role="DATA_ENGINEER", layer="cdc",
                        action="table_sync_failed", resource=table_id, status="FAILED",
                        details={"error_type": type(tbl_exc).__name__, "error": str(tbl_exc)[:300]},
                    )
                    continue

            # Publish warehouse BEFORE merging Silver / committing CDC checkpoints so failures leave
            # Silver, warehouse, processed_events, and checkpoints clean for idempotent retry.
            if deltas_for_wh and self._spec_path.exists():
                spec = self.load_star_schema_spec()
                wh_res = self.warehouse.apply_source_deltas(
                    spec, deltas_for_wh, full_rebuild=False, soft_delete_facts=soft_delete_facts
                )

            pending_lineage: list[tuple[Any, str | None, dict[str, Any] | None]] = []
            for pf_tbl, pf_res, pf_prev_pos, gov_events in pending_batches:
                if not pf_res.events:
                    pending_lineage.append((pf_res, pf_prev_pos, None))
                    continue
                table_id = f"{connector.config.connection_id}::{pf_tbl.table_id}"
                merge_res = self.merge.apply_cdc_events(
                    pf_tbl.table_name, gov_events, batch_id=pf_res.batch_id,
                    primary_keys=pf_tbl.primary_keys, soft_delete=True,
                    position_sort_key=cdc_connector.position_sort_key,
                )
                event_counts["inserts"] += merge_res.inserts_applied
                event_counts["updates"] += merge_res.updates_applied
                event_counts["deletes"] += merge_res.deletes_applied
                pending_lineage.append(
                    (
                        pf_res,
                        pf_prev_pos,
                        {
                            "source_ref": f"cdc:{table_id}",
                            "target_ref": f"processed:{pf_tbl.table_name}",
                            "metadata": {
                                "batch_id": pf_res.batch_id,
                                "inserts": merge_res.inserts_applied,
                                "updates": merge_res.updates_applied,
                                "deletes": merge_res.deletes_applied,
                            },
                        },
                    )
                )
        except Exception as exc:
            for _, pf_res, _, _ in pending_batches:
                self.batches.fail_batch(
                    pf_res.batch_id,
                    f"CDC sync failed before checkpoint commit: {type(exc).__name__}: {exc}",
                    status="FAILED",
                )
            raise

        for pf_res, pf_prev_pos, lineage_meta in pending_lineage:
            proc.finalize_batch(
                result=pf_res,
                connection_id=connector.config.connection_id,
                expected_previous_position=pf_prev_pos,
            )
            if lineage_meta is not None:
                self.lineage.record(
                    run_id=run_id,
                    source_ref=lineage_meta["source_ref"],
                    target_ref=lineage_meta["target_ref"],
                    operation="CDC_INCREMENTAL_MERGE",
                    metadata=lineage_meta["metadata"],
                )

        # Advance shared replication slot ONLY after all durable commits, and only as far as
        # the slowest table sharing this connector/slot has durably committed.
        advance_fn = getattr(cdc_connector, "advance_slot", None)
        if callable(advance_fn) and discovered:
            all_cps = [
                c for c in self.checkpoints.list_all()
                if c.connector_id == cdc_connector.connector_id
            ]
            cp_by_table = {c.table_id: c for c in all_cps}
            slot_table_ids = set(cp_by_table.keys()) | {
                f"{connector.config.connection_id}::{t.table_id}" for t in discovered
            }
            slot_positions: list[str] = []
            can_advance = True
            for tid in slot_table_ids:
                rec = cp_by_table.get(tid)
                if (
                    rec is None
                    or rec.last_committed_position is None
                    or rec.processing_status in ("RESNAPSHOT_REQUIRED", "RESNAPSHOT_IN_PROGRESS")
                ):
                    can_advance = False
                    break
                slot_positions.append(rec.last_committed_position)
            if can_advance and slot_positions:
                min_pos = min(slot_positions, key=cdc_connector.position_sort_key)
                advance_fn(min_pos)

        if wh_res is not None:
            self.lineage.record(
                run_id=run_id, source_ref=f"processed:{sorted(deltas_for_wh)}",
                target_ref=f"analytics:v{wh_res.snapshot.version}", operation="INCREMENTAL_STAR_SCHEMA",
                metadata={"rebuilt_dims": wh_res.rebuilt_dimensions, "rebuilt_facts": wh_res.rebuilt_facts,
                          "scd2_new_versions": wh_res.scd2_new_versions},
            )

        return {
            "run_id": run_id,
            "events": event_counts,
            "suspended_tables": suspended_tables,
            "resnapshot_tables": resnapshot_tables,
            "failed_tables": failed_tables,
            "has_backlog": bool(backlog_tables),
            "backlog_tables": backlog_tables,
            "warehouse_update": wh_res.model_dump() if wh_res else None,
        }

    def design_and_build_warehouse(
        self,
        *,
        full_rebuild: bool = True,
        reset_history: bool = False,
        project_name: str = "AutomatedBI",
    ) -> dict[str, Any]:
        with file_lock(self.paths.lock_file):
            return self._design_and_build_warehouse_locked(
                full_rebuild=full_rebuild,
                reset_history=reset_history,
                project_name=project_name,
            )

    def _design_and_build_warehouse_locked(
        self,
        *,
        full_rebuild: bool = True,
        reset_history: bool = False,
        project_name: str = "AutomatedBI",
    ) -> dict[str, Any]:
        run_id = f"run_model_{uuid.uuid4().hex[:10]}"
        prev_ver = self.load_star_schema_spec().model_version if self._spec_path.exists() else 0
        spec, val = self.designer.design_and_validate(model_version=prev_ver + 1)
        self._spec_path.write_text(spec.model_dump_json(indent=2), encoding="utf-8")

        # Load governed processed tables into initial star schema build
        source_deltas: dict[str, list[dict[str, Any]]] = {}
        for meta in self.registry.list_tables():
            if meta.get("governance_status", "APPROVED").startswith("SUSPENDED"):
                continue
            tname = meta["table_name"]
            tdir = self.paths.processed_table_dir(tname)
            if tdir.exists():
                df = self.reader.read_directory_polars(tdir)
                if not df.is_empty():
                    source_deltas[tname] = df.to_dicts()

        wh_res = self.warehouse.apply_source_deltas(
            spec, source_deltas, full_rebuild=full_rebuild, reset_history=reset_history
        )
        pbip_res: PBIPBuildResult = self.pbip.generate(spec, project_name=project_name)

        self.lineage.record(
            run_id=run_id, source_ref="processed:*",
            target_ref=f"analytics:v{wh_res.snapshot.version}", operation="STAR_SCHEMA_BUILD",
            metadata={"model_version": spec.model_version, "generated_by": spec.generated_by},
        )
        self.lineage.record(
            run_id=run_id, source_ref=f"analytics:v{wh_res.snapshot.version}",
            target_ref=f"powerbi:{pbip_res.project_name}", operation="PBIP_GENERATION",
            metadata={"pbip_path": pbip_res.pbip_path, "valid": pbip_res.validation.valid},
        )
        self.audit.log(
            actor="ai_modeling_agent", role="AI_AGENT", layer="modeling",
            action="build_warehouse_and_pbip", resource=project_name,
            status="SUCCESS" if pbip_res.validation.valid else "INVALID",
            details={"warehouse_version": wh_res.snapshot.version, "pbip_valid": pbip_res.validation.valid},
        )
        return {
            "spec": spec.model_dump(),
            "spec_validation": val.model_dump(),
            "warehouse": wh_res.model_dump(),
            "pbip": pbip_res.model_dump(),
        }

    def load_star_schema_spec(self) -> StarSchemaSpec:
        return StarSchemaSpec.model_validate_json(self._spec_path.read_text(encoding="utf-8"))

    def forecast_demand(
        self,
        fact_table: str | None = None,
        *,
        date_column: str | None = None,
        value_column: str | None = None,
        horizon: int = 6,
    ) -> DemandForecastResult:
        spec = self.load_star_schema_spec()
        if not spec.facts:
            raise ValueError("No fact tables found in star schema spec for forecasting.")
        if fact_table is None:
            fact = spec.facts[0]
        else:
            fact = next((f for f in spec.facts if f.name == fact_table), None)
            if fact is None:
                available = ", ".join(f.name for f in spec.facts)
                raise ValueError(
                    f"Unknown fact table '{fact_table}'. Available fact tables: {available}."
                )
        df = self.publisher.load_current_table(fact.name)
        d_col = date_column or fact.date_column
        v_col = value_column or (fact.numeric_columns[0] if fact.numeric_columns else None)
        if not d_col or not v_col:
            raise ValueError(f"Fact '{fact.name}' lacks a date or numeric measure column for forecasting.")
        return self.forecaster.forecast(df, date_column=d_col, value_column=v_col, horizon=horizon)
