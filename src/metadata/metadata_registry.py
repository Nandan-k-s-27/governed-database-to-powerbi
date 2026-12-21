"""Persistent metadata registry storing table/column lineage, fingerprints, and drift."""

from __future__ import annotations

import json
from typing import Any

from src.config.control_plane import ControlPlaneDB, utc_now_iso
from src.connectors.base_connector import ConnectionConfig, DiscoveredTable
from .schema_fingerprint import (
    SchemaDriftReport,
    canonical_schema_dict,
    compare_schemas,
)


class MetadataRegistry:
    """Tenant-scoped metadata registry backed by ControlPlaneDB."""

    def __init__(self, control_plane: ControlPlaneDB, tenant_id: str) -> None:
        self.cp = control_plane
        self.tenant_id = tenant_id

    def register_connection(self, config: ConnectionConfig, status: str = "registered") -> None:
        now = utc_now_iso()
        # Note: config has NO password field — only password_secret_ref.
        with self.cp.transaction() as conn:
            conn.execute(
                """
                INSERT INTO connections (
                    connection_id, tenant_id, name, dialect, host, port,
                    database_name, username, password_secret_ref, read_only,
                    cdc_mode, options_json, status, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(connection_id) DO UPDATE SET
                    name = excluded.name,
                    dialect = excluded.dialect,
                    host = excluded.host,
                    port = excluded.port,
                    database_name = excluded.database_name,
                    username = excluded.username,
                    password_secret_ref = excluded.password_secret_ref,
                    read_only = excluded.read_only,
                    cdc_mode = excluded.cdc_mode,
                    options_json = excluded.options_json,
                    status = excluded.status,
                    updated_at = excluded.updated_at
                """,
                (
                    config.connection_id,
                    self.tenant_id,
                    config.name,
                    config.dialect,
                    config.host,
                    config.port,
                    config.database_name,
                    config.username,
                    config.password_secret_ref,
                    int(config.read_only),
                    config.cdc_mode,
                    json.dumps(config.options, sort_keys=True),
                    status,
                    now,
                    now,
                ),
            )

    def update_connection_health(self, connection_id: str, healthy: bool) -> None:
        now = utc_now_iso()
        with self.cp.transaction() as conn:
            conn.execute(
                """
                UPDATE connections
                SET status = ?, last_health_check = ?, updated_at = ?
                WHERE connection_id = ? AND tenant_id = ?
                """,
                ("healthy" if healthy else "unhealthy", now, now, connection_id, self.tenant_id),
            )

    def list_connections(self) -> list[dict[str, Any]]:
        with self.cp.read() as conn:
            rows = conn.execute(
                "SELECT * FROM connections WHERE tenant_id = ? ORDER BY connection_id",
                (self.tenant_id,),
            ).fetchall()
            return [dict(r) for r in rows]

    def register_discovered_table(
        self, connection_id: str, table: DiscoveredTable
    ) -> SchemaDriftReport:
        now = utc_now_iso()
        table_id = f"{connection_id}::{table.table_id}"
        new_canonical = canonical_schema_dict(table)

        with self.cp.transaction() as conn:
            prev_row = conn.execute(
                "SELECT dataset_version, schema_fingerprint, governance_status FROM metadata_tables WHERE table_id = ?",
                (table_id,),
            ).fetchone()
            old_schema = None
            prev_version = 0
            gov_status = "APPROVED"
            if prev_row:
                prev_version = int(prev_row["dataset_version"])
                gov_status = prev_row["governance_status"]
                snap = conn.execute(
                    """
                    SELECT schema_json FROM schema_snapshots
                    WHERE table_id = ? ORDER BY snapshot_id DESC LIMIT 1
                    """,
                    (table_id,),
                ).fetchone()
                if snap:
                    old_schema = json.loads(snap["schema_json"])

            drift = compare_schemas(table_id, old_schema, table)
            new_version = prev_version + 1 if (prev_row is None or drift.drift_class != "NONE") else prev_version
            if drift.requires_publication_halt:
                gov_status = "SUSPENDED_SCHEMA_BREAK"

            conn.execute(
                """
                INSERT INTO metadata_tables (
                    table_id, tenant_id, connection_id, database_name, schema_name,
                    table_name, primary_keys_json, foreign_keys_json,
                    unique_constraints_json, indexes_json, estimated_row_count,
                    estimated_size_bytes, available_cdc_mechanism, cdc_config_json,
                    extraction_strategy, timestamp_column, schema_fingerprint,
                    dataset_version, governance_status, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(table_id) DO UPDATE SET
                    primary_keys_json = excluded.primary_keys_json,
                    foreign_keys_json = excluded.foreign_keys_json,
                    unique_constraints_json = excluded.unique_constraints_json,
                    indexes_json = excluded.indexes_json,
                    estimated_row_count = excluded.estimated_row_count,
                    estimated_size_bytes = excluded.estimated_size_bytes,
                    available_cdc_mechanism = excluded.available_cdc_mechanism,
                    cdc_config_json = excluded.cdc_config_json,
                    extraction_strategy = excluded.extraction_strategy,
                    timestamp_column = excluded.timestamp_column,
                    schema_fingerprint = excluded.schema_fingerprint,
                    dataset_version = excluded.dataset_version,
                    governance_status = excluded.governance_status,
                    updated_at = excluded.updated_at
                """,
                (
                    table_id,
                    self.tenant_id,
                    connection_id,
                    table.database_name,
                    table.schema_name,
                    table.table_name,
                    json.dumps(table.primary_keys),
                    json.dumps([fk.model_dump() for fk in table.foreign_keys]),
                    json.dumps(table.unique_constraints),
                    json.dumps([ix.model_dump() for ix in table.indexes]),
                    table.estimated_row_count,
                    table.estimated_size_bytes,
                    table.cdc_capability.mechanism,
                    json.dumps(table.cdc_capability.details),
                    table.extraction_strategy,
                    table.timestamp_column,
                    drift.new_fingerprint,
                    new_version,
                    gov_status,
                    now,
                ),
            )

            # Preserve existing classifications for unchanged columns
            existing_cls = {
                r["column_name"]: dict(r)
                for r in conn.execute(
                    "SELECT * FROM metadata_columns WHERE table_id = ?", (table_id,)
                ).fetchall()
            }
            conn.execute("DELETE FROM metadata_columns WHERE table_id = ?", (table_id,))
            for col in table.columns:
                prev_c = existing_cls.get(col.name, {})
                conn.execute(
                    """
                    INSERT INTO metadata_columns (
                        table_id, column_name, ordinal_position, data_type, nullable,
                        is_primary_key, is_foreign_key, fk_target, classification,
                        sensitivity_level, pii_entities_json, policy_action
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        table_id,
                        col.name,
                        col.ordinal_position,
                        col.data_type,
                        int(col.nullable),
                        int(col.is_primary_key),
                        int(col.is_foreign_key),
                        col.fk_target,
                        prev_c.get("classification", "UNCLASSIFIED"),
                        prev_c.get("sensitivity_level", "LOW"),
                        prev_c.get("pii_entities_json", "[]"),
                        prev_c.get("policy_action", "ALLOW"),
                    ),
                )

            if prev_row is None or drift.drift_class != "NONE":
                conn.execute(
                    """
                    INSERT INTO schema_snapshots (
                        tenant_id, table_id, dataset_version, schema_fingerprint,
                        drift_class, changes_json, schema_json, status, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        self.tenant_id,
                        table_id,
                        new_version,
                        drift.new_fingerprint,
                        drift.drift_class,
                        json.dumps([c.model_dump() for c in drift.changes]),
                        json.dumps(new_canonical, sort_keys=True),
                        "HALTED" if drift.requires_publication_halt else "APPLIED",
                        now,
                    ),
                )
        return drift

    def set_governance_status(self, table_id: str, status: str) -> None:
        with self.cp.transaction() as conn:
            conn.execute(
                "UPDATE metadata_tables SET governance_status = ?, updated_at = ? WHERE table_id = ?",
                (status, utc_now_iso(), table_id),
            )

    def mark_extracted(self, table_id: str) -> None:
        now = utc_now_iso()
        with self.cp.transaction() as conn:
            conn.execute(
                "UPDATE metadata_tables SET last_successful_extract = ?, updated_at = ? WHERE table_id = ?",
                (now, now, table_id),
            )

    def update_column_governance(
        self,
        table_id: str,
        column_name: str,
        classification: str,
        sensitivity_level: str,
        pii_entities: list[str],
        policy_action: str,
    ) -> str | None:
        """Update classification and return previous classification to detect sensitivity upgrades."""
        with self.cp.transaction() as conn:
            row = conn.execute(
                "SELECT classification FROM metadata_columns WHERE table_id = ? AND column_name = ?",
                (table_id, column_name),
            ).fetchone()
            prev = row["classification"] if row else None
            conn.execute(
                """
                UPDATE metadata_columns
                SET classification = ?, sensitivity_level = ?,
                    pii_entities_json = ?, policy_action = ?
                WHERE table_id = ? AND column_name = ?
                """,
                (
                    classification,
                    sensitivity_level,
                    json.dumps(pii_entities),
                    policy_action,
                    table_id,
                    column_name,
                ),
            )
            return prev

    def list_tables(self, connection_id: str | None = None) -> list[dict[str, Any]]:
        with self.cp.read() as conn:
            if connection_id:
                rows = conn.execute(
                    "SELECT * FROM metadata_tables WHERE tenant_id = ? AND connection_id = ? ORDER BY table_id",
                    (self.tenant_id, connection_id),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM metadata_tables WHERE tenant_id = ? ORDER BY table_id",
                    (self.tenant_id,),
                ).fetchall()
            result = []
            for r in rows:
                d = dict(r)
                d["primary_keys"] = json.loads(d.pop("primary_keys_json"))
                d["foreign_keys"] = json.loads(d.pop("foreign_keys_json"))
                d["unique_constraints"] = json.loads(d.pop("unique_constraints_json"))
                d["indexes"] = json.loads(d.pop("indexes_json"))
                d["cdc_config"] = json.loads(d.pop("cdc_config_json"))
                result.append(d)
            return result

    def get_table(self, table_id: str) -> dict[str, Any] | None:
        for t in self.list_tables():
            if t["table_id"] == table_id:
                t["columns"] = self.get_columns(table_id)
                return t
        return None

    def get_columns(self, table_id: str) -> list[dict[str, Any]]:
        with self.cp.read() as conn:
            rows = conn.execute(
                "SELECT * FROM metadata_columns WHERE table_id = ? ORDER BY ordinal_position",
                (table_id,),
            ).fetchall()
            out = []
            for r in rows:
                d = dict(r)
                d["pii_entities"] = json.loads(d.pop("pii_entities_json"))
                out.append(d)
            return out

    def detect_removed_tables(self, connection_id: str, current_table_ids: set[str]) -> list[str]:
        existing = self.list_tables(connection_id=connection_id)
        removed: list[str] = []
        for t in existing:
            if t["table_id"] not in current_table_ids:
                removed.append(t["table_id"])
                self.set_governance_status(t["table_id"], "SUSPENDED_TABLE_REMOVED")
        return removed
