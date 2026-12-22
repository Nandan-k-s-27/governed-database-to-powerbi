"""Centralized configuration and tenant-isolated storage path management."""

from __future__ import annotations

import os
import re
from pathlib import Path
from pydantic import BaseModel, Field, field_validator


_TENANT_ID_RE = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$")
_SAFE_NAME_RE = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}$")


def validate_tenant_id(tenant_id: str) -> str:
    """Prevent path traversal and enforce deterministic tenant IDs."""
    if not _TENANT_ID_RE.match(tenant_id):
        raise ValueError(
            f"Invalid tenant_id '{tenant_id}'. Use 1-64 alphanumeric, '_' or '-' characters."
        )
    return tenant_id


def validate_identifier(name: str, label: str = "identifier") -> str:
    """Validate table/schema/dataset names used in filesystem paths."""
    if not _SAFE_NAME_RE.match(name) or ".." in name:
        raise ValueError(f"Invalid {label} '{name}'.")
    return name


class ParquetSettings(BaseModel):
    compression: str = Field(default="zstd")
    compression_level: int = Field(default=3, ge=1, le=22)
    row_group_size: int = Field(default=100_000, ge=1_000)
    target_file_size_mb: float = Field(default=64.0, gt=0.1)
    small_file_threshold_mb: float = Field(default=4.0, gt=0.01)
    compaction_min_files: int = Field(default=4, ge=2)


class BatchSettings(BaseModel):
    default_batch_size: int = Field(default=5_000, ge=1)
    max_batch_size: int = Field(default=100_000, ge=100)
    max_memory_mb: int = Field(default=512, ge=64)
    max_concurrency: int = Field(default=2, ge=1, le=16)
    max_retries: int = Field(default=3, ge=0, le=10)
    retry_base_delay_sec: float = Field(default=0.1, ge=0.01)
    retry_max_delay_sec: float = Field(default=10.0, ge=0.1)


class DuckDBSettings(BaseModel):
    memory_limit: str = Field(default="1GB")
    threads: int = Field(default=2, ge=1, le=32)
    temp_directory_name: str = Field(default="_duckdb_tmp")


class RetentionSettings(BaseModel):
    raw_cdc_retention_days: int = Field(default=30, ge=1)
    raw_snapshot_keep_versions: int = Field(default=3, ge=1)
    analytics_keep_versions: int = Field(default=5, ge=1)
    quarantine_retention_days: int = Field(default=90, ge=1)


class AISettings(BaseModel):
    provider: str = Field(default_factory=lambda: os.getenv("DB2PBIP_AI_PROVIDER", "offline"))
    model: str = Field(default_factory=lambda: os.getenv("DB2PBIP_AI_MODEL", ""))
    ollama_base_url: str = Field(
        default_factory=lambda: os.getenv("OLLAMA_BASE_URL", "http://127.0.0.1:11434")
    )
    timeout_sec: float = Field(default=30.0, gt=1.0)
    max_sample_rows: int = Field(default=5, ge=0, le=20)
    allow_raw_pii: bool = Field(default=False)

    @field_validator("allow_raw_pii")
    @classmethod
    def _forbid_raw_pii(cls, value: bool) -> bool:
        if value:
            raise ValueError("Sending raw PII to AI models is strictly forbidden.")
        return False


class PlatformSettings(BaseModel):
    storage_root: Path = Field(
        default_factory=lambda: Path(os.getenv("DB2PBIP_STORAGE_ROOT", "storage")).resolve()
    )
    parquet: ParquetSettings = Field(default_factory=ParquetSettings)
    batch: BatchSettings = Field(default_factory=BatchSettings)
    duckdb: DuckDBSettings = Field(default_factory=DuckDBSettings)
    retention: RetentionSettings = Field(default_factory=RetentionSettings)
    ai: AISettings = Field(default_factory=AISettings)
    encrypt_raw_cdc: bool = Field(default=True)

    def tenant_paths(self, tenant_id: str) -> TenantPaths:
        return TenantPaths(self.storage_root, validate_tenant_id(tenant_id))


class TenantPaths:
    """Strictly isolated filesystem layout for a single tenant."""

    def __init__(self, storage_root: Path, tenant_id: str) -> None:
        self.storage_root = Path(storage_root).resolve()
        self.tenant_id = validate_tenant_id(tenant_id)
        self.root = (self.storage_root / self.tenant_id).resolve()
        # Guard against any symlink/path escape
        if self.storage_root not in self.root.parents:
            raise ValueError("Tenant path escapes configured storage_root.")

        self.raw = self.root / "raw"
        self.raw_snapshots = self.raw / "snapshots"
        self.raw_cdc_events = self.raw / "cdc_events"
        self.raw_manifests = self.raw / "manifests"

        self.processed = self.root / "processed"
        self.quarantine = self.processed / "_quarantine"
        self.dead_letter = self.processed / "_dead_letter"

        self.analytics = self.root / "analytics"
        self.analytics_current_pointer = self.analytics / "_current.json"

        self.metadata = self.root / "metadata"
        self.control_plane_db = self.metadata / "control_plane.db"
        self.lock_file = self.metadata / ".tenant.lock"
        self.schema_versions = self.metadata / "schema_versions"
        self.governance_policies = self.metadata / "governance_policies.json"
        self.audit_log = self.metadata / "audit.jsonl"
        self.lineage_log = self.metadata / "lineage.jsonl"
        self.duckdb_tmp = self.metadata / "_duckdb_tmp"
        self.analytics_db = self.metadata / "warehouse.duckdb"

        self.powerbi = self.root / "powerbi"

    def ensure_dirs(self) -> None:
        for path in (
            self.raw_snapshots,
            self.raw_cdc_events,
            self.raw_manifests,
            self.processed,
            self.quarantine,
            self.dead_letter,
            self.analytics,
            self.metadata,
            self.schema_versions,
            self.duckdb_tmp,
            self.powerbi,
        ):
            path.mkdir(parents=True, exist_ok=True)

    def raw_snapshot_dir(self, table_name: str) -> Path:
        return self.raw_snapshots / validate_identifier(table_name, "table_name")

    def raw_cdc_dir(self, table_name: str) -> Path:
        return self.raw_cdc_events / validate_identifier(table_name, "table_name")

    def processed_table_dir(self, table_name: str) -> Path:
        return self.processed / validate_identifier(table_name, "table_name")

    def quarantine_table_dir(self, table_name: str) -> Path:
        return self.quarantine / validate_identifier(table_name, "table_name")

    def analytics_table_dir(self, table_name: str) -> Path:
        return self.analytics / validate_identifier(table_name, "table_name")
