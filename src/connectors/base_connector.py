"""Abstract database connector interface and discovery data models."""

from __future__ import annotations

import logging
from abc import ABC, abstractmethod
from contextlib import contextmanager
from typing import Any, Iterator, Literal

from pydantic import BaseModel, Field

from src.config.secrets import SecretsManager

logger = logging.getLogger(__name__)

DialectName = Literal["sqlserver", "postgresql", "mysql", "sqlite"]
CDCMechanism = Literal[
    "sqlserver_cdc",
    "sqlserver_change_tracking",
    "postgres_logical_replication",
    "mysql_binlog",
    "simulated_trigger_cdc",
    "timestamp_fallback",
    "none",
]
ExtractionStrategy = Literal[
    "native_cdc",
    "change_tracking",
    "logical_replication",
    "binlog_cdc",
    "simulated_trigger_cdc",
    "timestamp_incremental",
    "keyset_full_refresh",
    "full_reload",
]


class ConnectionConfig(BaseModel):
    """Tenant-scoped database connection config. Passwords are NEVER stored here."""

    connection_id: str
    tenant_id: str
    name: str
    dialect: DialectName
    host: str | None = None
    port: int | None = None
    database_name: str
    username: str | None = None
    password_secret_ref: str | None = None
    read_only: bool = True
    cdc_mode: str = "auto"
    pool_size: int = Field(default=5, ge=1, le=50)
    max_overflow: int = Field(default=5, ge=0, le=50)
    connect_timeout_sec: int = Field(default=10, ge=1, le=120)
    query_timeout_sec: int = Field(default=60, ge=1, le=600)
    ssl_mode: str | None = None
    options: dict[str, Any] = Field(default_factory=dict)


class DiscoveredColumn(BaseModel):
    name: str
    ordinal_position: int
    data_type: str
    nullable: bool = True
    default: str | None = None
    is_primary_key: bool = False
    is_foreign_key: bool = False
    fk_target: str | None = None


class DiscoveredForeignKey(BaseModel):
    name: str | None = None
    constrained_columns: list[str]
    referred_schema: str | None = None
    referred_table: str
    referred_columns: list[str]


class DiscoveredIndex(BaseModel):
    name: str | None = None
    columns: list[str]
    unique: bool = False


class CDCCapability(BaseModel):
    mechanism: CDCMechanism = "none"
    is_native_log_cdc: bool = False
    enabled: bool = False
    details: dict[str, Any] = Field(default_factory=dict)


class DiscoveredTable(BaseModel):
    database_name: str
    schema_name: str
    table_name: str
    columns: list[DiscoveredColumn]
    primary_keys: list[str] = Field(default_factory=list)
    foreign_keys: list[DiscoveredForeignKey] = Field(default_factory=list)
    unique_constraints: list[list[str]] = Field(default_factory=list)
    indexes: list[DiscoveredIndex] = Field(default_factory=list)
    estimated_row_count: int | None = None
    estimated_size_bytes: int | None = None
    cdc_capability: CDCCapability = Field(default_factory=CDCCapability)
    has_composite_pk: bool = False
    timestamp_column: str | None = None
    extraction_strategy: ExtractionStrategy = "full_reload"

    @property
    def table_id(self) -> str:
        return f"{self.schema_name}.{self.table_name}"


class DatabaseVersionInfo(BaseModel):
    dialect: str
    version: str
    server_details: dict[str, Any] = Field(default_factory=dict)


class HealthCheckResult(BaseModel):
    healthy: bool
    dialect: str
    latency_ms: float
    version: str | None = None
    read_only_enforced: bool = False
    error: str | None = None


class BaseConnector(ABC):
    """Modular, read-only database connector contract."""

    def __init__(self, config: ConnectionConfig, secrets_manager: SecretsManager | None = None) -> None:
        self.config = config
        self.secrets_manager = secrets_manager

    def _resolve_password(self) -> str | None:
        if not self.config.password_secret_ref:
            return None
        if self.secrets_manager is None:
            raise RuntimeError(
                f"Connection '{self.config.connection_id}' requires password_secret_ref "
                f"'{self.config.password_secret_ref}', but no secrets_manager was provided."
            )
        return self.secrets_manager.get_secret(
            self.config.password_secret_ref, tenant_id=self.config.tenant_id
        )

    @abstractmethod
    def health_check(self) -> HealthCheckResult: ...

    @abstractmethod
    def get_database_version(self) -> DatabaseVersionInfo: ...

    @abstractmethod
    def list_schemas(self) -> list[str]: ...

    @abstractmethod
    def discover_tables(self, schemas: list[str] | None = None) -> list[DiscoveredTable]: ...

    @abstractmethod
    def detect_cdc_capability(self, schema_name: str, table_name: str) -> CDCCapability: ...

    @abstractmethod
    def execute_read_only(
        self, sql: str, params: dict[str, Any] | None = None
    ) -> list[dict[str, Any]]: ...

    @abstractmethod
    def iter_table_batches(
        self,
        schema_name: str,
        table_name: str,
        columns: list[str],
        batch_size: int,
        order_by_columns: list[str] | None = None,
        resume_after_key: dict[str, Any] | None = None,
        filter_sql: str | None = None,
        filter_params: dict[str, Any] | None = None,
    ) -> Iterator[list[dict[str, Any]]]: ...

    @contextmanager
    @abstractmethod
    def consistent_snapshot(self) -> Iterator[Any]: ...

    @abstractmethod
    def close(self) -> None: ...
