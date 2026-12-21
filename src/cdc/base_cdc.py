"""Abstract CDC connector contract, event schema, and recovery exceptions."""

from __future__ import annotations

import hashlib
import json
from abc import ABC, abstractmethod
from typing import Any, Literal

from pydantic import BaseModel, Field

from src.config.control_plane import utc_now_iso
from src.connectors.base_connector import DiscoveredTable

CDCOperation = Literal["INSERT", "UPDATE", "DELETE"]


class SourceLogExpiredError(RuntimeError):
    """Raised when source WAL/LSN/binlog/CT retention expired before checkpoint."""


class CheckpointGapError(RuntimeError):
    """Raised when a discontinuity/gap is detected between checkpoint and source events."""


def make_event_id(
    *,
    tenant_id: str,
    connection_id: str,
    table_id: str,
    source_position: str,
    operation: str,
    primary_key: dict[str, Any],
    source_tx_id: str | None = None,
    sequence_number: int = 0,
) -> str:
    """Deterministic idempotency identity for at-least-once -> effectively-once processing."""
    canonical = json.dumps(
        {
            "t": tenant_id,
            "c": connection_id,
            "tbl": table_id,
            "pos": source_position,
            "tx": source_tx_id or "",
            "seq": sequence_number,
            "op": operation,
            "pk": primary_key,
        },
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )
    return "evt_" + hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:32]


class CDCEvent(BaseModel):
    event_id: str
    tenant_id: str
    database_id: str
    connection_id: str
    table_name: str
    table_id: str
    primary_key: dict[str, Any]
    operation: CDCOperation
    before_image: dict[str, Any] | None = None
    after_image: dict[str, Any] | None = None
    source_tx_id: str | None = None
    source_position: str
    event_timestamp: str
    extraction_timestamp: str = Field(default_factory=utc_now_iso)
    sequence_number: int = 0


class CDCBatchFetch(BaseModel):
    events: list[CDCEvent] = Field(default_factory=list)
    start_position: str | None = None
    end_position: str | None = None
    has_more: bool = False


class BaseCDCConnector(ABC):
    """Pluggable CDC connector supporting snapshot position, log capture, and recovery."""

    connector_id: str
    is_native_log_cdc: bool = False

    @abstractmethod
    def capture_current_position(self) -> str: ...

    @abstractmethod
    def check_log_retention(self, table: DiscoveredTable, last_position: str) -> bool:
        """Return False if source logs expired and full resnapshot is required."""

    @abstractmethod
    def extract_changes(
        self,
        table: DiscoveredTable,
        from_position: str | None,
        batch_size: int = 5_000,
    ) -> CDCBatchFetch: ...

    def position_sort_key(self, position: str) -> tuple:
        """Override for hex LSN or binlog file:offset ordering."""
        try:
            return (0, int(position))
        except (TypeError, ValueError):
            return (1, str(position))
