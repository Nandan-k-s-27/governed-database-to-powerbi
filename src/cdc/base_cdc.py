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


def pk_change_parts(
    before_image: dict[str, Any] | None,
    after_image: dict[str, Any] | None,
    primary_key: dict[str, Any],
    primary_keys: list[str],
) -> tuple[dict[str, Any], dict[str, Any]] | None:
    """Return (old_pk, new_pk) when an UPDATE modifies any primary key column, else None."""
    if not primary_keys or before_image is None:
        return None
    if not all(k in before_image for k in primary_keys):
        return None
    old_pk = {k: before_image[k] for k in primary_keys}
    if after_image is not None and all(k in after_image for k in primary_keys):
        new_pk = {k: after_image[k] for k in primary_keys}
    elif all(k in primary_key for k in primary_keys):
        new_pk = {k: primary_key[k] for k in primary_keys}
    else:
        return None
    return (old_pk, new_pk) if old_pk != new_pk else None


def expand_pk_change_events(events: list[CDCEvent], primary_keys: list[str]) -> list[CDCEvent]:
    """Expand any UPDATE that changes a primary key into DELETE(old_pk) + INSERT(new_pk)."""
    out: list[CDCEvent] = []
    for ev in events:
        if ev.operation == "UPDATE":
            changed = pk_change_parts(ev.before_image, ev.after_image, ev.primary_key, primary_keys)
            if changed is not None:
                old_pk, new_pk = changed
                out.append(
                    CDCEvent(
                        event_id=make_event_id(
                            tenant_id=ev.tenant_id,
                            connection_id=ev.connection_id,
                            table_id=ev.table_id,
                            source_position=ev.source_position,
                            source_tx_id=ev.source_tx_id,
                            sequence_number=ev.sequence_number,
                            operation="DELETE",
                            primary_key=old_pk,
                        ),
                        tenant_id=ev.tenant_id,
                        database_id=ev.database_id,
                        connection_id=ev.connection_id,
                        table_name=ev.table_name,
                        table_id=ev.table_id,
                        primary_key=old_pk,
                        operation="DELETE",
                        before_image=ev.before_image,
                        after_image=None,
                        source_tx_id=ev.source_tx_id,
                        source_position=ev.source_position,
                        event_timestamp=ev.event_timestamp,
                        extraction_timestamp=ev.extraction_timestamp,
                        sequence_number=ev.sequence_number,
                    )
                )
                out.append(
                    CDCEvent(
                        event_id=make_event_id(
                            tenant_id=ev.tenant_id,
                            connection_id=ev.connection_id,
                            table_id=ev.table_id,
                            source_position=ev.source_position,
                            source_tx_id=ev.source_tx_id,
                            sequence_number=ev.sequence_number,
                            operation="INSERT",
                            primary_key=new_pk,
                        ),
                        tenant_id=ev.tenant_id,
                        database_id=ev.database_id,
                        connection_id=ev.connection_id,
                        table_name=ev.table_name,
                        table_id=ev.table_id,
                        primary_key=new_pk,
                        operation="INSERT",
                        before_image=None,
                        after_image=ev.after_image,
                        source_tx_id=ev.source_tx_id,
                        source_position=ev.source_position,
                        event_timestamp=ev.event_timestamp,
                        extraction_timestamp=ev.extraction_timestamp,
                        sequence_number=ev.sequence_number,
                    )
                )
                continue
        out.append(ev)
    return out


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

    def normalize_position(self, position: str | None) -> str:
        """Normalize initial/legacy position strings for this connector."""
        return "0" if position is None else str(position)

    def position_sort_key(self, position: str) -> tuple:
        """Override for hex LSN or binlog file:offset ordering."""
        try:
            return (0, int(position))
        except (TypeError, ValueError):
            return (1, str(position))
