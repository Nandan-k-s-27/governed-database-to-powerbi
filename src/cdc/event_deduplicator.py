"""Durable event deduplication for effectively-once warehouse results."""

from __future__ import annotations

from src.config.control_plane import ControlPlaneDB, utc_now_iso
from .base_cdc import CDCEvent


class EventDeduplicator:
    """Filters already-processed CDC event identities persisted in ControlPlaneDB."""

    def __init__(self, control_plane: ControlPlaneDB, tenant_id: str) -> None:
        self.cp = control_plane
        self.tenant_id = tenant_id

    def filter_new(self, events: list[CDCEvent]) -> tuple[list[CDCEvent], int]:
        """Return (unique_unseen_events, duplicate_count)."""
        if not events:
            return [], 0

        # Intra-batch dedup preserving first occurrence in order
        seen_batch: set[str] = set()
        candidates: list[CDCEvent] = []
        dup_count = 0
        for ev in events:
            if ev.event_id in seen_batch:
                dup_count += 1
                continue
            seen_batch.add(ev.event_id)
            candidates.append(ev)

        if not candidates:
            return [], dup_count

        ids = [e.event_id for e in candidates]
        existing: set[str] = set()
        with self.cp.read() as conn:
            # Chunk query to stay well under SQLite's bind parameter limit
            for i in range(0, len(ids), 500):
                chunk = ids[i : i + 500]
                placeholders = ",".join("?" for _ in chunk)
                rows = conn.execute(
                    f"SELECT event_id FROM processed_events WHERE event_id IN ({placeholders})",
                    chunk,
                ).fetchall()
                existing.update(r["event_id"] for r in rows)

        unseen: list[CDCEvent] = []
        for ev in candidates:
            if ev.event_id in existing:
                dup_count += 1
            else:
                unseen.append(ev)
        return unseen, dup_count

    def record_processed(self, events: list[CDCEvent], batch_id: str) -> int:
        """Persist event identities after durable batch processing (idempotent INSERT OR IGNORE)."""
        if not events:
            return 0
        now = utc_now_iso()
        with self.cp.transaction() as conn:
            conn.executemany(
                """
                INSERT OR IGNORE INTO processed_events (
                    event_id, tenant_id, connection_id, table_id, batch_id,
                    source_position, tx_id, operation, event_timestamp, processed_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    (
                        ev.event_id,
                        self.tenant_id,
                        ev.connection_id,
                        ev.table_id,
                        batch_id,
                        ev.source_position,
                        ev.source_tx_id,
                        ev.operation,
                        ev.event_timestamp,
                        now,
                    )
                    for ev in events
                ],
            )
        return len(events)
