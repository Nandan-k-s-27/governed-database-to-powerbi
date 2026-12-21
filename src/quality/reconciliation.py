"""Batch & CDC reconciliation checks."""

from __future__ import annotations

from pydantic import BaseModel


class ReconciliationResult(BaseModel):
    balanced: bool
    expected_count: int
    actual_count: int
    delta: int
    message: str


class Reconciler:
    """Verifies snapshot counts and CDC delta balance equations."""

    @staticmethod
    def reconcile_snapshot(source_count: int, loaded_count: int, quarantined_count: int = 0) -> ReconciliationResult:
        actual_total = loaded_count + quarantined_count
        delta = actual_total - source_count
        ok = delta == 0
        return ReconciliationResult(
            balanced=ok,
            expected_count=source_count,
            actual_count=actual_total,
            delta=delta,
            message="OK" if ok else f"Snapshot mismatch: expected {source_count}, got {actual_total} (loaded={loaded_count}, quarantined={quarantined_count}).",
        )

    @staticmethod
    def reconcile_cdc_delta(
        previous_count: int,
        inserts: int,
        deletes: int,
        new_count: int,
    ) -> ReconciliationResult:
        expected = previous_count + inserts - deletes
        delta = new_count - expected
        ok = delta == 0
        return ReconciliationResult(
            balanced=ok,
            expected_count=expected,
            actual_count=new_count,
            delta=delta,
            message="OK" if ok else f"CDC delta mismatch: expected {expected} ({previous_count}+{inserts}-{deletes}), got {new_count}.",
        )
