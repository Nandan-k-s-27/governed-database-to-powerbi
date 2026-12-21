"""Memory-aware batch executor with bounded concurrency, backpressure, retries, and DLQ."""

from __future__ import annotations

import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Callable, Sequence, TypeVar

from src.config.settings import BatchSettings
from .batch_manager import BatchManager
from .dead_letter import DeadLetterQueue
from .retry_manager import RetryManager

T = TypeVar("T")
R = TypeVar("R")


class BatchExecutor:
    """Runs independent table tasks in parallel while preserving per-table sequential order."""

    def __init__(
        self,
        settings: BatchSettings,
        batch_manager: BatchManager,
        dlq: DeadLetterQueue | None = None,
    ) -> None:
        self.settings = settings
        self.batch_manager = batch_manager
        self.dlq = dlq
        self.retry = RetryManager(
            max_retries=settings.max_retries,
            base_delay_sec=settings.retry_base_delay_sec,
            max_delay_sec=settings.retry_max_delay_sec,
        )
        # Backpressure semaphore bounds in-flight batches simultaneously
        self._semaphore = threading.BoundedSemaphore(settings.max_concurrency)

    def run_with_retry(
        self,
        batch_id: str,
        table_id: str,
        fn: Callable[[], R],
        *,
        dlq_payload: dict | None = None,
    ) -> R:
        with self._semaphore:
            def _on_retry(attempt: int, exc: Exception) -> None:
                self.batch_manager.record_retry(batch_id, attempt, f"{type(exc).__name__}: {exc}")

            try:
                result, retries = self.retry.execute(fn, on_retry=_on_retry)
                if retries > 0:
                    self.batch_manager.record_retry(batch_id, retries, "Recovered after retry")
                return result
            except Exception as exc:
                self.batch_manager.fail_batch(
                    batch_id,
                    f"{type(exc).__name__}: {exc}",
                    retry_count=self.settings.max_retries,
                    status="DEAD_LETTERED" if self.dlq else "FAILED",
                )
                if self.dlq is not None:
                    self.dlq.enqueue(
                        batch_id=batch_id,
                        table_id=table_id,
                        error_type=type(exc).__name__,
                        error_message=str(exc),
                        payload=dlq_payload,
                        retry_count=self.settings.max_retries,
                    )
                raise

    def map_independent_levels(
        self,
        levels: Sequence[list[T]],
        worker: Callable[[T], R],
    ) -> list[R]:
        """Execute topological levels sequentially; items within the same level run bounded-parallel."""
        results: list[R] = []
        for level in levels:
            if len(level) <= 1 or self.settings.max_concurrency <= 1:
                for item in level:
                    results.append(worker(item))
            else:
                with ThreadPoolExecutor(max_workers=min(self.settings.max_concurrency, len(level))) as pool:
                    futures = {pool.submit(worker, item): item for item in level}
                    for fut in as_completed(futures):
                        results.append(fut.result())
        return results
