"""Configurable exponential backoff retry policy."""

from __future__ import annotations

import random
import time
from typing import Callable, TypeVar

T = TypeVar("T")

_NON_RETRYABLE = (PermissionError, ValueError, KeyError, TypeError)


class RetryManager:
    """Executes callables with bounded exponential backoff + jitter."""

    def __init__(
        self,
        max_retries: int = 3,
        base_delay_sec: float = 0.05,
        max_delay_sec: float = 5.0,
    ) -> None:
        self.max_retries = max_retries
        self.base_delay_sec = base_delay_sec
        self.max_delay_sec = max_delay_sec

    def execute(
        self,
        fn: Callable[[], T],
        *,
        on_retry: Callable[[int, Exception], None] | None = None,
        retryable_exceptions: tuple[type[BaseException], ...] = (Exception,),
    ) -> tuple[T, int]:
        attempt = 0
        while True:
            try:
                return fn(), attempt
            except _NON_RETRYABLE:
                raise
            except retryable_exceptions as exc:
                if attempt >= self.max_retries:
                    raise
                attempt += 1
                if on_retry is not None:
                    on_retry(attempt, exc)
                delay = min(self.max_delay_sec, self.base_delay_sec * (2 ** (attempt - 1)))
                jitter = random.uniform(0, delay * 0.25)
                time.sleep(delay + jitter)
