"""Consistent snapshot coordinator for multi-table initial extractions."""

from __future__ import annotations

from contextlib import contextmanager
from typing import Any, Iterator

from src.connectors.base_connector import BaseConnector


class SnapshotManager:
    """Coordinates read-only consistent snapshot isolation when supported by source."""

    def __init__(self, connector: BaseConnector) -> None:
        self.connector = connector

    @contextmanager
    def open_consistent_snapshot(self) -> Iterator[Any]:
        with self.connector.consistent_snapshot() as snapshot_conn:
            yield snapshot_conn
