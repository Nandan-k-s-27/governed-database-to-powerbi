"""Bounded-memory DuckDB analytical engine with read-only AI mode & writer locking."""

from __future__ import annotations

import threading
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator

import duckdb
import polars as pl
import pyarrow as pa
from pydantic import BaseModel

from src.config.settings import DuckDBSettings, TenantPaths

_TENANT_WRITE_LOCKS: dict[str, threading.RLock] = {}
_LOCK_REGISTRY_GUARD = threading.Lock()


def _get_write_lock(tenant_id: str) -> threading.RLock:
    with _LOCK_REGISTRY_GUARD:
        if tenant_id not in _TENANT_WRITE_LOCKS:
            _TENANT_WRITE_LOCKS[tenant_id] = threading.RLock()
        return _TENANT_WRITE_LOCKS[tenant_id]


class QueryStats(BaseModel):
    sql_preview: str
    row_count: int
    duration_ms: float
    read_only: bool


class DuckDBEngine:
    """Per-tenant DuckDB processor enforcing memory limits, temp storage, and reader/writer isolation.

    NOTE: Local DuckDB files are NOT safe multi-writer shared server databases.
    This engine uses an in-process per-tenant write lock and opens ephemeral
    read-only/in-memory connections over published Parquet files for analytical
    and AI queries so readers never block writers or read partial batches.
    """

    def __init__(self, tenant_paths: TenantPaths, settings: DuckDBSettings | None = None) -> None:
        self.paths = tenant_paths
        self.settings = settings or DuckDBSettings()
        self.paths.duckdb_tmp.mkdir(parents=True, exist_ok=True)
        self._write_lock = _get_write_lock(tenant_paths.tenant_id)
        self.query_history: list[QueryStats] = []

    def _configure(self, conn: duckdb.DuckDBPyConnection) -> None:
        tmp_dir = str(self.paths.duckdb_tmp).replace("'", "''").replace("\\", "/")
        conn.execute(f"SET memory_limit = '{self.settings.memory_limit}';")
        conn.execute(f"SET threads = {int(self.settings.threads)};")
        conn.execute(f"SET temp_directory = '{tmp_dir}';")
        conn.execute("SET preserve_insertion_order = false;")

    @contextmanager
    def read_only_session(self) -> Iterator[duckdb.DuckDBPyConnection]:
        """Isolated in-memory DuckDB connection for safe analytical & AI queries over Parquet."""
        conn = duckdb.connect(database=":memory:")
        try:
            self._configure(conn)
            yield conn
        finally:
            conn.close()

    @contextmanager
    def writer_session(self) -> Iterator[duckdb.DuckDBPyConnection]:
        """Serialized write session for controlled warehouse transformations."""
        with self._write_lock:
            conn = duckdb.connect(database=":memory:")
            try:
                self._configure(conn)
                yield conn
            finally:
                conn.close()

    def query_parquet_arrow(
        self,
        sql: str,
        views: dict[str, Path | list[Path]] | None = None,
        *,
        params: list[Any] | None = None,
        read_only_guard: bool = True,
    ) -> tuple[pa.Table, QueryStats]:
        if read_only_guard:
            head = sql.lstrip().split(None, 1)[0].upper() if sql.strip() else ""
            if head in {"DROP", "DELETE", "UPDATE", "INSERT", "ALTER", "TRUNCATE", "COPY", "ATTACH", "EXPORT"}:
                raise PermissionError(f"Statement '{head}' blocked in read-only analytical mode.")

        t0 = time.perf_counter()
        with self.read_only_session() as conn:
            for alias, path_or_list in (views or {}).items():
                self._register_parquet_view(conn, alias, path_or_list)
            if params:
                rel = conn.execute(sql, params)
                arrow_tbl = rel.to_arrow_table()
            else:
                # Avoid DuckDB 2.x DB-API extra-copy warning
                arrow_tbl = conn.sql(sql).to_arrow_table()
        dur = round((time.perf_counter() - t0) * 1000.0, 2)
        stats = QueryStats(
            sql_preview=sql.strip().replace("\n", " ")[:160],
            row_count=arrow_tbl.num_rows,
            duration_ms=dur,
            read_only=read_only_guard,
        )
        self.query_history.append(stats)
        if len(self.query_history) > 200:
            self.query_history = self.query_history[-200:]
        return arrow_tbl, stats

    def query_parquet_polars(
        self,
        sql: str,
        views: dict[str, Path | list[Path]] | None = None,
        *,
        params: list[Any] | None = None,
        read_only_guard: bool = True,
    ) -> tuple[pl.DataFrame, QueryStats]:
        tbl, stats = self.query_parquet_arrow(
            sql, views=views, params=params, read_only_guard=read_only_guard
        )
        return pl.from_arrow(tbl), stats

    def execute_arrow_transform(
        self,
        sql: str,
        arrow_inputs: dict[str, pa.Table],
    ) -> pa.Table:
        """Execute analytical join/aggregation/merge directly over Arrow tables (zero Pandas hop)."""
        with self.writer_session() as conn:
            for name, tbl in arrow_inputs.items():
                conn.register(name, tbl)
            return conn.execute(sql).to_arrow_table()

    def _register_parquet_view(
        self,
        conn: duckdb.DuckDBPyConnection,
        alias: str,
        path_or_list: Path | list[Path],
    ) -> None:
        safe_alias = '"' + alias.replace('"', '""') + '"'
        if isinstance(path_or_list, list):
            globs = [str(p).replace("\\", "/").replace("'", "''") for p in path_or_list]
            arr_sql = "[" + ", ".join(f"'{g}'" for g in globs) + "]"
            conn.execute(f"CREATE OR REPLACE VIEW {safe_alias} AS SELECT * FROM read_parquet({arr_sql}, union_by_name=true)")
        else:
            p = Path(path_or_list)
            glob = (str(p / "**" / "*.parquet") if p.is_dir() else str(p)).replace("\\", "/").replace("'", "''")
            conn.execute(f"CREATE OR REPLACE VIEW {safe_alias} AS SELECT * FROM read_parquet('{glob}', union_by_name=true)")
