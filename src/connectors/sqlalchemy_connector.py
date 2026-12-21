"""Shared SQLAlchemy 2.x connector with pooling, retries, read-only guards, and keyset batching."""

from __future__ import annotations

import logging
import re
import time
from contextlib import contextmanager
from typing import Any, Iterator

from sqlalchemy import create_engine, event, inspect, text
from sqlalchemy.engine import Connection, Engine, URL
from sqlalchemy.exc import OperationalError, TimeoutError as SATimeoutError
from sqlalchemy.pool import NullPool, QueuePool
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

from src.config.secrets import SecretsManager
from .base_connector import (
    BaseConnector,
    CDCCapability,
    ConnectionConfig,
    DatabaseVersionInfo,
    DiscoveredColumn,
    DiscoveredForeignKey,
    DiscoveredIndex,
    DiscoveredTable,
    HealthCheckResult,
)

logger = logging.getLogger(__name__)

_TIMESTAMP_CANDIDATES = (
    "updated_at",
    "modified_at",
    "last_modified",
    "last_updated",
    "update_time",
    "updated_on",
    "modified_date",
    "row_updated_at",
    "chg_ts",
)

_SYSTEM_TABLE_PREFIXES = ("_cdc_", "sqlite_", "cdc_", "sysdiagrams")
_FORBIDDEN_WRITE_VERBS = (
    r"\b(INSERT|UPDATE|DELETE|DROP|ALTER|TRUNCATE|CREATE|MERGE|REPLACE|"
    r"ATTACH|DETACH|VACUUM|REINDEX|GRANT|REVOKE|COPY)\b"
)


def _assert_read_only_sql(sql: str, connection_id: str) -> None:
    """Reject comments/CTEs hiding write verbs, multi-statements, and writable PRAGMAs."""
    stripped = re.sub(r"/\*.*?\*/", " ", sql, flags=re.S)
    stripped = re.sub(r"--[^\r\n]*", " ", stripped).strip()
    if not stripped:
        return
    # Remove single-quoted string literals before checking verbs & semicolons
    no_strings = re.sub(r"'(?:''|[^'])*'", "''", stripped)
    body = no_strings.rstrip().rstrip(";").strip()
    if ";" in body:
        raise PermissionError(
            f"Multi-statement SQL blocked on read-only connection '{connection_id}'."
        )
    if re.search(r"\bPRAGMA\b\s+\w+\s*=", body, flags=re.I):
        raise PermissionError(
            f"Writable PRAGMA blocked on read-only connection '{connection_id}'."
        )
    match = re.search(_FORBIDDEN_WRITE_VERBS, body, flags=re.I)
    head = body.split(None, 1)[0].upper()
    if match and (head not in {"SELECT", "SHOW", "EXPLAIN", "DESCRIBE", "PRAGMA"} or head == "WITH" or match.group(1).upper() in {"INSERT", "UPDATE", "DELETE", "DROP", "ALTER", "TRUNCATE", "CREATE", "MERGE", "ATTACH", "DETACH"}):
        raise PermissionError(
            f"Write/DDL keyword '{match.group(1).upper()}' blocked on read-only connection '{connection_id}'."
        )
    if head not in {"SELECT", "WITH", "SHOW", "EXPLAIN", "DESCRIBE", "PRAGMA"}:
        raise PermissionError(
            f"Non-read statement '{head}' blocked on read-only connection '{connection_id}'."
        )


def detect_timestamp_column(
    columns: list[DiscoveredColumn], *, allow_iso_text: bool = False
) -> str | None:
    """Only accept explicit modification timestamp columns of temporal types (or ISO TEXT on SQLite)."""
    temporal_tokens = ("date", "time", "timestamp")
    text_tokens = ("text", "char", "varchar")
    by_lower = {c.name.lower(): c for c in columns}
    for candidate in _TIMESTAMP_CANDIDATES:
        col = by_lower.get(candidate)
        if not col:
            continue
        dt = col.data_type.lower()
        if any(tok in dt for tok in temporal_tokens):
            return col.name
        if allow_iso_text and any(tok in dt for tok in text_tokens):
            return col.name
    return None


class SQLAlchemyBaseConnector(BaseConnector):
    """Reusable SQLAlchemy connector implementing pooled, read-only access."""

    def __init__(self, config: ConnectionConfig, secrets_manager: SecretsManager | None = None) -> None:
        super().__init__(config, secrets_manager)
        self._engine: Engine | None = None

    def _build_url(self) -> URL:
        raise NotImplementedError

    def _build_connect_args(self) -> dict[str, Any]:
        return {}

    def _use_null_pool(self) -> bool:
        return False

    def _configure_read_only_connection(self, dbapi_conn: Any, conn_record: Any) -> None:
        """Dialect subclasses override to enforce DB-session read-only mode."""

    def _get_snapshot_isolation_sql(self) -> list[str]:
        return []

    def _version_query(self) -> str:
        return "SELECT 1"

    def _default_schema(self) -> str:
        return "public"

    def _skip_schemas(self) -> set[str]:
        return {"information_schema", "pg_catalog", "sys", "cdc", "guest", "mysql", "performance_schema"}

    def _estimate_table_stats(
        self, conn: Connection, schema_name: str, table_name: str
    ) -> tuple[int | None, int | None]:
        return None, None

    @property
    def engine(self) -> Engine:
        if self._engine is None:
            url = self._build_url()
            kwargs: dict[str, Any] = {
                "pool_pre_ping": True,
                "future": True,
                "connect_args": self._build_connect_args(),
            }
            if self._use_null_pool():
                kwargs["poolclass"] = NullPool
            else:
                kwargs["poolclass"] = QueuePool
                kwargs["pool_size"] = self.config.pool_size
                kwargs["max_overflow"] = self.config.max_overflow
                kwargs["pool_timeout"] = self.config.connect_timeout_sec
            engine = create_engine(url, **kwargs)
            if self.config.read_only:
                event.listen(engine, "connect", self._configure_read_only_connection)
            self._engine = engine
        return self._engine

    def quote_ident(self, name: str) -> str:
        return self.engine.dialect.identifier_preparer.quote(name)

    def _qualified_table(self, schema_name: str, table_name: str) -> str:
        if schema_name and self.config.dialect != "sqlite":
            return f"{self.quote_ident(schema_name)}.{self.quote_ident(table_name)}"
        return self.quote_ident(table_name)

    @retry(
        retry=retry_if_exception_type((OperationalError, SATimeoutError)),
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=0.2, min=0.2, max=4.0),
        reraise=True,
    )
    def execute_read_only(
        self, sql: str, params: dict[str, Any] | None = None
    ) -> list[dict[str, Any]]:
        if self.config.read_only:
            _assert_read_only_sql(sql, self.config.connection_id)
        with self.engine.connect() as conn:
            result = conn.execute(text(sql), params or {})
            return [dict(row._mapping) for row in result.fetchall()]

    def health_check(self) -> HealthCheckResult:
        start = time.perf_counter()
        try:
            ver = self.get_database_version()
            latency_ms = round((time.perf_counter() - start) * 1000.0, 2)
            return HealthCheckResult(
                healthy=True,
                dialect=self.config.dialect,
                latency_ms=latency_ms,
                version=ver.version,
                read_only_enforced=self.config.read_only,
            )
        except Exception as exc:
            latency_ms = round((time.perf_counter() - start) * 1000.0, 2)
            return HealthCheckResult(
                healthy=False,
                dialect=self.config.dialect,
                latency_ms=latency_ms,
                read_only_enforced=self.config.read_only,
                error=type(exc).__name__ + ": " + str(exc)[:300],
            )

    def get_database_version(self) -> DatabaseVersionInfo:
        rows = self.execute_read_only(self._version_query())
        ver = str(next(iter(rows[0].values()))) if rows else "unknown"
        return DatabaseVersionInfo(dialect=self.config.dialect, version=ver)

    def list_schemas(self) -> list[str]:
        insp = inspect(self.engine)
        schemas = insp.get_schema_names()
        skip = self._skip_schemas()
        return [s for s in schemas if s.lower() not in skip]

    def discover_tables(self, schemas: list[str] | None = None) -> list[DiscoveredTable]:
        insp = inspect(self.engine)
        target_schemas = schemas if schemas is not None else (self.list_schemas() or [self._default_schema()])
        discovered: list[DiscoveredTable] = []

        with self.engine.connect() as conn:
            for schema_name in target_schemas:
                sa_schema = None if self.config.dialect == "sqlite" else schema_name
                for table_name in insp.get_table_names(schema=sa_schema):
                    if table_name.lower().startswith(_SYSTEM_TABLE_PREFIXES):
                        continue
                    try:
                        pk_info = insp.get_pk_constraint(table_name, schema=sa_schema) or {}
                        primary_keys = list(pk_info.get("constrained_columns") or [])
                    except Exception:
                        primary_keys = []
                    pk_set = set(primary_keys)

                    try:
                        fks_raw = insp.get_foreign_keys(table_name, schema=sa_schema) or []
                    except Exception:
                        fks_raw = []
                    fk_map: dict[str, str] = {}
                    foreign_keys: list[DiscoveredForeignKey] = []
                    for fk in fks_raw:
                        c_cols = list(fk.get("constrained_columns") or [])
                        r_cols = list(fk.get("referred_columns") or [])
                        r_schema = fk.get("referred_schema") or schema_name
                        r_table = fk.get("referred_table") or ""
                        foreign_keys.append(
                            DiscoveredForeignKey(
                                name=fk.get("name"),
                                constrained_columns=c_cols,
                                referred_schema=r_schema,
                                referred_table=r_table,
                                referred_columns=r_cols,
                            )
                        )
                        for cc, rc in zip(c_cols, r_cols):
                            fk_map[cc] = f"{r_schema}.{r_table}.{rc}"

                    raw_cols = insp.get_columns(table_name, schema=sa_schema)
                    columns = [
                        DiscoveredColumn(
                            name=c["name"],
                            ordinal_position=idx,
                            data_type=str(c["type"]),
                            nullable=bool(c.get("nullable", True)),
                            default=str(c["default"]) if c.get("default") is not None else None,
                            is_primary_key=c["name"] in pk_set,
                            is_foreign_key=c["name"] in fk_map,
                            fk_target=fk_map.get(c["name"]),
                        )
                        for idx, c in enumerate(raw_cols)
                    ]

                    try:
                        raw_unique = insp.get_unique_constraints(table_name, schema=sa_schema) or []
                        unique_constraints = [list(u.get("column_names") or []) for u in raw_unique if u.get("column_names")]
                    except NotImplementedError:
                        unique_constraints = []

                    try:
                        raw_indexes = insp.get_indexes(table_name, schema=sa_schema) or []
                        indexes = [
                            DiscoveredIndex(
                                name=ix.get("name"),
                                columns=[col for col in (ix.get("column_names") or []) if col],
                                unique=bool(ix.get("unique", False)),
                            )
                            for ix in raw_indexes
                        ]
                    except Exception:
                        indexes = []

                    est_rows, est_bytes = self._estimate_table_stats(conn, schema_name, table_name)
                    cdc_cap = self.detect_cdc_capability(schema_name, table_name)
                    ts_col = detect_timestamp_column(
                        columns, allow_iso_text=(self.config.dialect == "sqlite")
                    )

                    discovered.append(
                        DiscoveredTable(
                            database_name=self.config.database_name,
                            schema_name=schema_name,
                            table_name=table_name,
                            columns=columns,
                            primary_keys=primary_keys,
                            foreign_keys=foreign_keys,
                            unique_constraints=unique_constraints,
                            indexes=indexes,
                            estimated_row_count=est_rows,
                            estimated_size_bytes=est_bytes,
                            cdc_capability=cdc_cap,
                            has_composite_pk=len(primary_keys) > 1,
                            timestamp_column=ts_col,
                        )
                    )
        return discovered

    def detect_cdc_capability(self, schema_name: str, table_name: str) -> CDCCapability:
        return CDCCapability(mechanism="none", is_native_log_cdc=False, enabled=False)

    @contextmanager
    def consistent_snapshot(self) -> Iterator[Connection]:
        """Hold a read-only consistent snapshot across related table reads where supported."""
        with self.engine.connect() as conn:
            for stmt in self._get_snapshot_isolation_sql():
                try:
                    conn.execute(text(stmt))
                except Exception as exc:
                    logger.warning("Snapshot isolation statement failed (%s): %s", stmt, exc)
            tx = conn.begin()
            try:
                yield conn
                tx.commit()
            except Exception:
                tx.rollback()
                raise

    def count_table_rows(
        self,
        schema_name: str,
        table_name: str,
        *,
        filter_sql: str | None = None,
        filter_params: dict[str, Any] | None = None,
        conn: Connection | None = None,
    ) -> int:
        """Return exact source COUNT(*) inside the given connection/snapshot."""
        qtable = self._qualified_table(schema_name, table_name)
        where_sql = f" WHERE ({filter_sql})" if filter_sql else ""
        sql = f"SELECT COUNT(*) FROM {qtable}{where_sql}"
        params = dict(filter_params or {})
        if conn is not None:
            row = conn.execute(text(sql), params).fetchone()
        else:
            with self.engine.connect() as own_conn:
                row = own_conn.execute(text(sql), params).fetchone()
        return int(row[0]) if row is not None and row[0] is not None else 0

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
        conn: Connection | None = None,
    ) -> Iterator[list[dict[str, Any]]]:
        """Bounded-memory extraction using keyset pagination (or OFFSET fallback when keyless)."""
        qtable = self._qualified_table(schema_name, table_name)
        qcols = ", ".join(self.quote_ident(c) for c in columns)
        key_cols = [c for c in (order_by_columns or []) if c in columns]

        def _run(active_conn: Connection) -> Iterator[list[dict[str, Any]]]:
            def _yield_offset(where_expr: str | None, order_cols: list[str] | None) -> Iterator[list[dict[str, Any]]]:
                offset = 0
                where_sql = f" WHERE ({where_expr})" if where_expr else ""
                order_sql = (
                    ", ".join(f"{self.quote_ident(c)} ASC" for c in order_cols)
                    if order_cols
                    else ""
                )
                while True:
                    params = dict(filter_params or {})
                    if self.config.dialect == "sqlserver":
                        order_clause = order_sql or "(SELECT NULL)"
                        sql = (
                            f"SELECT {qcols} FROM {qtable}{where_sql} "
                            f"ORDER BY {order_clause} OFFSET {int(offset)} ROWS FETCH NEXT {int(batch_size)} ROWS ONLY"
                        )
                    else:
                        order_clause = f" ORDER BY {order_sql}" if order_sql else ""
                        sql = f"SELECT {qcols} FROM {qtable}{where_sql}{order_clause} LIMIT :_batch_limit OFFSET :_batch_offset"
                        params["_batch_limit"] = int(batch_size)
                        params["_batch_offset"] = int(offset)
                    rows = [dict(r._mapping) for r in active_conn.execute(text(sql), params).fetchall()]
                    if not rows:
                        break
                    yield rows
                    if len(rows) < batch_size:
                        break
                    offset += len(rows)

            if key_cols:
                last_key: dict[str, Any] | None = dict(resume_after_key) if resume_after_key else None
                if last_key is not None and any(last_key.get(c) is None for c in key_cols):
                    raise ValueError(
                        f"Cannot resume keyset pagination on '{table_name}' after a NULL key value in {key_cols}."
                    )

                null_cond = " OR ".join(f"{self.quote_ident(c)} IS NULL" for c in key_cols)
                null_where = f"({filter_sql}) AND ({null_cond})" if filter_sql else f"({null_cond})"
                if self.config.dialect == "sqlserver":
                    null_sql = f"SELECT TOP (1) 1 FROM {qtable} WHERE {null_where}"
                else:
                    null_sql = f"SELECT 1 FROM {qtable} WHERE {null_where} LIMIT 1"
                has_null_keys = (
                    active_conn.execute(text(null_sql), dict(filter_params or {})).fetchone() is not None
                )
                if has_null_keys and last_key is not None:
                    raise ValueError(
                        f"Cannot resume keyset pagination on '{table_name}' while key columns {key_cols} contain NULL values."
                    )

                base_filter = filter_sql
                if has_null_keys:
                    non_null_cond = " AND ".join(f"{self.quote_ident(c)} IS NOT NULL" for c in key_cols)
                    base_filter = f"({filter_sql}) AND ({non_null_cond})" if filter_sql else non_null_cond

                order_clause = ", ".join(f"{self.quote_ident(c)} ASC" for c in key_cols)
                cur_key = last_key
                while True:
                    where_parts: list[str] = []
                    params: dict[str, Any] = dict(filter_params or {})
                    if base_filter:
                        where_parts.append(f"({base_filter})")
                    if cur_key is not None:
                        # Lexicographic keyset condition supports single and composite PKs
                        or_clauses: list[str] = []
                        for i in range(len(key_cols)):
                            eq_parts = []
                            for j in range(i):
                                pname = f"_ks_eq_{i}_{j}"
                                params[pname] = cur_key[key_cols[j]]
                                eq_parts.append(f"{self.quote_ident(key_cols[j])} = :{pname}")
                            gt_name = f"_ks_gt_{i}"
                            params[gt_name] = cur_key[key_cols[i]]
                            eq_parts.append(f"{self.quote_ident(key_cols[i])} > :{gt_name}")
                            or_clauses.append("(" + " AND ".join(eq_parts) + ")")
                        where_parts.append("(" + " OR ".join(or_clauses) + ")")

                    where_sql = f" WHERE {' AND '.join(where_parts)}" if where_parts else ""
                    if self.config.dialect == "sqlserver":
                        sql = f"SELECT TOP ({int(batch_size)}) {qcols} FROM {qtable}{where_sql} ORDER BY {order_clause}"
                    else:
                        sql = f"SELECT {qcols} FROM {qtable}{where_sql} ORDER BY {order_clause} LIMIT :_batch_limit"
                        params["_batch_limit"] = int(batch_size)

                    rows = [dict(r._mapping) for r in active_conn.execute(text(sql), params).fetchall()]
                    if not rows:
                        break
                    yield rows
                    if len(rows) < batch_size:
                        break
                    cur_key = {k: rows[-1][k] for k in key_cols}

                if has_null_keys:
                    # Page NULL-key rows separately so `col > NULL` never drops them.
                    # On SQLite, include remaining columns to keep OFFSET ordering deterministic across duplicate NULL keys.
                    null_order_cols = (
                        list(dict.fromkeys(key_cols + columns))
                        if self.config.dialect == "sqlite"
                        else key_cols
                    )
                    yield from _yield_offset(null_where, null_order_cols)
            else:
                # Safe fallback for keyless tables: LIMIT/OFFSET inside snapshot
                yield from _yield_offset(filter_sql, None)

        if conn is not None:
            yield from _run(conn)
        else:
            with self.engine.connect() as own_conn:
                yield from _run(own_conn)

    def close(self) -> None:
        if self._engine is not None:
            self._engine.dispose()
            self._engine = None
