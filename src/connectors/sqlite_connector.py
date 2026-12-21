"""SQLite connector for local laptop testing & synthetic trigger-based CDC harness.

IMPORTANT: SQLite trigger-based change logging is a local test/dev CDC simulation,
NOT native database log-based CDC (SQL Server CDC / Postgres WAL / MySQL binlog).
"""

from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator
from sqlalchemy import create_engine, event, text
from sqlalchemy.engine import Connection, Engine, URL
from sqlalchemy.pool import NullPool

from .base_connector import CDCCapability
from .sqlalchemy_connector import SQLAlchemyBaseConnector


class SQLiteConnector(SQLAlchemyBaseConnector):
    """Read-only SQLite connector supporting synthetic trigger-based CDC detection."""

    @property
    def engine(self) -> Engine:
        if self._engine is None:
            db_path = Path(self.config.database_name).resolve()
            timeout = self.config.connect_timeout_sec
            read_only = self.config.read_only and db_path.exists()

            def _creator() -> sqlite3.Connection:
                if read_only:
                    uri = f"{db_path.as_uri()}?mode=ro"
                    return sqlite3.connect(
                        uri, uri=True, timeout=timeout, check_same_thread=False, isolation_level=None
                    )
                return sqlite3.connect(
                    str(db_path), timeout=timeout, check_same_thread=False, isolation_level=None
                )

            engine = create_engine(
                "sqlite+pysqlite://",
                creator=_creator,
                poolclass=NullPool,
                future=True,
            )

            @event.listens_for(engine, "begin")
            def _do_begin(sa_conn: Connection) -> None:
                # pysqlite skips emitting BEGIN for SELECTs; emit explicit BEGIN with isolation_level=None.
                sa_conn.exec_driver_sql("BEGIN")

            if self.config.read_only:
                event.listen(engine, "connect", self._configure_read_only_connection)
            self._engine = engine
        return self._engine

    @contextmanager
    def consistent_snapshot(self) -> Iterator[Connection]:
        """Hold a real SQLite read transaction pinned before the first read (WAL or rollback journal)."""
        with self.engine.connect() as conn:
            tx = conn.begin()
            try:
                # Reading sqlite_master forces SQLite to acquire the WAL read mark or SHARED lock immediately.
                conn.execute(text("SELECT name FROM sqlite_master LIMIT 1")).fetchall()
                yield conn
                tx.commit()
            except Exception:
                tx.rollback()
                raise

    def _build_url(self) -> URL:
        db_path = Path(self.config.database_name).resolve()
        return URL.create(drivername="sqlite+pysqlite", database=str(db_path))

    def _use_null_pool(self) -> bool:
        # Avoid Windows file-handle retention on local SQLite test files
        return True

    def _build_connect_args(self) -> dict[str, Any]:
        return {"timeout": self.config.connect_timeout_sec, "check_same_thread": False}

    def _configure_read_only_connection(self, dbapi_conn: Any, conn_record: Any) -> None:
        dbapi_conn.execute("PRAGMA query_only = ON;")

    def _default_schema(self) -> str:
        return "main"

    def _version_query(self) -> str:
        return "SELECT sqlite_version()"

    def _estimate_table_stats(
        self, conn: Connection, schema_name: str, table_name: str
    ) -> tuple[int | None, int | None]:
        try:
            qname = self.quote_ident(table_name)
            row = conn.execute(text(f"SELECT COUNT(*) FROM {qname}")).fetchone()
            return (int(row[0]) if row else 0), None
        except Exception:
            return None, None

    def detect_cdc_capability(self, schema_name: str, table_name: str) -> CDCCapability:
        try:
            rows = self.execute_read_only(
                """
                SELECT name FROM sqlite_master
                WHERE type = 'table' AND name = '_cdc_change_log'
                """
            )
            if not rows:
                return CDCCapability(mechanism="none", is_native_log_cdc=False, enabled=False)

            trig_rows = self.execute_read_only(
                """
                SELECT name FROM sqlite_master
                WHERE type = 'trigger' AND tbl_name = :table_name AND name LIKE '_cdc_%'
                """,
                {"table_name": table_name},
            )
            enabled = len(trig_rows) > 0
            return CDCCapability(
                mechanism="simulated_trigger_cdc" if enabled else "none",
                is_native_log_cdc=False,
                enabled=enabled,
                details={
                    "triggers": [r["name"] for r in trig_rows],
                    "note": "Local trigger-based CDC simulation (not native WAL/binlog CDC).",
                },
            )
        except Exception:
            return CDCCapability(mechanism="none", is_native_log_cdc=False, enabled=False)
