"""PostgreSQL read-only connector (psycopg) with logical replication/WAL CDC detection."""

from __future__ import annotations

import re
from typing import Any
from sqlalchemy import text
from sqlalchemy.engine import Connection, URL

from .base_connector import CDCCapability
from .sqlalchemy_connector import SQLAlchemyBaseConnector


_SAFE_SLOT_RE = re.compile(r"^[a-zA-Z0-9_]+$")
_PG_LSN_RE = re.compile(r"^[0-9a-fA-F]+/[0-9a-fA-F]+$")


class PostgresConnector(SQLAlchemyBaseConnector):
    """Connects to PostgreSQL using read-only transactions and REPEATABLE READ snapshots."""

    def _build_url(self) -> URL:
        query: dict[str, str] = {}
        if self.config.ssl_mode:
            query["sslmode"] = self.config.ssl_mode
        return URL.create(
            drivername="postgresql+psycopg",
            username=self.config.username,
            password=self._resolve_password(),
            host=self.config.host,
            port=self.config.port or 5432,
            database=self.config.database_name,
            query=query,
        )

    def _build_connect_args(self) -> dict[str, Any]:
        return {
            "connect_timeout": self.config.connect_timeout_sec,
            "options": f"-c statement_timeout={self.config.query_timeout_sec * 1000}",
        }

    def _configure_read_only_connection(self, dbapi_conn: Any, conn_record: Any) -> None:
        cur = dbapi_conn.cursor()
        try:
            cur.execute("SET default_transaction_read_only = on")
        finally:
            cur.close()

    def _get_snapshot_isolation_sql(self) -> list[str]:
        return ["SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"]

    def _version_query(self) -> str:
        return "SELECT version()"

    def advance_replication_slot(self, slot_name: str, upto_lsn: str) -> str:
        """Advance a logical replication slot on a dedicated non-read-only transaction."""
        if not _SAFE_SLOT_RE.match(slot_name):
            raise ValueError(f"Invalid PostgreSQL replication slot name: {slot_name!r}")
        cleaned_lsn = upto_lsn.strip()
        if not _PG_LSN_RE.match(cleaned_lsn):
            raise ValueError(f"Invalid PostgreSQL LSN: {upto_lsn!r}")
        with self.engine.connect() as conn:
            tx = conn.begin()
            try:
                conn.execute(text("SET LOCAL default_transaction_read_only = off"))
                row = conn.execute(
                    text(
                        "SELECT end_lsn::text AS end_lsn "
                        "FROM pg_replication_slot_advance(:slot_name, CAST(:upto_lsn AS pg_lsn))"
                    ),
                    {"slot_name": slot_name, "upto_lsn": cleaned_lsn},
                ).fetchone()
                tx.commit()
            except Exception:
                tx.rollback()
                raise
        return str(row[0]) if row and row[0] is not None else cleaned_lsn

    def _estimate_table_stats(
        self, conn: Connection, schema_name: str, table_name: str
    ) -> tuple[int | None, int | None]:
        sql = text(
            """
            SELECT c.reltuples::BIGINT AS row_cnt, pg_total_relation_size(c.oid) AS size_bytes
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = :schema_name AND c.relname = :table_name
            """
        )
        try:
            row = conn.execute(sql, {"schema_name": schema_name, "table_name": table_name}).fetchone()
            if row:
                return (
                    max(0, int(row[0])) if row[0] is not None else None,
                    int(row[1]) if row[1] is not None else None,
                )
        except Exception:
            pass
        return None, None

    def detect_cdc_capability(self, schema_name: str, table_name: str) -> CDCCapability:
        try:
            wal_rows = self.execute_read_only("SHOW wal_level")
            wal_level = str(wal_rows[0].get("wal_level", "")).lower() if wal_rows else ""
            if wal_level != "logical":
                return CDCCapability(
                    mechanism="none",
                    is_native_log_cdc=False,
                    enabled=False,
                    details={"wal_level": wal_level},
                )

            pub_rows = self.execute_read_only(
                """
                SELECT pubname FROM pg_publication_tables
                WHERE schemaname = :schema_name AND tablename = :table_name
                """,
                {"schema_name": schema_name, "table_name": table_name},
            )
            slot_rows = self.execute_read_only(
                "SELECT slot_name, plugin, active FROM pg_replication_slots WHERE slot_type = 'logical'"
            )
            return CDCCapability(
                mechanism="postgres_logical_replication",
                is_native_log_cdc=True,
                enabled=bool(pub_rows and slot_rows),
                details={
                    "wal_level": wal_level,
                    "publications": [r["pubname"] for r in pub_rows],
                    "logical_slots": [r["slot_name"] for r in slot_rows],
                },
            )
        except Exception as exc:
            return CDCCapability(
                mechanism="none",
                is_native_log_cdc=False,
                enabled=False,
                details={"detection_error": str(exc)[:200]},
            )
