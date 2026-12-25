"""MySQL read-only connector (pymysql) with ROW-based binlog CDC detection."""

from __future__ import annotations

import ssl
from typing import Any
from sqlalchemy import text
from sqlalchemy.engine import Connection, URL

from .base_connector import CDCCapability
from .sqlalchemy_connector import SQLAlchemyBaseConnector


class MySQLConnector(SQLAlchemyBaseConnector):
    """Connects to MySQL with read-only transactions and consistent snapshot support."""

    def _build_url(self) -> URL:
        query: dict[str, str] = {"charset": "utf8mb4"}
        return URL.create(
            drivername="mysql+pymysql",
            username=self.config.username,
            password=self._resolve_password(),
            host=self.config.host,
            port=self.config.port or 3306,
            database=self.config.database_name,
            query=query,
        )

    def _build_connect_args(self) -> dict[str, Any]:
        args: dict[str, Any] = {
            "connect_timeout": self.config.connect_timeout_sec,
            "read_timeout": self.config.query_timeout_sec,
        }
        if self.config.ssl_mode and self.config.ssl_mode != "disable":
            context = ssl.create_default_context()
            if self.config.ssl_mode not in ("verify-ca", "verify-full"):
                context.check_hostname = False
                context.verify_mode = ssl.CERT_NONE
            args["ssl"] = context
        return args

    def _configure_read_only_connection(self, dbapi_conn: Any, conn_record: Any) -> None:
        cur = dbapi_conn.cursor()
        try:
            cur.execute("SET SESSION TRANSACTION READ ONLY")
        finally:
            cur.close()

    def _default_schema(self) -> str:
        return self.config.database_name

    def _version_query(self) -> str:
        return "SELECT VERSION()"

    def _get_snapshot_isolation_sql(self) -> list[str]:
        return ["SET TRANSACTION ISOLATION LEVEL REPEATABLE READ"]

    def _estimate_table_stats(
        self, conn: Connection, schema_name: str, table_name: str
    ) -> tuple[int | None, int | None]:
        sql = text(
            """
            SELECT TABLE_ROWS, (DATA_LENGTH + INDEX_LENGTH) AS size_bytes
            FROM information_schema.TABLES
            WHERE TABLE_SCHEMA = :schema_name AND TABLE_NAME = :table_name
            """
        )
        try:
            row = conn.execute(sql, {"schema_name": schema_name, "table_name": table_name}).fetchone()
            if row:
                return (
                    int(row[0]) if row[0] is not None else None,
                    int(row[1]) if row[1] is not None else None,
                )
        except Exception:
            pass
        return None, None

    def detect_cdc_capability(self, schema_name: str, table_name: str) -> CDCCapability:
        try:
            rows = self.execute_read_only(
                """
                SHOW VARIABLES WHERE Variable_name IN
                ('log_bin', 'binlog_format', 'binlog_row_image', 'gtid_mode')
                """
            )
            vars_map = {str(r["Variable_name"]).lower(): str(r["Value"]).upper() for r in rows}
            enabled = (
                vars_map.get("log_bin") == "ON"
                and vars_map.get("binlog_format") == "ROW"
            )
            return CDCCapability(
                mechanism="mysql_binlog" if enabled else "none",
                is_native_log_cdc=enabled,
                enabled=enabled,
                details=vars_map,
            )
        except Exception as exc:
            return CDCCapability(
                mechanism="none",
                is_native_log_cdc=False,
                enabled=False,
                details={"detection_error": str(exc)[:200]},
            )
