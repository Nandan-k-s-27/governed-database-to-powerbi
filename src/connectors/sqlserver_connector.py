"""Microsoft SQL Server read-only connector (pyodbc) with CDC & Change Tracking detection."""

from __future__ import annotations

from typing import Any
from sqlalchemy import text
from sqlalchemy.engine import Connection, URL

from .base_connector import CDCCapability
from .sqlalchemy_connector import SQLAlchemyBaseConnector


class SQLServerConnector(SQLAlchemyBaseConnector):
    """Connects to Microsoft SQL Server using read-only intent and SNAPSHOT isolation."""

    def _build_url(self) -> URL:
        driver = self.config.options.get("odbc_driver", "ODBC Driver 18 for SQL Server")
        query: dict[str, str] = {"driver": driver}
        if self.config.read_only:
            query["ApplicationIntent"] = "ReadOnly"
        if self.config.ssl_mode:
            query["Encrypt"] = "yes" if self.config.ssl_mode != "disable" else "no"
        if self.config.options.get("trust_server_certificate"):
            query["TrustServerCertificate"] = "yes"
        return URL.create(
            drivername="mssql+pyodbc",
            username=self.config.username,
            password=self._resolve_password(),
            host=self.config.host,
            port=self.config.port or 1433,
            database=self.config.database_name,
            query=query,
        )

    def _build_connect_args(self) -> dict[str, Any]:
        return {"timeout": self.config.connect_timeout_sec}

    def _default_schema(self) -> str:
        return "dbo"

    def _version_query(self) -> str:
        return "SELECT @@VERSION"

    def _get_snapshot_isolation_sql(self) -> list[str]:
        return ["SET TRANSACTION ISOLATION LEVEL SNAPSHOT"]

    def _estimate_table_stats(
        self, conn: Connection, schema_name: str, table_name: str
    ) -> tuple[int | None, int | None]:
        sql = text(
            """
            SELECT
                SUM(CASE WHEN p.index_id IN (0, 1) THEN p.rows ELSE 0 END) AS row_cnt,
                SUM(a.total_pages) * 8 * 1024 AS size_bytes
            FROM sys.tables t
            JOIN sys.schemas s ON t.schema_id = s.schema_id
            JOIN sys.partitions p ON t.object_id = p.object_id
            JOIN sys.allocation_units a ON p.partition_id = a.container_id
            WHERE s.name = :schema_name AND t.name = :table_name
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
        # 1. Check SQL Server native CDC
        try:
            cdc_rows = self.execute_read_only(
                """
                SELECT ct.capture_instance, ct.supports_net_changes, ct.start_lsn
                FROM sys.tables t
                JOIN sys.schemas s ON t.schema_id = s.schema_id
                LEFT JOIN cdc.change_tables ct ON t.object_id = ct.source_object_id
                WHERE s.name = :schema_name AND t.name = :table_name AND t.is_tracked_by_cdc = 1
                """,
                {"schema_name": schema_name, "table_name": table_name},
            )
            if cdc_rows and cdc_rows[0].get("capture_instance"):
                return CDCCapability(
                    mechanism="sqlserver_cdc",
                    is_native_log_cdc=True,
                    enabled=True,
                    details={
                        "capture_instance": cdc_rows[0]["capture_instance"],
                        "supports_net_changes": bool(cdc_rows[0].get("supports_net_changes", False)),
                    },
                )
        except Exception:
            pass

        # 2. Check SQL Server Change Tracking
        try:
            ct_rows = self.execute_read_only(
                """
                SELECT ct.min_valid_version, ct.is_track_columns_updated_on
                FROM sys.change_tracking_tables ct
                JOIN sys.tables t ON ct.object_id = t.object_id
                JOIN sys.schemas s ON t.schema_id = s.schema_id
                WHERE s.name = :schema_name AND t.name = :table_name
                """,
                {"schema_name": schema_name, "table_name": table_name},
            )
            if ct_rows:
                return CDCCapability(
                    mechanism="sqlserver_change_tracking",
                    is_native_log_cdc=False,
                    enabled=True,
                    details={
                        "min_valid_version": ct_rows[0].get("min_valid_version"),
                        "track_columns_updated": bool(ct_rows[0].get("is_track_columns_updated_on", False)),
                    },
                )
        except Exception:
            pass

        return CDCCapability(mechanism="none", is_native_log_cdc=False, enabled=False)
