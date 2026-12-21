"""Connector factory dispatching to the appropriate modular database driver."""

from __future__ import annotations

from src.config.secrets import SecretsManager
from .base_connector import BaseConnector, ConnectionConfig
from .mysql_connector import MySQLConnector
from .postgres_connector import PostgresConnector
from .sqlite_connector import SQLiteConnector
from .sqlserver_connector import SQLServerConnector

_CONNECTORS: dict[str, type[BaseConnector]] = {
    "sqlserver": SQLServerConnector,
    "postgresql": PostgresConnector,
    "mysql": MySQLConnector,
    "sqlite": SQLiteConnector,
}


def create_connector(
    config: ConnectionConfig,
    secrets_manager: SecretsManager | None = None,
) -> BaseConnector:
    cls = _CONNECTORS.get(config.dialect)
    if cls is None:
        raise ValueError(
            f"Unsupported dialect '{config.dialect}'. Supported: {sorted(_CONNECTORS)}"
        )
    return cls(config, secrets_manager=secrets_manager)
