"""Phase 1 tests: configuration, tenant isolation, encrypted secrets, control plane."""

from __future__ import annotations

import os
from pathlib import Path
import pytest

from src.config import (
    LocalEncryptedSecretsManager,
    PlatformSettings,
    SecretNotFoundError,
    validate_tenant_id,
)
from src.config.control_plane import ControlPlaneDB


def test_tenant_isolation_and_path_traversal_guard(tmp_path: Path) -> None:
    settings = PlatformSettings(storage_root=tmp_path)
    t1 = settings.tenant_paths("tenant_001")
    t2 = settings.tenant_paths("tenant_002")
    t1.ensure_dirs()
    t2.ensure_dirs()

    assert t1.root != t2.root
    assert t1.raw_cdc_events.exists()
    assert t1.analytics.exists()
    assert t1.powerbi.exists()

    for bad in ("../escape", "a/b", "a\\b", "", ".."):
        with pytest.raises(ValueError):
            validate_tenant_id(bad)


def test_ai_settings_forbid_raw_pii() -> None:
    settings = PlatformSettings()
    assert settings.ai.allow_raw_pii is False
    with pytest.raises(ValueError, match="strictly forbidden"):
        from src.config.settings import AISettings
        AISettings(allow_raw_pii=True)


def test_secrets_manager_encrypts_and_prefers_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    vault = LocalEncryptedSecretsManager(storage_root=tmp_path, master_key="test-master-passphrase")
    vault.set_secret("db_password", "super-secret-123!", tenant_id="tenant_001")

    # Verify vault file on disk does NOT contain plaintext password
    vault_file = tmp_path / "_secrets" / "vault.enc"
    assert vault_file.exists()
    assert b"super-secret-123!" not in vault_file.read_bytes()

    assert vault.get_secret("db_password", tenant_id="tenant_001") == "super-secret-123!"
    with pytest.raises(SecretNotFoundError):
        vault.get_secret("db_password", tenant_id="tenant_002")

    # Environment variable overrides vault
    monkeypatch.setenv("DB2PBIP_SECRET_TENANT_001_DB_PASSWORD", "env-override-pw")
    assert vault.get_secret("db_password", tenant_id="tenant_001") == "env-override-pw"

    # Deterministic tenant-scoped tokenization differs across tenants
    tok1 = vault.tokenize("alice@example.com", tenant_id="tenant_001")
    tok1_again = vault.tokenize("alice@example.com", tenant_id="tenant_001")
    tok2 = vault.tokenize("alice@example.com", tenant_id="tenant_002")
    assert tok1 == tok1_again
    assert tok1 != tok2
    assert "alice@example.com" not in tok1

    # Raw CDC encryption roundtrip
    enc = vault.encrypt_text('{"email":"alice@example.com"}', tenant_id="tenant_001")
    assert "alice@example.com" not in enc
    assert vault.decrypt_text(enc, tenant_id="tenant_001") == '{"email":"alice@example.com"}'


def test_control_plane_wal_transactions(tmp_path: Path) -> None:
    settings = PlatformSettings(storage_root=tmp_path)
    paths = settings.tenant_paths("t_ctrl")
    cp = ControlPlaneDB.for_tenant(paths)

    with cp.transaction() as conn:
        conn.execute(
            """
            INSERT INTO connections (
                connection_id, tenant_id, name, dialect, database_name,
                password_secret_ref, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            ("c1", "t_ctrl", "demo", "sqlite", "demo.db", None, "2026-01-01", "2026-01-01"),
        )

    # Verify rollback on error leaves prior state intact
    with pytest.raises(RuntimeError):
        with cp.transaction() as conn:
            conn.execute(
                "INSERT INTO connections (connection_id, tenant_id, name, dialect, database_name, created_at, updated_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                ("c2", "t_ctrl", "bad", "sqlite", "bad.db", "2026-01-01", "2026-01-01"),
            )
            raise RuntimeError("boom")

    with cp.read() as conn:
        rows = conn.execute("SELECT connection_id FROM connections").fetchall()
        assert [r["connection_id"] for r in rows] == ["c1"]
