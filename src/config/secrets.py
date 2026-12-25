"""Encrypted credential & tokenization-key management with env-var precedence."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import secrets
import threading
import uuid
from pathlib import Path
from typing import Protocol

from cryptography.fernet import Fernet, InvalidToken

from .dpapi import PREFIX, protect, unprotect
from .locking import file_lock


class SecretNotFoundError(KeyError):
    """Raised when a requested secret is absent from both env and vault."""


class SecretsManager(Protocol):
    """Pluggable secrets manager interface (Vault, Key Vault, AWS SM, local Fernet)."""

    def get_secret(self, name: str, tenant_id: str | None = None) -> str: ...
    def set_secret(self, name: str, value: str, tenant_id: str | None = None) -> None: ...
    def delete_secret(self, name: str, tenant_id: str | None = None) -> None: ...
    def get_tokenization_key(self, tenant_id: str) -> bytes: ...
    def get_encryption_key(self, tenant_id: str) -> bytes: ...


class LocalEncryptedSecretsManager:
    """Fernet-encrypted secrets store with environment-variable override precedence.

    Never stores database passwords or tokenization keys in plain text.
    Resolution order for ``get_secret(name, tenant_id)``:
      1. Environment variable ``DB2PBIP_SECRET_<TENANT>_<NAME>`` (uppercased)
      2. Environment variable ``DB2PBIP_SECRET_<NAME>`` (if tenant_id is None)
      3. Encrypted local vault file keyed by ``DB2PBIP_MASTER_KEY`` (or a local
         dev key file created outside config/source under ``storage/_secrets/``).
    """

    def __init__(
        self,
        storage_root: Path,
        master_key: str | bytes | None = None,
        allow_auto_local_key: bool = True,
    ) -> None:
        self._secrets_dir = Path(storage_root).resolve() / "_secrets"
        self._vault_path = self._secrets_dir / "vault.enc"
        self._key_path = self._secrets_dir / ".master.key"
        self._lock_path = self._secrets_dir / ".vault.lock"
        self._allow_auto_local_key = allow_auto_local_key
        self._lock = threading.RLock()
        self._fernet = self._init_fernet(master_key)

    def _init_fernet(self, master_key: str | bytes | None) -> Fernet:
        raw_key = master_key or os.getenv("DB2PBIP_MASTER_KEY")
        if raw_key:
            key_bytes = raw_key.encode("utf-8") if isinstance(raw_key, str) else raw_key
            try:
                return Fernet(key_bytes)
            except Exception:
                # Derive valid Fernet key deterministically from passphrase via SHA-256
                derived = base64.urlsafe_b64encode(hashlib.sha256(key_bytes).digest())
                return Fernet(derived)

        if not self._allow_auto_local_key:
            raise RuntimeError(
                "DB2PBIP_MASTER_KEY is required when allow_auto_local_key=False."
            )

        self._secrets_dir.mkdir(parents=True, exist_ok=True)
        with file_lock(self._lock_path):
            stored = self._key_path.read_bytes().strip() if self._key_path.exists() else b""
            if stored and (stored.startswith(PREFIX) or os.name != "nt"):
                key_bytes = unprotect(stored)
            else:
                # New key, or a plaintext key from an older version that must be wrapped.
                key_bytes = stored or Fernet.generate_key()
                tmp_key = self._key_path.with_suffix(
                    f".key.tmp.{os.getpid()}.{threading.get_ident()}.{uuid.uuid4().hex[:8]}"
                )
                try:
                    tmp_key.write_bytes(protect(key_bytes))
                    os.replace(tmp_key, self._key_path)
                finally:
                    if tmp_key.exists():
                        tmp_key.unlink(missing_ok=True)
                try:
                    os.chmod(self._key_path, 0o600)
                except OSError:
                    pass
        return Fernet(key_bytes)

    @staticmethod
    def _env_key(name: str, tenant_id: str | None) -> str:
        safe_name = name.upper().replace("-", "_").replace(".", "_")
        if tenant_id:
            safe_tenant = tenant_id.upper().replace("-", "_")
            return f"DB2PBIP_SECRET_{safe_tenant}_{safe_name}"
        return f"DB2PBIP_SECRET_{safe_name}"

    @staticmethod
    def _vault_key(name: str, tenant_id: str | None) -> str:
        return f"{tenant_id}::{name}" if tenant_id else f"__global__::{name}"

    def _load_vault(self) -> dict[str, str]:
        if not self._vault_path.exists():
            return {}
        try:
            plaintext = self._fernet.decrypt(self._vault_path.read_bytes())
        except InvalidToken as exc:
            raise RuntimeError(
                "Failed to decrypt secrets vault; verify DB2PBIP_MASTER_KEY."
            ) from exc
        return json.loads(plaintext.decode("utf-8"))

    def _save_vault(self, data: dict[str, str]) -> None:
        self._secrets_dir.mkdir(parents=True, exist_ok=True)
        token = self._fernet.encrypt(json.dumps(data, sort_keys=True).encode("utf-8"))
        tmp = self._vault_path.with_suffix(
            f".enc.{os.getpid()}.{threading.get_ident()}.{uuid.uuid4().hex[:8]}.tmp"
        )
        try:
            tmp.write_bytes(token)
            os.replace(tmp, self._vault_path)
        finally:
            if tmp.exists():
                tmp.unlink(missing_ok=True)
        try:
            os.chmod(self._vault_path, 0o600)
        except OSError:
            pass

    def get_secret(self, name: str, tenant_id: str | None = None) -> str:
        # Check unambiguous double-underscore tenant var first, then single-underscore form
        if tenant_id:
            safe_tenant = tenant_id.upper().replace("-", "_")
            safe_name = name.upper().replace("-", "_").replace(".", "_")
            unambig = f"DB2PBIP_SECRET_{safe_tenant}__{safe_name}"
            if unambig in os.environ and os.environ[unambig] != "":
                return os.environ[unambig]
        env_var = self._env_key(name, tenant_id)
        if env_var in os.environ and os.environ[env_var] != "":
            return os.environ[env_var]
        if tenant_id is None and name in os.environ and os.environ[name] != "":
            return os.environ[name]

        with self._lock, file_lock(self._lock_path):
            vault = self._load_vault()
        vkey = self._vault_key(name, tenant_id)
        if vkey in vault:
            return vault[vkey]
        raise SecretNotFoundError(
            f"Secret '{name}' not found for tenant='{tenant_id}'. "
            f"Set env var '{env_var}' or store it in the encrypted vault."
        )

    def set_secret(self, name: str, value: str, tenant_id: str | None = None) -> None:
        with self._lock, file_lock(self._lock_path):
            vault = self._load_vault()
            vault[self._vault_key(name, tenant_id)] = value
            self._save_vault(vault)

    def delete_secret(self, name: str, tenant_id: str | None = None) -> None:
        with self._lock, file_lock(self._lock_path):
            vault = self._load_vault()
            vault.pop(self._vault_key(name, tenant_id), None)
            self._save_vault(vault)

    def _get_or_create_bytes_key(self, key_name: str, tenant_id: str) -> bytes:
        with self._lock, file_lock(self._lock_path):
            try:
                encoded = self.get_secret(key_name, tenant_id=tenant_id)
                return base64.urlsafe_b64decode(encoded.encode("ascii"))
            except SecretNotFoundError:
                raw = secrets.token_bytes(32)
                self.set_secret(key_name, base64.urlsafe_b64encode(raw).decode("ascii"), tenant_id=tenant_id)
                return raw

    def get_tokenization_key(self, tenant_id: str) -> bytes:
        return self._get_or_create_bytes_key("tokenization_key", tenant_id)

    def get_encryption_key(self, tenant_id: str) -> bytes:
        raw = self._get_or_create_bytes_key("cdc_encryption_key", tenant_id)
        return base64.urlsafe_b64encode(hashlib.sha256(raw).digest())

    def encrypt_text(self, plaintext: str, tenant_id: str) -> str:
        f = Fernet(self.get_encryption_key(tenant_id))
        return f.encrypt(plaintext.encode("utf-8")).decode("ascii")

    def decrypt_text(self, ciphertext: str, tenant_id: str) -> str:
        f = Fernet(self.get_encryption_key(tenant_id))
        return f.decrypt(ciphertext.encode("ascii")).decode("utf-8")

    def tokenize(self, value: str, tenant_id: str, prefix: str = "tok") -> str:
        key = self.get_tokenization_key(tenant_id)
        digest = hmac.new(key, value.encode("utf-8"), hashlib.sha256).hexdigest()[:24]
        return f"{prefix}_{digest}"
