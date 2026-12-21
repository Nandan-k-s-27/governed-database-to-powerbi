"""Masking, deterministic tenant-scoped tokenization, and Presidio text anonymization."""

from __future__ import annotations

import decimal
import hashlib
from typing import Any

from src.config.secrets import LocalEncryptedSecretsManager
from .pii_detector import PresidioPIIDetector


class DataMasker:
    """Applies MASK, TOKENIZE, DROP, or free-text Presidio anonymization."""

    def __init__(
        self,
        tenant_id: str,
        secrets_manager: LocalEncryptedSecretsManager | None = None,
        detector: PresidioPIIDetector | None = None,
    ) -> None:
        self.tenant_id = tenant_id
        self.secrets = secrets_manager
        self.detector = detector or PresidioPIIDetector()

    def mask_value(self, value: Any, entity_hint: str | None = None) -> Any:
        if value is None:
            return None
        # Preserve non-string column types (never stringify numerics/booleans/binary values).
        if isinstance(value, (bool, int, float, decimal.Decimal, bytes, bytearray, memoryview)):
            return None
        s = str(value)
        if not s:
            return s
        if "@" in s and "." in s:
            local, domain = s.split("@", 1)
            return f"{local[:1]}***@{domain}"
        digits = "".join(c for c in s if c.isdigit())
        if len(digits) >= 7:
            return "*" * (len(digits) - 4) + digits[-4:]
        if len(s) <= 2:
            return "**"
        return s[0] + "*" * min(len(s) - 2, 6) + s[-1]

    def tokenize_value(self, value: Any, prefix: str = "tok") -> Any:
        if value is None:
            return None
        s = str(value)
        if self.secrets is not None:
            return self.secrets.tokenize(s, tenant_id=self.tenant_id, prefix=prefix)
        digest = hashlib.sha256(f"{self.tenant_id}:{s}".encode("utf-8")).hexdigest()[:24]
        return f"{prefix}_{digest}"

    def anonymize_free_text(self, value: Any) -> Any:
        if not isinstance(value, str):
            return value
        return self.detector.anonymize_text(value)
