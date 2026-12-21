"""Tamper-evident hash-chained audit logger that strictly redacts raw PII."""

from __future__ import annotations

import hashlib
import json
import threading
import uuid
from pathlib import Path
from typing import Any

from src.config.control_plane import ControlPlaneDB, utc_now_iso
from src.governance.pii_detector import PresidioPIIDetector

_SENSITIVE_KEY_TOKENS = (
    "password", "passwd", "pwd", "secret", "token", "api_key", "apikey",
    "email", "ssn", "phone", "mobile", "card_number", "credit_card", "cvv",
    "iban", "aadhaar", "aadhar", "passport", "before_image", "after_image", "payload",
)
_JSONL_LOCK = threading.Lock()


class AuditLogger:
    """Appends SHA-256 hash-chained audit records to SQLite and JSONL with zero raw PII."""

    def __init__(
        self,
        control_plane: ControlPlaneDB,
        tenant_id: str,
        jsonl_path: Path | None = None,
        detector: PresidioPIIDetector | None = None,
    ) -> None:
        self.cp = control_plane
        self.tenant_id = tenant_id
        self.jsonl_path = Path(jsonl_path) if jsonl_path else None
        self.detector = detector or PresidioPIIDetector()

    def _sanitize_details(self, details: dict[str, Any] | None) -> dict[str, Any]:
        if not details:
            return {}
        clean: dict[str, Any] = {}
        for k, v in details.items():
            kl = k.lower()
            if any(tok in kl for tok in _SENSITIVE_KEY_TOKENS):
                clean[k] = "[REDACTED]"
            elif isinstance(v, str):
                clean[k] = self.detector.anonymize_text(v)[:500]
            elif isinstance(v, dict):
                clean[k] = self._sanitize_details(v)
            elif isinstance(v, list):
                clean[k] = [
                    self.detector.anonymize_text(x)[:200] if isinstance(x, str) else x
                    for x in v[:50]
                ]
            else:
                clean[k] = v
        return clean

    @staticmethod
    def _compute_hash(prev_hash: str, payload: dict[str, Any]) -> str:
        raw = prev_hash + "|" + json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str)
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()

    def log(
        self,
        *,
        actor: str,
        role: str,
        layer: str,
        action: str,
        resource: str,
        status: str,
        details: dict[str, Any] | None = None,
    ) -> str:
        event_id = f"aud_{uuid.uuid4().hex[:14]}"
        created_at = utc_now_iso()
        safe_details = self._sanitize_details(details)
        details_json = json.dumps(safe_details, sort_keys=True, default=str)

        with self.cp.transaction() as conn:
            last_row = conn.execute(
                "SELECT entry_hash FROM audit_logs WHERE tenant_id = ? ORDER BY seq DESC LIMIT 1",
                (self.tenant_id,),
            ).fetchone()
            prev_hash = str(last_row["entry_hash"]) if last_row else "GENESIS"
            hash_payload = {
                "event_id": event_id,
                "tenant_id": self.tenant_id,
                "actor": actor,
                "role": role,
                "layer": layer,
                "action": action,
                "resource": resource,
                "status": status,
                "details_json": details_json,
                "created_at": created_at,
            }
            entry_hash = self._compute_hash(prev_hash, hash_payload)
            conn.execute(
                """
                INSERT INTO audit_logs (
                    event_id, tenant_id, actor, role, layer, action, resource,
                    status, details_json, prev_hash, entry_hash, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    event_id, self.tenant_id, actor, role, layer, action,
                    resource, status, details_json, prev_hash, entry_hash, created_at,
                ),
            )

        if self.jsonl_path is not None:
            self.jsonl_path.parent.mkdir(parents=True, exist_ok=True)
            with _JSONL_LOCK:
                with self.jsonl_path.open("a", encoding="utf-8") as f:
                    f.write(
                        json.dumps(
                            {**hash_payload, "prev_hash": prev_hash, "entry_hash": entry_hash},
                            sort_keys=True,
                        )
                        + "\n"
                    )
        return event_id

    def verify_integrity(self) -> tuple[bool, int]:
        """Recompute the entire SHA-256 hash chain to detect tampering."""
        with self.cp.read() as conn:
            rows = conn.execute(
                "SELECT * FROM audit_logs WHERE tenant_id = ? ORDER BY seq ASC",
                (self.tenant_id,),
            ).fetchall()
        expected_prev = "GENESIS"
        for row in rows:
            if row["prev_hash"] != expected_prev:
                return False, int(row["seq"])
            payload = {
                "event_id": row["event_id"],
                "tenant_id": row["tenant_id"],
                "actor": row["actor"],
                "role": row["role"],
                "layer": row["layer"],
                "action": row["action"],
                "resource": row["resource"],
                "status": row["status"],
                "details_json": row["details_json"],
                "created_at": row["created_at"],
            }
            calc = self._compute_hash(expected_prev, payload)
            if calc != row["entry_hash"]:
                return False, int(row["seq"])
            expected_prev = calc
        return True, len(rows)

    def recent(self, limit: int = 100) -> list[dict[str, Any]]:
        with self.cp.read() as conn:
            rows = conn.execute(
                "SELECT * FROM audit_logs WHERE tenant_id = ? ORDER BY seq DESC LIMIT ?",
                (self.tenant_id, limit),
            ).fetchall()
            out = []
            for r in rows:
                d = dict(r)
                d["details"] = json.loads(d.pop("details_json"))
                out.append(d)
            return out
