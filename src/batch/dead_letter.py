"""Encrypted Dead-Letter Queue (DLQ) for repeatedly failing batches and records."""

from __future__ import annotations

import json
import uuid
from pathlib import Path
from typing import Any

from src.config.control_plane import ControlPlaneDB, utc_now_iso
from src.config.secrets import LocalEncryptedSecretsManager


class DeadLetterQueue:
    """Persists failed records safely without leaking raw PII into plain-text logs."""

    def __init__(
        self,
        control_plane: ControlPlaneDB,
        tenant_id: str,
        dlq_dir: Path,
        secrets_manager: LocalEncryptedSecretsManager | None = None,
    ) -> None:
        self.cp = control_plane
        self.tenant_id = tenant_id
        self.dlq_dir = Path(dlq_dir)
        self.dlq_dir.mkdir(parents=True, exist_ok=True)
        self.secrets_manager = secrets_manager

    def enqueue(
        self,
        *,
        batch_id: str,
        table_id: str,
        error_type: str,
        error_message: str,
        payload: dict[str, Any] | None = None,
        event_id: str | None = None,
        retry_count: int = 0,
    ) -> str:
        dlq_id = f"dlq_{uuid.uuid4().hex[:12]}"
        enc_payload: str | None = None
        if payload is not None:
            raw_json = json.dumps(payload, default=str, sort_keys=True)
            if self.secrets_manager is not None:
                enc_payload = self.secrets_manager.encrypt_text(raw_json, self.tenant_id)
            else:
                # Store redacted placeholder if no encryption key is configured
                enc_payload = json.dumps({"redacted": True, "keys": sorted(payload.keys())})

        now = utc_now_iso()
        with self.cp.transaction() as conn:
            conn.execute(
                """
                INSERT INTO dead_letter_events (
                    dlq_id, tenant_id, batch_id, table_id, event_id,
                    error_type, error_message, encrypted_payload, retry_count, status, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'OPEN', ?)
                """,
                (
                    dlq_id,
                    self.tenant_id,
                    batch_id,
                    table_id,
                    event_id,
                    error_type,
                    error_message[:1000],
                    enc_payload,
                    retry_count,
                    now,
                ),
            )

        summary_file = self.dlq_dir / f"{dlq_id}.json"
        summary_file.write_text(
            json.dumps(
                {
                    "dlq_id": dlq_id,
                    "batch_id": batch_id,
                    "table_id": table_id,
                    "event_id": event_id,
                    "error_type": error_type,
                    "error_message": error_message[:1000],
                    "payload_encrypted": enc_payload is not None and self.secrets_manager is not None,
                    "retry_count": retry_count,
                    "created_at": now,
                },
                indent=2,
            ),
            encoding="utf-8",
        )
        return dlq_id

    def list_open(self, table_id: str | None = None) -> list[dict[str, Any]]:
        with self.cp.read() as conn:
            if table_id:
                rows = conn.execute(
                    """
                    SELECT dlq_id, tenant_id, batch_id, table_id, event_id, error_type,
                           error_message, retry_count, status, created_at
                    FROM dead_letter_events
                    WHERE tenant_id = ? AND table_id = ? AND status = 'OPEN'
                    ORDER BY created_at
                    """,
                    (self.tenant_id, table_id),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT dlq_id, tenant_id, batch_id, table_id, event_id, error_type,
                           error_message, retry_count, status, created_at
                    FROM dead_letter_events
                    WHERE tenant_id = ? AND status = 'OPEN'
                    ORDER BY created_at
                    """,
                    (self.tenant_id,),
                ).fetchall()
            return [dict(r) for r in rows]

    def read_payload(self, dlq_id: str) -> dict[str, Any] | None:
        if self.secrets_manager is None:
            raise PermissionError("Decrypting DLQ payloads requires a secrets_manager.")
        with self.cp.read() as conn:
            row = conn.execute(
                "SELECT encrypted_payload FROM dead_letter_events WHERE dlq_id = ? AND tenant_id = ?",
                (dlq_id, self.tenant_id),
            ).fetchone()
            if not row or not row["encrypted_payload"]:
                return None
            return json.loads(self.secrets_manager.decrypt_text(row["encrypted_payload"], self.tenant_id))

    def mark_resolved(self, dlq_id: str, status: str = "RESOLVED") -> None:
        with self.cp.transaction() as conn:
            conn.execute(
                "UPDATE dead_letter_events SET status = ?, resolved_at = ? WHERE dlq_id = ? AND tenant_id = ?",
                (status, utc_now_iso(), dlq_id, self.tenant_id),
            )
