"""End-to-end lineage tracker linking source -> raw -> processed -> analytics -> Power BI."""

from __future__ import annotations

import json
import uuid
from pathlib import Path
from typing import Any

from src.config.control_plane import ControlPlaneDB, utc_now_iso


class LineageTracker:
    """Records immutable lineage edges across every pipeline transformation."""

    def __init__(
        self,
        control_plane: ControlPlaneDB,
        tenant_id: str,
        jsonl_path: Path | None = None,
    ) -> None:
        self.cp = control_plane
        self.tenant_id = tenant_id
        self.jsonl_path = Path(jsonl_path) if jsonl_path else None

    def record(
        self,
        *,
        run_id: str,
        source_ref: str,
        target_ref: str,
        operation: str,
        metadata: dict[str, Any] | None = None,
    ) -> str:
        edge_id = f"lin_{uuid.uuid4().hex[:12]}"
        created_at = utc_now_iso()
        meta_json = json.dumps(metadata or {}, sort_keys=True, default=str)
        with self.cp.transaction() as conn:
            conn.execute(
                """
                INSERT INTO lineage_edges (
                    edge_id, tenant_id, run_id, source_ref, target_ref,
                    operation, metadata_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (edge_id, self.tenant_id, run_id, source_ref, target_ref, operation, meta_json, created_at),
            )
        if self.jsonl_path is not None:
            self.jsonl_path.parent.mkdir(parents=True, exist_ok=True)
            with self.jsonl_path.open("a", encoding="utf-8") as f:
                f.write(
                    json.dumps(
                        {
                            "edge_id": edge_id,
                            "tenant_id": self.tenant_id,
                            "run_id": run_id,
                            "source_ref": source_ref,
                            "target_ref": target_ref,
                            "operation": operation,
                            "metadata": metadata or {},
                            "created_at": created_at,
                        },
                        sort_keys=True,
                    )
                    + "\n"
                )
        return edge_id

    def list_edges(self, limit: int = 200) -> list[dict[str, Any]]:
        with self.cp.read() as conn:
            rows = conn.execute(
                "SELECT * FROM lineage_edges WHERE tenant_id = ? ORDER BY created_at DESC LIMIT ?",
                (self.tenant_id, limit),
            ).fetchall()
            out = []
            for r in rows:
                d = dict(r)
                d["metadata"] = json.loads(d.pop("metadata_json"))
                out.append(d)
            return out
