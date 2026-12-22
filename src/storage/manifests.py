"""Atomic dataset & batch manifests with checksums, versions, and lineage."""

from __future__ import annotations

import json
import os
import threading
import uuid
from pathlib import Path
from typing import Any

from pydantic import BaseModel, Field

from src.config.control_plane import utc_now_iso


class ManifestFileEntry(BaseModel):
    path: str
    row_count: int
    size_bytes: int
    sha256: str
    partition_key: str | None = None


class BatchManifest(BaseModel):
    manifest_id: str
    tenant_id: str
    layer: str
    table_name: str
    batch_id: str
    dataset_version: int = 1
    schema_version: int = 1
    files: list[ManifestFileEntry] = Field(default_factory=list)
    total_rows: int = 0
    total_bytes: int = 0
    status: str = "COMMITTED"
    created_at: str = Field(default_factory=utc_now_iso)
    metadata: dict[str, Any] = Field(default_factory=dict)


class ManifestStore:
    """Atomically writes and reads JSON manifests (never exposes partial writes)."""

    def __init__(self, manifests_dir: Path) -> None:
        self.manifests_dir = Path(manifests_dir)
        self.manifests_dir.mkdir(parents=True, exist_ok=True)

    def write(self, manifest: BatchManifest) -> Path:
        target = self.manifests_dir / f"{manifest.manifest_id}.json"
        tmp = target.with_suffix(
            f".json.tmp.{os.getpid()}.{threading.get_ident()}.{uuid.uuid4().hex[:8]}"
        )
        try:
            tmp.write_text(manifest.model_dump_json(indent=2), encoding="utf-8")
            os.replace(tmp, target)
        finally:
            if tmp.exists():
                tmp.unlink(missing_ok=True)
        return target

    def read(self, manifest_id: str) -> BatchManifest:
        target = self.manifests_dir / f"{manifest_id}.json"
        return BatchManifest.model_validate_json(target.read_text(encoding="utf-8"))

    def write_pointer(self, pointer_path: Path, payload: dict[str, Any]) -> Path:
        pointer_path = Path(pointer_path)
        pointer_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = pointer_path.with_suffix(
            f"{pointer_path.suffix}.tmp.{os.getpid()}.{threading.get_ident()}.{uuid.uuid4().hex[:8]}"
        )
        try:
            tmp.write_text(json.dumps(payload, indent=2, sort_keys=True), encoding="utf-8")
            os.replace(tmp, pointer_path)
        finally:
            if tmp.exists():
                tmp.unlink(missing_ok=True)
        return pointer_path

    def read_pointer(self, pointer_path: Path) -> dict[str, Any] | None:
        pointer_path = Path(pointer_path)
        if not pointer_path.exists():
            return None
        return json.loads(pointer_path.read_text(encoding="utf-8"))
