"""Explicit CDC event application & atomic incremental Parquet merge engine.

Never assumes appending Parquet updates existing records. Applies INSERT, UPDATE,
and DELETE cleanly (supporting single & composite PKs, out-of-order / late events,
optional soft deletes, and atomic versioned publication).
"""

from __future__ import annotations

import json
import os
import shutil
import uuid
from pathlib import Path
from typing import Any

import polars as pl
from pydantic import BaseModel, Field

from src.cdc.base_cdc import CDCEvent, pk_change_parts
from src.config.control_plane import utc_now_iso
from src.config.settings import TenantPaths
from src.storage.manifests import BatchManifest, ManifestFileEntry, ManifestStore
from src.storage.parquet_reader import ParquetReader
from src.storage.parquet_writer import ParquetWriter


class MergeResult(BaseModel):
    table_name: str
    batch_id: str
    rows_before: int
    inserts_applied: int
    updates_applied: int
    deletes_applied: int
    late_events_ignored: int = 0
    rows_after: int
    published_path: str
    affected_keys: list[dict[str, Any]] = Field(default_factory=list)


def _pk_tuple(row: dict[str, Any], pk_cols: list[str]) -> tuple[Any, ...]:
    return tuple(row.get(k) for k in pk_cols)


def _validate_merge_schema(existing_schema: dict[str, pl.DataType], rows: list[dict[str, Any]]) -> None:
    """Prevent CDC values from silently widening numeric/bool/binary columns to String."""
    if not existing_schema or not rows:
        return
    for col, dtype in existing_schema.items():
        if col.startswith("_"):
            continue
        is_num = dtype.is_numeric()
        is_bool = dtype == pl.Boolean
        is_bin = dtype == pl.Binary
        if not (is_num or is_bool or is_bin):
            continue
        for r in rows:
            val = r.get(col)
            if val is None:
                continue
            if is_num:
                if isinstance(val, bool) or not isinstance(val, (int, float)):
                    raise ValueError(
                        f"Schema type mismatch on numeric column '{col}' ({dtype}): "
                        f"got {type(val).__name__} ({val!r})."
                    )
            elif is_bool:
                if not isinstance(val, bool):
                    raise ValueError(
                        f"Schema type mismatch on boolean column '{col}' ({dtype}): "
                        f"got {type(val).__name__} ({val!r})."
                    )
            elif is_bin:
                if not isinstance(val, (bytes, bytearray, memoryview)):
                    raise ValueError(
                        f"Schema type mismatch on binary column '{col}' ({dtype}): "
                        f"got {type(val).__name__} ({val!r})."
                    )


class IncrementalMergeEngine:
    """Applies CDC events onto processed ZSTD Parquet datasets atomically."""

    def __init__(
        self,
        tenant_paths: TenantPaths,
        parquet_writer: ParquetWriter | None = None,
        parquet_reader: ParquetReader | None = None,
    ) -> None:
        self.paths = tenant_paths
        self.writer = parquet_writer or ParquetWriter(tenant_id=tenant_paths.tenant_id)
        self.reader = parquet_reader or ParquetReader()
        self.manifests = ManifestStore(tenant_paths.raw_manifests)

    def publish_initial_snapshot(
        self,
        table_name: str,
        rows: list[dict[str, Any]],
        *,
        batch_id: str,
        primary_keys: list[str],
        schema_version: int = 1,
        snapshot_position: str = "0",
    ) -> MergeResult:
        """Atomically publish validated initial snapshot into processed/<table>/."""
        table_dir = self.paths.processed_table_dir(table_name)
        enriched = []
        now = utc_now_iso()
        for r in rows:
            copy = dict(r)
            copy.setdefault("_cdc_pos", snapshot_position)
            copy.setdefault("_cdc_event_ts", now)
            copy.setdefault("_is_deleted", False)
            enriched.append(copy)

        if enriched:
            df = pl.DataFrame(enriched, infer_schema_length=None, strict=False)
            if primary_keys and all(k in df.columns for k in primary_keys):
                df = df.unique(subset=primary_keys, keep="last", maintain_order=True)
        else:
            df = pl.DataFrame()

        pub_path = self._atomic_replace_table_dir(
            table_dir, df, table_name=table_name, batch_id=batch_id, schema_version=schema_version
        )
        return MergeResult(
            table_name=table_name,
            batch_id=batch_id,
            rows_before=0,
            inserts_applied=df.height,
            updates_applied=0,
            deletes_applied=0,
            rows_after=df.height,
            published_path=str(pub_path),
            affected_keys=[{k: r.get(k) for k in primary_keys} for r in rows[:5000]] if primary_keys else [],
        )

    def apply_cdc_events(
        self,
        table_name: str,
        events: list[CDCEvent],
        *,
        batch_id: str,
        primary_keys: list[str],
        soft_delete: bool = False,
        schema_version: int = 1,
        position_sort_key=None,
    ) -> MergeResult:
        """Merge INSERT/UPDATE/DELETE events deterministically with late-event guard."""
        table_dir = self.paths.processed_table_dir(table_name)
        existing_df = self.reader.read_directory_polars(table_dir) if table_dir.exists() else pl.DataFrame()
        rows_before = existing_df.height

        if not events:
            return MergeResult(
                table_name=table_name, batch_id=batch_id, rows_before=rows_before,
                inserts_applied=0, updates_applied=0, deletes_applied=0,
                rows_after=rows_before, published_path=str(table_dir),
            )

        if not primary_keys:
            raise ValueError(f"Incremental merge for '{table_name}' requires primary_keys.")

        def _sort_key(pos_val: Any, ts_val: Any) -> tuple:
            if position_sort_key is not None and pos_val is not None:
                pk_t = position_sort_key(str(pos_val))
                return (pk_t if isinstance(pk_t, tuple) else (0, pk_t), str(ts_val or ""))
            s_pos = str(pos_val or "")
            try:
                return ((0, int(s_pos)), str(ts_val or ""))
            except ValueError:
                return ((1, s_pos), str(ts_val or ""))

        # Index current state by single or composite PK
        state: dict[tuple[Any, ...], dict[str, Any]] = {}
        if not existing_df.is_empty():
            for row in existing_df.to_dicts():
                state[_pk_tuple(row, primary_keys)] = row

        # Process events in strict source-position + sequence order (DELETE before INSERT on split ties)
        ordered = sorted(
            events,
            key=lambda e: (
                _sort_key(e.source_position, e.event_timestamp),
                e.sequence_number,
                0 if e.operation == "DELETE" else 1,
            ),
        )

        inserts = 0
        updates = 0
        deletes = 0
        late_ignored = 0
        affected: dict[tuple[Any, ...], dict[str, Any]] = {}

        for ev in ordered:
            pk = _pk_tuple(ev.primary_key, primary_keys)
            existing = state.get(pk)
            ev_key = _sort_key(ev.source_position, ev.event_timestamp)

            # Out-of-order / late-arriving guard: never overwrite newer committed version
            if existing is not None and existing.get("_cdc_pos") is not None:
                cur_key = _sort_key(existing.get("_cdc_pos"), existing.get("_cdc_event_ts"))
                if ev_key < cur_key:
                    late_ignored += 1
                    continue

            if ev.operation == "INSERT":
                payload = dict(ev.after_image or {})
                payload["_cdc_pos"] = ev.source_position
                payload["_cdc_event_ts"] = ev.event_timestamp
                payload["_is_deleted"] = False
                if pk in state:
                    updates += 1
                else:
                    inserts += 1
                state[pk] = payload
                affected[pk] = dict(ev.primary_key)

            elif ev.operation == "UPDATE":
                pk_changed = pk_change_parts(ev.before_image, ev.after_image, ev.primary_key, primary_keys)
                if pk_changed is not None:
                    old_pk_dict, new_pk_dict = pk_changed
                    old_pk_t = _pk_tuple(old_pk_dict, primary_keys)
                    old_existing = state.get(old_pk_t)
                    old_is_late = False
                    if old_existing is not None and old_existing.get("_cdc_pos") is not None:
                        old_cur_key = _sort_key(old_existing.get("_cdc_pos"), old_existing.get("_cdc_event_ts"))
                        if ev_key < old_cur_key:
                            late_ignored += 1
                            old_is_late = True
                    if not old_is_late and old_existing is not None:
                        if soft_delete:
                            if old_existing.get("_is_deleted") is not True:
                                old_base = dict(old_existing)
                                old_base["_cdc_pos"] = ev.source_position
                                old_base["_cdc_event_ts"] = ev.event_timestamp
                                old_base["_is_deleted"] = True
                                state[old_pk_t] = old_base
                                deletes += 1
                                affected[old_pk_t] = dict(old_pk_dict)
                        else:
                            del state[old_pk_t]
                            deletes += 1
                            affected[old_pk_t] = dict(old_pk_dict)
                    new_pk_t = _pk_tuple(new_pk_dict, primary_keys)
                    new_existing = state.get(new_pk_t)
                    if new_existing is not None and new_existing.get("_cdc_pos") is not None:
                        new_cur_key = _sort_key(new_existing.get("_cdc_pos"), new_existing.get("_cdc_event_ts"))
                        if ev_key < new_cur_key:
                            late_ignored += 1
                            continue
                    payload = dict(new_existing) if new_existing else {}
                    payload.update(ev.after_image or {})
                    payload["_cdc_pos"] = ev.source_position
                    payload["_cdc_event_ts"] = ev.event_timestamp
                    payload["_is_deleted"] = False
                    if new_existing is None:
                        inserts += 1
                    else:
                        updates += 1
                    state[new_pk_t] = payload
                    affected[new_pk_t] = dict(new_pk_dict)
                    continue
                base = dict(existing) if existing else {}
                base.update(ev.after_image or {})
                base["_cdc_pos"] = ev.source_position
                base["_cdc_event_ts"] = ev.event_timestamp
                base["_is_deleted"] = False
                if existing is None:
                    inserts += 1
                else:
                    updates += 1
                state[pk] = base
                affected[pk] = dict(ev.primary_key)

            elif ev.operation == "DELETE":
                if soft_delete:
                    if existing is None:
                        # Avoid inventing phantom tombstones for rows never present in processed state
                        continue
                    if existing.get("_is_deleted") is True:
                        # Idempotent replay of an already-applied delete
                        continue
                    base = dict(existing)
                    base["_cdc_pos"] = ev.source_position
                    base["_cdc_event_ts"] = ev.event_timestamp
                    base["_is_deleted"] = True
                    state[pk] = base
                    deletes += 1
                    affected[pk] = dict(ev.primary_key)
                else:
                    if pk in state:
                        del state[pk]
                        deletes += 1
                        affected[pk] = dict(ev.primary_key)

        final_rows = list(state.values())
        if not existing_df.is_empty():
            _validate_merge_schema(dict(existing_df.schema), final_rows)
        final_df = pl.DataFrame(final_rows, infer_schema_length=None, strict=False) if final_rows else pl.DataFrame()
        pub_path = self._atomic_replace_table_dir(
            table_dir, final_df, table_name=table_name, batch_id=batch_id, schema_version=schema_version
        )
        return MergeResult(
            table_name=table_name,
            batch_id=batch_id,
            rows_before=rows_before,
            inserts_applied=inserts,
            updates_applied=updates,
            deletes_applied=deletes,
            late_events_ignored=late_ignored,
            rows_after=final_df.height,
            published_path=str(pub_path),
            affected_keys=list(affected.values()),
        )

    def _atomic_replace_table_dir(
        self,
        table_dir: Path,
        df: pl.DataFrame,
        *,
        table_name: str,
        batch_id: str,
        schema_version: int,
    ) -> Path:
        """Write to staging dir, validate, then swap into live processed/<table>/."""
        table_dir.parent.mkdir(parents=True, exist_ok=True)
        staging = table_dir.parent / f".{table_name}.staging.{uuid.uuid4().hex[:8]}"
        backup = table_dir.parent / f".{table_name}.backup.{uuid.uuid4().hex[:8]}"
        staging.mkdir(parents=True, exist_ok=True)

        entries: list[ManifestFileEntry] = []
        total_bytes = 0
        try:
            if not df.is_empty():
                part = staging / "part-00000.parquet"
                res = self.writer.write_polars(
                    df, part, layer="processed", table_name=table_name,
                    batch_id=batch_id, schema_version=schema_version,
                )
                entries.append(
                    ManifestFileEntry(
                        path=str(table_dir / "part-00000.parquet"),
                        row_count=res.row_count,
                        size_bytes=res.size_bytes,
                        sha256=res.sha256,
                    )
                )
                total_bytes = res.size_bytes

            # Atomic directory swap: never leave readers seeing half-written replacement
            if table_dir.exists():
                os.replace(table_dir, backup)
            os.replace(staging, table_dir)
            if backup.exists():
                shutil.rmtree(backup, ignore_errors=True)
        except Exception:
            if staging.exists():
                shutil.rmtree(staging, ignore_errors=True)
            if backup.exists() and not table_dir.exists():
                os.replace(backup, table_dir)
            raise

        self.manifests.write(
            BatchManifest(
                manifest_id=f"manifest_proc_{batch_id}",
                tenant_id=self.paths.tenant_id,
                layer="processed",
                table_name=table_name,
                batch_id=batch_id,
                schema_version=schema_version,
                files=entries,
                total_rows=df.height,
                total_bytes=total_bytes,
                status="COMMITTED",
            )
        )
        return table_dir
