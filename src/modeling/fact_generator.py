"""Incremental Fact table generator resolving SCD2 surrogate keys & late-arriving members."""

from __future__ import annotations

from collections import Counter
import json
from typing import Any

import polars as pl
from pydantic import BaseModel

from .scd_manager import SCDManager
from .specs import DimensionSpec, FactSpec
from .surrogate_keys import UNKNOWN_SK, date_to_surrogate_key

_KEYLESS_META_COLS = frozenset({"_is_deleted", "_cdc_pos", "_cdc_event_ts", "_deleted_cdc_pos"})


def _norm_meta_str(val: Any) -> str | None:
    return None if val is None else str(val)


def _canonical_fact_payload(row: dict[str, Any]) -> str:
    return json.dumps(
        {k: v for k, v in row.items() if k not in _KEYLESS_META_COLS},
        sort_keys=True,
        default=str,
    )


class FactUpdateStats(BaseModel):
    fact_name: str
    inserts: int = 0
    updates: int = 0
    deletes: int = 0
    inferred_dims_added: int = 0
    total_rows: int = 0


class FactGenerator:
    """Builds and incrementally updates Fact tables without full-warehouse rebuilds."""

    def __init__(self, scd_manager: SCDManager | None = None) -> None:
        self.scd = scd_manager or SCDManager()

    def apply_fact_delta(
        self,
        fact_spec: FactSpec,
        existing_fact_df: pl.DataFrame,
        incoming_source_rows: list[dict[str, Any]],
        *,
        dim_specs: dict[str, DimensionSpec],
        dim_frames: dict[str, pl.DataFrame],
        soft_delete: bool = True,
    ) -> tuple[pl.DataFrame, dict[str, pl.DataFrame], FactUpdateStats, int]:
        stats = FactUpdateStats(fact_name=fact_spec.name)
        inferred_count = 0

        nk_cols = fact_spec.natural_keys
        state: dict[tuple[Any, ...], dict[str, Any]] = {}
        keyless_rows: list[dict[str, Any]] = []
        existing_key_counts: Counter[tuple[str, str | None, str | None]] = Counter()
        batch_key_counts: Counter[tuple[str, str | None, str | None]] = Counter()
        applied_del_positions: set[str] = set()

        if not existing_fact_df.is_empty():
            existing_dicts = existing_fact_df.to_dicts()
            if nk_cols:
                for r in existing_dicts:
                    state[tuple(r.get(k) for k in nk_cols)] = r
            else:
                for r in existing_dicts:
                    keyless_rows.append(r)
                    r_key = (
                        _canonical_fact_payload(r),
                        _norm_meta_str(r.get("_cdc_pos")),
                        _norm_meta_str(r.get("_cdc_event_ts")),
                    )
                    existing_key_counts[r_key] += 1
                    if r.get("_is_deleted") is True and r.get("_deleted_cdc_pos") is not None:
                        applied_del_positions.add(str(r["_deleted_cdc_pos"]))

        dim_dicts: dict[str, list[dict[str, Any]]] = {
            name: (df.to_dicts() if not df.is_empty() else [])
            for name, df in dim_frames.items()
        }
        updated_dims: set[str] = set()

        for row in incoming_source_rows:
            if not nk_cols:
                event_ts = str(row.get(fact_spec.date_column) or row.get("_cdc_event_ts") or "")
                cdc_pos = _norm_meta_str(row.get("_cdc_pos"))
                cdc_ts = _norm_meta_str(row.get("_cdc_event_ts"))

                if row.get("_is_deleted"):
                    if cdc_pos is not None and cdc_pos in applied_del_positions:
                        continue
                    match_fields: dict[str, Any] = {}
                    for nc in fact_spec.numeric_columns:
                        if nc in row:
                            match_fields[nc] = row.get(nc)
                    for dc in fact_spec.degenerate_columns:
                        if dc in row:
                            match_fields[dc] = row.get(dc)
                    if fact_spec.date_column and fact_spec.date_column in row:
                        match_fields[fact_spec.date_column] = row.get(fact_spec.date_column)
                        match_fields["date_sk"] = date_to_surrogate_key(row.get(fact_spec.date_column))
                    for fk_col, dim_name in fact_spec.foreign_keys.items():
                        d_spec = dim_specs.get(dim_name)
                        if d_spec is not None and fk_col in row:
                            match_fields[d_spec.surrogate_key] = self.scd.resolve_surrogate_key(
                                d_spec, dim_dicts.get(dim_name, []), row.get(fk_col), as_of_ts=event_ts or None
                            )
                    if not match_fields:
                        continue
                    for idx, existing_r in enumerate(keyless_rows):
                        if existing_r.get("_is_deleted") is True:
                            continue
                        if all(existing_r.get(k) == v for k, v in match_fields.items()):
                            if soft_delete:
                                updated_r = dict(existing_r)
                                updated_r["_is_deleted"] = True
                                if cdc_pos is not None:
                                    updated_r["_deleted_cdc_pos"] = cdc_pos
                                    applied_del_positions.add(cdc_pos)
                                keyless_rows[idx] = updated_r
                            else:
                                rem_r = keyless_rows.pop(idx)
                                rem_key = (
                                    _canonical_fact_payload(rem_r),
                                    _norm_meta_str(rem_r.get("_cdc_pos")),
                                    _norm_meta_str(rem_r.get("_cdc_event_ts")),
                                )
                                existing_key_counts[rem_key] -= 1
                                if cdc_pos is not None:
                                    applied_del_positions.add(cdc_pos)
                            stats.deletes += 1
                            break
                    continue

                fact_row: dict[str, Any] = {}
                for nc in fact_spec.numeric_columns:
                    fact_row[nc] = row.get(nc)
                for dc in fact_spec.degenerate_columns:
                    fact_row[dc] = row.get(dc)
                if fact_spec.date_column:
                    fact_row[fact_spec.date_column] = row.get(fact_spec.date_column)
                    fact_row["date_sk"] = date_to_surrogate_key(row.get(fact_spec.date_column))

                missing_dims: list[tuple[DimensionSpec, str, Any]] = []
                for fk_col, dim_name in fact_spec.foreign_keys.items():
                    d_spec = dim_specs.get(dim_name)
                    if d_spec is None:
                        continue
                    nk_val = row.get(fk_col)
                    sk = self.scd.resolve_surrogate_key(
                        d_spec, dim_dicts.get(dim_name, []), nk_val, as_of_ts=event_ts or None
                    )
                    if sk == UNKNOWN_SK and nk_val is not None:
                        missing_dims.append((d_spec, dim_name, nk_val))
                    fact_row[d_spec.surrogate_key] = sk

                row_key = (_canonical_fact_payload(fact_row), cdc_pos, cdc_ts)
                batch_key_counts[row_key] += 1
                if batch_key_counts[row_key] <= existing_key_counts[row_key]:
                    # Idempotent replay: row with same payload and CDC identity already exists.
                    continue

                for d_spec, dim_name, nk_val in missing_dims:
                    d_schema = (
                        dict(dim_frames[dim_name].schema)
                        if dim_name in dim_frames and not dim_frames[dim_name].is_empty()
                        else None
                    )
                    inferred = self.scd.create_inferred_member(
                        d_spec, (nk_val,), event_ts=event_ts or None, existing_schema=d_schema
                    )
                    dim_dicts.setdefault(dim_name, []).append(inferred)
                    updated_dims.add(dim_name)
                    fact_row[d_spec.surrogate_key] = int(inferred[d_spec.surrogate_key])
                    inferred_count += 1

                fact_row["_is_deleted"] = False
                fact_row["_cdc_pos"] = cdc_pos
                fact_row["_cdc_event_ts"] = cdc_ts
                keyless_rows.append(fact_row)
                stats.inserts += 1
                continue

            nk = tuple(row.get(k) for k in nk_cols)
            if row.get("_is_deleted"):
                if soft_delete and nk in state:
                    updated_row = dict(state[nk])
                    updated_row["_is_deleted"] = True
                    state[nk] = updated_row
                    stats.deletes += 1
                elif nk in state:
                    del state[nk]
                    stats.deletes += 1
                continue

            fact_row = {}
            for k in nk_cols:
                fact_row[k] = row.get(k)
            for nc in fact_spec.numeric_columns:
                fact_row[nc] = row.get(nc)
            for dc in fact_spec.degenerate_columns:
                fact_row[dc] = row.get(dc)

            event_ts = str(row.get(fact_spec.date_column) or row.get("_cdc_event_ts") or "")
            if fact_spec.date_column:
                fact_row[fact_spec.date_column] = row.get(fact_spec.date_column)
                fact_row["date_sk"] = date_to_surrogate_key(row.get(fact_spec.date_column))

            for fk_col, dim_name in fact_spec.foreign_keys.items():
                d_spec = dim_specs.get(dim_name)
                if d_spec is None:
                    continue
                nk_val = row.get(fk_col)
                sk = self.scd.resolve_surrogate_key(
                    d_spec, dim_dicts.get(dim_name, []), nk_val, as_of_ts=event_ts or None
                )
                # Late-arriving dimension: create inferred placeholder rather than losing fact row!
                if sk == UNKNOWN_SK and nk_val is not None:
                    d_schema = dict(dim_frames[dim_name].schema) if dim_name in dim_frames and not dim_frames[dim_name].is_empty() else None
                    inferred = self.scd.create_inferred_member(
                        d_spec, (nk_val,), event_ts=event_ts or None, existing_schema=d_schema
                    )
                    dim_dicts.setdefault(dim_name, []).append(inferred)
                    updated_dims.add(dim_name)
                    sk = int(inferred[d_spec.surrogate_key])
                    inferred_count += 1
                fact_row[d_spec.surrogate_key] = sk

            fact_row["_is_deleted"] = False
            if nk in state:
                stats.updates += 1
            else:
                stats.inserts += 1
            state[nk] = fact_row

        out_dims = dict(dim_frames)
        for d_name in updated_dims:
            out_dims[d_name] = pl.DataFrame(dim_dicts[d_name], infer_schema_length=None, strict=False)

        out_rows = list(state.values()) if nk_cols else keyless_rows
        out_fact = pl.DataFrame(out_rows, infer_schema_length=None, strict=False) if out_rows else pl.DataFrame()
        stats.inferred_dims_added = inferred_count
        stats.total_rows = out_fact.height
        return out_fact, out_dims, stats, inferred_count
