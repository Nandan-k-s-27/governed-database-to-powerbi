"""SCD Type 0, Type 1, and Type 2 manager with incremental delta & inferred-member support."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from typing import Any

import polars as pl
from pydantic import BaseModel

from src.config.control_plane import utc_now_iso
from .specs import DimensionSpec
from .surrogate_keys import UNKNOWN_SK, generate_surrogate_key

OPEN_END_TS = "9999-12-31T23:59:59+00:00"


def _parse_utc_ts(value: Any) -> datetime | None:
    """Parse ISO date or datetime strings with any timezone offset into aware UTC datetime."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc) if value.tzinfo else value.replace(tzinfo=timezone.utc)
    s = str(value).strip()
    if not s:
        return None
    # Date-only string 'YYYY-MM-DD'
    if len(s) == 10 and s[4] == "-" and s[7] == "-":
        try:
            return datetime.strptime(s, "%Y-%m-%d").replace(tzinfo=timezone.utc)
        except ValueError:
            return None
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        return dt.astimezone(timezone.utc) if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except ValueError:
        return None


class SCDApplyStats(BaseModel):
    dimension_name: str
    scd_type: int
    inserts: int = 0
    scd1_updates: int = 0
    scd2_new_versions: int = 0
    deletes: int = 0
    unchanged: int = 0
    inferred_members_created: int = 0
    total_rows: int = 0


def _attr_hash(row: dict[str, Any], cols: list[str]) -> str:
    payload = json.dumps({c: row.get(c) for c in sorted(cols)}, sort_keys=True, default=str)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]


def _nk_tuple(row: dict[str, Any], nk_cols: list[str]) -> tuple[Any, ...]:
    return tuple(row.get(k) for k in nk_cols)


class SCDManager:
    """Maintains SCD Type 0 (preserve), Type 1 (overwrite), and Type 2 (versioned history)."""

    def ensure_unknown_member(
        self,
        dim_spec: DimensionSpec,
        rows: list[dict[str, Any]],
        *,
        sample_rows: list[dict[str, Any]] | None = None,
    ) -> list[dict[str, Any]]:
        sk_col = dim_spec.surrogate_key
        if any(r.get(sk_col) == UNKNOWN_SK for r in rows):
            return rows
        # Infer non-string attributes from existing/incoming rows so unknown row doesn't cast Int64/Float64 to String!
        non_string_attrs: set[str] = set()
        for src_r in (rows + (sample_rows or [])):
            for attr in dim_spec.attributes:
                val = src_r.get(attr)
                if val is not None and not isinstance(val, str):
                    non_string_attrs.add(attr)
        unknown: dict[str, Any] = {sk_col: UNKNOWN_SK}
        for nk in dim_spec.natural_keys:
            unknown[nk] = None
        for attr in dim_spec.attributes:
            unknown[attr] = None if attr in non_string_attrs else "Unknown"
        unknown["_is_inferred"] = True
        unknown["_is_deleted"] = False
        if dim_spec.scd_type == 2:
            unknown["effective_start_ts"] = "1900-01-01T00:00:00+00:00"
            unknown["effective_end_ts"] = OPEN_END_TS
            unknown["is_current"] = True
            unknown["version_number"] = 1
        return [unknown] + rows

    def apply_delta(
        self,
        dim_spec: DimensionSpec,
        existing_df: pl.DataFrame,
        incoming_rows: list[dict[str, Any]],
        *,
        change_ts: str | None = None,
    ) -> tuple[pl.DataFrame, SCDApplyStats]:
        ts = change_ts or utc_now_iso()
        stats = SCDApplyStats(dimension_name=dim_spec.name, scd_type=dim_spec.scd_type)
        existing_rows = existing_df.to_dicts() if not existing_df.is_empty() else []
        existing_rows = self.ensure_unknown_member(dim_spec, existing_rows, sample_rows=incoming_rows)

        nk_cols = dim_spec.natural_keys
        sk_col = dim_spec.surrogate_key
        tracked_cols = (
            dim_spec.scd2_tracked_columns
            if dim_spec.scd2_tracked_columns
            else [a for a in dim_spec.attributes if a not in dim_spec.scd0_immutable_columns]
        )
        immutable_set = set(dim_spec.scd0_immutable_columns)

        # Separate historical closed rows vs active current rows
        history_rows: list[dict[str, Any]] = []
        current_by_nk: dict[tuple[Any, ...], dict[str, Any]] = {}
        unknown_rows: list[dict[str, Any]] = []

        for r in existing_rows:
            r.setdefault("_is_deleted", False)
            if r.get(sk_col) == UNKNOWN_SK:
                unknown_rows.append(r)
            elif dim_spec.scd_type == 2 and not r.get("is_current", True):
                history_rows.append(r)
            else:
                current_by_nk[_nk_tuple(r, nk_cols)] = r

        # Order incoming dimension updates chronologically so multi-version batches chain cleanly
        def _in_order(r: dict[str, Any]) -> tuple:
            dt = _parse_utc_ts(r.get("_cdc_event_ts"))
            pos = str(r.get("_cdc_pos") or "0")
            try:
                pos_k = (0, int(pos))
            except ValueError:
                pos_k = (1, pos)
            return (dt or datetime.min.replace(tzinfo=timezone.utc), pos_k, 0 if r.get("_is_deleted") else 1)

        ordered_incoming = sorted(incoming_rows, key=_in_order)

        for raw_in in ordered_incoming:
            nk = _nk_tuple(raw_in, nk_cols)
            cur = current_by_nk.get(nk)
            if raw_in.get("_is_deleted"):
                if cur is None or cur.get("_is_inferred", False):
                    continue
                if cur.get("_is_deleted") is True:
                    continue
                if dim_spec.scd_type == 2:
                    ev_ts = str(raw_in.get("_cdc_event_ts") or ts)
                    closed = dict(cur)
                    closed["effective_end_ts"] = ev_ts
                    closed["is_current"] = False
                    closed["_is_deleted"] = True
                    history_rows.append(closed)
                    del current_by_nk[nk]
                else:
                    flagged = dict(cur)
                    flagged["_is_deleted"] = True
                    current_by_nk[nk] = flagged
                stats.deletes += 1
                continue

            clean_in = {k: raw_in.get(k) for k in nk_cols + dim_spec.attributes if k in raw_in}

            if cur is None:
                # New dimension member (bump version_number past any previously closed/deleted versions)
                prev_max_ver = max(
                    (int(h.get("version_number", 1)) for h in history_rows if _nk_tuple(h, nk_cols) == nk),
                    default=0,
                )
                new_ver = prev_max_ver + 1
                new_rec = dict(clean_in)
                new_rec[sk_col] = generate_surrogate_key(dim_spec.name, nk, version_number=new_ver)
                new_rec["_is_inferred"] = False
                new_rec["_is_deleted"] = False
                if dim_spec.scd_type == 2:
                    new_rec["effective_start_ts"] = str(raw_in.get("_cdc_event_ts") or ts)
                    new_rec["effective_end_ts"] = OPEN_END_TS
                    new_rec["is_current"] = True
                    new_rec["version_number"] = new_ver
                current_by_nk[nk] = new_rec
                stats.inserts += 1
                continue

            # Late-arriving real dimension arrives for a previously inferred placeholder!
            if cur.get("_is_inferred", False):
                upgraded = dict(cur)
                upgraded.update(clean_in)
                upgraded["_is_inferred"] = False
                upgraded["_is_deleted"] = False
                current_by_nk[nk] = upgraded
                stats.scd1_updates += 1
                continue

            # SCD Type 0: preserve original values completely (clear soft-delete flag if re-inserted)
            if dim_spec.scd_type == 0:
                if cur.get("_is_deleted") is True:
                    revived = dict(cur)
                    revived["_is_deleted"] = False
                    current_by_nk[nk] = revived
                    stats.scd1_updates += 1
                else:
                    stats.unchanged += 1
                continue

            if dim_spec.scd_type == 1:
                changed = cur.get("_is_deleted") is True
                updated = dict(cur)
                updated["_is_deleted"] = False
                for attr in dim_spec.attributes:
                    if attr in immutable_set:
                        continue
                    if attr in clean_in and clean_in[attr] != cur.get(attr):
                        updated[attr] = clean_in[attr]
                        changed = True
                if changed:
                    current_by_nk[nk] = updated
                    stats.scd1_updates += 1
                else:
                    stats.unchanged += 1
                continue

            # SCD Type 2: only spawn a new historical version if a TRACKED attribute changed!
            old_hash = _attr_hash(cur, tracked_cols)
            new_hash = _attr_hash(clean_in, tracked_cols)
            if old_hash != new_hash:
                ev_ts = str(raw_in.get("_cdc_event_ts") or ts)
                # Close previous version
                closed = dict(cur)
                closed["effective_end_ts"] = ev_ts
                closed["is_current"] = False
                closed.setdefault("_is_deleted", False)
                history_rows.append(closed)

                new_ver = int(cur.get("version_number", 1)) + 1
                new_rec = dict(cur)
                for attr in dim_spec.attributes:
                    if attr not in immutable_set and attr in clean_in:
                        new_rec[attr] = clean_in[attr]
                new_rec[sk_col] = generate_surrogate_key(dim_spec.name, nk, version_number=new_ver)
                new_rec["effective_start_ts"] = ev_ts
                new_rec["effective_end_ts"] = OPEN_END_TS
                new_rec["is_current"] = True
                new_rec["version_number"] = new_ver
                new_rec["_is_inferred"] = False
                new_rec["_is_deleted"] = False
                current_by_nk[nk] = new_rec
                stats.scd2_new_versions += 1
            else:
                # Apply non-tracked attribute changes in-place (SCD1) without creating a new version!
                changed_nontracked = False
                updated = dict(cur)
                for attr in dim_spec.attributes:
                    if attr not in tracked_cols and attr not in immutable_set and attr in clean_in:
                        if clean_in[attr] != cur.get(attr):
                            updated[attr] = clean_in[attr]
                            changed_nontracked = True
                if changed_nontracked:
                    current_by_nk[nk] = updated
                    stats.scd1_updates += 1
                else:
                    stats.unchanged += 1

        all_rows = unknown_rows + history_rows + list(current_by_nk.values())
        stats.total_rows = len(all_rows)
        return pl.DataFrame(all_rows, infer_schema_length=None, strict=False), stats

    def create_inferred_member(
        self,
        dim_spec: DimensionSpec,
        natural_key_values: tuple[Any, ...],
        *,
        event_ts: str | None = None,
        existing_schema: dict[str, pl.DataType] | None = None,
    ) -> dict[str, Any]:
        """Handle late-arriving dimension when a fact arrives before its dimension row."""
        rec: dict[str, Any] = {
            dim_spec.surrogate_key: generate_surrogate_key(dim_spec.name, natural_key_values, version_number=1),
            "_is_inferred": True,
            "_is_deleted": False,
        }
        for col, val in zip(dim_spec.natural_keys, natural_key_values):
            rec[col] = val
        for attr in dim_spec.attributes:
            dtype = existing_schema.get(attr) if existing_schema else None
            if dtype is not None and not str(dtype).lower().startswith(("utf", "str")):
                # Avoid corrupting numeric/boolean/date columns with a placeholder string
                rec[attr] = None
            else:
                rec[attr] = "Inferred (Pending)"
        if dim_spec.scd_type == 2:
            rec["effective_start_ts"] = "1900-01-01T00:00:00+00:00"
            rec["effective_end_ts"] = OPEN_END_TS
            rec["is_current"] = True
            rec["version_number"] = 1
        return rec

    def resolve_surrogate_key(
        self,
        dim_spec: DimensionSpec,
        dim_rows: list[dict[str, Any]],
        nk_value: Any,
        *,
        as_of_ts: str | None = None,
    ) -> int:
        """Resolve single or composite NK -> SK using UTC point-in-time SCD2 effective windows."""
        if nk_value is None or not dim_spec.natural_keys:
            return UNKNOWN_SK
        nk_cols = dim_spec.natural_keys
        target_tuple = nk_value if isinstance(nk_value, tuple) else (nk_value,)
        if len(target_tuple) != len(nk_cols) or any(v is None for v in target_tuple):
            return UNKNOWN_SK

        matches = [
            r for r in dim_rows
            if r.get(dim_spec.surrogate_key) != UNKNOWN_SK
            and _nk_tuple(r, nk_cols) == target_tuple
        ]
        if not matches:
            return UNKNOWN_SK
        if dim_spec.scd_type == 2 and as_of_ts:
            target_dt = _parse_utc_ts(as_of_ts)
            if target_dt is not None:
                for r in matches:
                    start_dt = _parse_utc_ts(r.get("effective_start_ts")) or datetime(1900, 1, 1, tzinfo=timezone.utc)
                    end_dt = _parse_utc_ts(r.get("effective_end_ts")) or datetime(9999, 12, 31, 23, 59, 59, tzinfo=timezone.utc)
                    if start_dt <= target_dt < end_dt:
                        return int(r[dim_spec.surrogate_key])
            else:
                for r in matches:
                    start = str(r.get("effective_start_ts") or "1900-01-01")
                    end = str(r.get("effective_end_ts") or OPEN_END_TS)
                    if start <= as_of_ts < end:
                        return int(r[dim_spec.surrogate_key])
        current = [r for r in matches if r.get("is_current", True)]
        chosen = current[-1] if current else matches[-1]
        return int(chosen[dim_spec.surrogate_key])
