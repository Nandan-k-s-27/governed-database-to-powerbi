"""Deterministic schema fingerprinting and granular column-level drift classification."""

from __future__ import annotations

import hashlib
import json
import re
from typing import Literal

from pydantic import BaseModel, Field

from src.connectors.base_connector import DiscoveredTable

DriftClass = Literal["NONE", "COMPATIBLE", "POTENTIALLY_BREAKING", "BREAKING"]


class SchemaChange(BaseModel):
    change_type: str
    column_name: str | None = None
    old_value: str | None = None
    new_value: str | None = None
    severity: DriftClass


class SchemaDriftReport(BaseModel):
    table_id: str
    old_fingerprint: str | None
    new_fingerprint: str
    drift_class: DriftClass
    changes: list[SchemaChange] = Field(default_factory=list)
    requires_publication_halt: bool = False
    requires_governance_review: bool = False


def canonical_schema_dict(table: DiscoveredTable) -> dict:
    """Canonical representation independent of column ordering noise where appropriate."""
    return {
        "schema_name": table.schema_name,
        "table_name": table.table_name,
        "primary_keys": sorted(table.primary_keys),
        "foreign_keys": sorted(
            [
                {
                    "constrained": fk.constrained_columns,
                    "referred_schema": fk.referred_schema,
                    "referred_table": fk.referred_table,
                    "referred_columns": fk.referred_columns,
                }
                for fk in table.foreign_keys
            ],
            key=lambda x: json.dumps(x, sort_keys=True),
        ),
        "columns": [
            {
                "name": col.name,
                "data_type": col.data_type.upper().strip(),
                "nullable": bool(col.nullable),
                "is_primary_key": bool(col.is_primary_key),
            }
            for col in sorted(table.columns, key=lambda c: c.name.lower())
        ],
    }


def compute_schema_fingerprint(table: DiscoveredTable) -> str:
    payload = json.dumps(canonical_schema_dict(table), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _type_family(sql_type: str) -> str:
    t = sql_type.upper()
    if any(k in t for k in ("INT", "BIGINT", "SMALLINT", "TINYINT", "SERIAL")):
        return "INTEGER"
    if any(k in t for k in ("DECIMAL", "NUMERIC", "FLOAT", "DOUBLE", "REAL", "MONEY")):
        return "NUMERIC"
    if any(k in t for k in ("BOOL", "BIT")):
        return "BOOLEAN"
    if any(k in t for k in ("DATE", "TIME", "TIMESTAMP")):
        return "TEMPORAL"
    if any(k in t for k in ("CHAR", "TEXT", "CLOB", "STRING", "VARCHAR", "NVARCHAR", "UUID")):
        return "STRING"
    if any(k in t for k in ("BLOB", "BINARY", "BYTEA")):
        return "BINARY"
    return "OTHER"


def _parse_type_params(sql_type: str) -> tuple[int | None, int | None]:
    m = re.search(r"\(\s*(\d+)\s*(?:,\s*(\d+)\s*)?\)", sql_type)
    if not m:
        return None, None
    return int(m.group(1)), (int(m.group(2)) if m.group(2) is not None else None)


def _is_safe_widening(old_type: str, new_type: str) -> bool:
    o_up, n_up = old_type.upper(), new_type.upper()
    o_fam, n_fam = _type_family(o_up), _type_family(n_up)
    if o_fam == "INTEGER" and n_fam == "NUMERIC":
        return True
    if o_fam == "INTEGER" and n_fam == "INTEGER":
        rank = {"TINYINT": 1, "SMALLINT": 2, "INT": 3, "INTEGER": 3, "BIGINT": 4}
        o_r = max((v for k, v in rank.items() if k in o_up), default=3)
        n_r = max((v for k, v in rank.items() if k in n_up), default=3)
        return n_r >= o_r
    if o_fam == "NUMERIC" and n_fam == "NUMERIC":
        o_p, o_s = _parse_type_params(o_up)
        n_p, n_s = _parse_type_params(n_up)
        if o_p is not None and n_p is not None:
            o_int = o_p - (o_s or 0)
            n_int = n_p - (n_s or 0)
            return n_int >= o_int and (n_s or 0) >= (o_s or 0)
        if "DOUBLE" in n_up and ("FLOAT" in o_up or "REAL" in o_up):
            return True
    if o_fam == "STRING" and n_fam == "STRING":
        if any(tok in n_up for tok in ("TEXT", "CLOB", "MAX")):
            return True
        o_len, _ = _parse_type_params(o_up)
        n_len, _ = _parse_type_params(n_up)
        if o_len is not None and n_len is not None:
            return n_len >= o_len
    return False


_SEVERITY_RANK: dict[DriftClass, int] = {
    "NONE": 0,
    "COMPATIBLE": 1,
    "POTENTIALLY_BREAKING": 2,
    "BREAKING": 3,
}


def _max_severity(a: DriftClass, b: DriftClass) -> DriftClass:
    return a if _SEVERITY_RANK[a] >= _SEVERITY_RANK[b] else b


def compare_schemas(
    table_id: str,
    old_schema: dict | None,
    new_table: DiscoveredTable,
) -> SchemaDriftReport:
    """Compare previous canonical schema dict against newly discovered table."""
    new_canonical = canonical_schema_dict(new_table)
    new_fp = compute_schema_fingerprint(new_table)

    if old_schema is None:
        return SchemaDriftReport(
            table_id=table_id,
            old_fingerprint=None,
            new_fingerprint=new_fp,
            drift_class="NONE",
            changes=[],
            requires_publication_halt=False,
            requires_governance_review=True,
        )

    old_fp = hashlib.sha256(
        json.dumps(old_schema, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    if old_fp == new_fp:
        return SchemaDriftReport(
            table_id=table_id,
            old_fingerprint=old_fp,
            new_fingerprint=new_fp,
            drift_class="NONE",
        )

    changes: list[SchemaChange] = []
    worst: DriftClass = "NONE"
    needs_gov = False

    old_cols = {c["name"]: c for c in old_schema.get("columns", [])}
    new_cols = {c["name"]: c for c in new_canonical.get("columns", [])}

    removed = sorted(set(old_cols) - set(new_cols))
    added = sorted(set(new_cols) - set(old_cols))

    # Detect rename candidates (1-to-1 same type family)
    rename_pairs: set[tuple[str, str]] = set()
    remaining_added = list(added)
    for r_name in list(removed):
        r_fam = _type_family(old_cols[r_name]["data_type"])
        matches = [a for a in remaining_added if _type_family(new_cols[a]["data_type"]) == r_fam]
        if len(matches) == 1 and len(removed) == len(added):
            rename_pairs.add((r_name, matches[0]))
            remaining_added.remove(matches[0])

    for old_name, new_name in rename_pairs:
        sev: DriftClass = "POTENTIALLY_BREAKING"
        changes.append(
            SchemaChange(
                change_type="COLUMN_RENAMED_CANDIDATE",
                column_name=new_name,
                old_value=old_name,
                new_value=new_name,
                severity=sev,
            )
        )
        worst = _max_severity(worst, sev)
        needs_gov = True

    paired_old = {o for o, _ in rename_pairs}
    paired_new = {n for _, n in rename_pairs}

    for r_name in removed:
        if r_name in paired_old:
            continue
        sev = "BREAKING"
        changes.append(
            SchemaChange(
                change_type="COLUMN_REMOVED",
                column_name=r_name,
                old_value=old_cols[r_name]["data_type"],
                severity=sev,
            )
        )
        worst = _max_severity(worst, sev)

    for a_name in added:
        if a_name in paired_new:
            continue
        col = new_cols[a_name]
        sev = "COMPATIBLE" if col["nullable"] else "POTENTIALLY_BREAKING"
        changes.append(
            SchemaChange(
                change_type="COLUMN_ADDED",
                column_name=a_name,
                new_value=f"{col['data_type']} nullable={col['nullable']}",
                severity=sev,
            )
        )
        worst = _max_severity(worst, sev)
        needs_gov = True

    for col_name in sorted(set(old_cols) & set(new_cols)):
        oc, nc = old_cols[col_name], new_cols[col_name]
        if oc["data_type"] != nc["data_type"]:
            if _is_safe_widening(oc["data_type"], nc["data_type"]):
                sev = "COMPATIBLE"
            else:
                sev = "BREAKING"
            changes.append(
                SchemaChange(
                    change_type="COLUMN_TYPE_CHANGED",
                    column_name=col_name,
                    old_value=oc["data_type"],
                    new_value=nc["data_type"],
                    severity=sev,
                )
            )
            worst = _max_severity(worst, sev)
            needs_gov = True
        if oc["nullable"] and not nc["nullable"]:
            sev = "POTENTIALLY_BREAKING"
            changes.append(
                SchemaChange(
                    change_type="NULLABILITY_TIGHTENED",
                    column_name=col_name,
                    old_value="nullable=True",
                    new_value="nullable=False",
                    severity=sev,
                )
            )
            worst = _max_severity(worst, sev)

    if old_schema.get("primary_keys", []) != new_canonical.get("primary_keys", []):
        sev = "BREAKING"
        changes.append(
            SchemaChange(
                change_type="PRIMARY_KEY_CHANGED",
                old_value=json.dumps(old_schema.get("primary_keys", [])),
                new_value=json.dumps(new_canonical.get("primary_keys", [])),
                severity=sev,
            )
        )
        worst = _max_severity(worst, sev)

    if old_schema.get("foreign_keys", []) != new_canonical.get("foreign_keys", []):
        sev = "POTENTIALLY_BREAKING"
        changes.append(
            SchemaChange(
                change_type="FOREIGN_KEY_CHANGED",
                old_value=json.dumps(old_schema.get("foreign_keys", [])),
                new_value=json.dumps(new_canonical.get("foreign_keys", [])),
                severity=sev,
            )
        )
        worst = _max_severity(worst, sev)

    return SchemaDriftReport(
        table_id=table_id,
        old_fingerprint=old_fp,
        new_fingerprint=new_fp,
        drift_class=worst,
        changes=changes,
        requires_publication_halt=(worst == "BREAKING"),
        requires_governance_review=needs_gov,
    )
