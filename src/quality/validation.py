"""Configurable Data Quality validation rules and batch scoring."""

from __future__ import annotations

import json
import uuid
from datetime import datetime
from typing import Any, Callable, Literal

from pydantic import BaseModel, Field

from src.cdc.base_cdc import CDCEvent
from src.config.control_plane import ControlPlaneDB, utc_now_iso

RuleType = Literal[
    "not_null",
    "unique_pk",
    "valid_date",
    "numeric_min",
    "numeric_max",
    "allowed_values",
    "fk_exists",
    "type_check",
]


class QualityRule(BaseModel):
    rule_id: str
    rule_type: RuleType
    columns: list[str]
    params: dict[str, Any] = Field(default_factory=dict)
    description: str = ""


class RuleFailure(BaseModel):
    rule_id: str
    rule_type: str
    failed_count: int
    description: str = ""


class QualityReport(BaseModel):
    report_id: str
    tenant_id: str
    batch_id: str
    table_id: str
    total_records: int
    valid_records: int
    invalid_records: int
    quarantined_records: int
    quality_score: float
    failed_rules: list[RuleFailure] = Field(default_factory=list)


class ValidationOutcome(BaseModel):
    valid_rows: list[dict[str, Any]] = Field(default_factory=list)
    invalid_rows: list[dict[str, Any]] = Field(default_factory=list)
    report: QualityReport


def _is_valid_date(val: Any) -> bool:
    if val is None:
        return True
    if isinstance(val, datetime):
        return True
    s = str(val).strip()
    for fmt in ("%Y-%m-%d", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M:%S"):
        try:
            datetime.strptime(s[: len(fmt) + 2 if "T" in fmt else len(fmt)].rstrip("Z"), fmt)
            return True
        except ValueError:
            pass
    try:
        datetime.fromisoformat(s.replace("Z", "+00:00"))
        return True
    except ValueError:
        return False


def _matches_type(val: Any, expected: str) -> bool:
    if val is None:
        return True
    exp = expected.lower()
    if exp in ("int", "integer", "bigint"):
        return isinstance(val, int) and not isinstance(val, bool)
    if exp in ("float", "numeric", "decimal", "double"):
        return isinstance(val, (int, float)) and not isinstance(val, bool)
    if exp in ("str", "string", "text"):
        return isinstance(val, str)
    if exp in ("bool", "boolean"):
        return isinstance(val, bool)
    return True


class DataQualityEngine:
    """Validates batches BEFORE publication; routes invalid rows to quarantine."""

    def __init__(self, control_plane: ControlPlaneDB, tenant_id: str) -> None:
        self.cp = control_plane
        self.tenant_id = tenant_id

    def validate_batch(
        self,
        *,
        batch_id: str,
        table_id: str,
        rows: list[dict[str, Any]],
        rules: list[QualityRule],
        reference_keys: dict[str, set[Any]] | None = None,
        allowed_columns: set[str] | None = None,
    ) -> ValidationOutcome:
        refs = reference_keys or {}
        row_failures: list[list[str]] = [[] for _ in rows]
        rule_counts: dict[str, int] = {r.rule_id: 0 for r in rules}
        rule_meta: dict[str, QualityRule] = {r.rule_id: r for r in rules}

        # Check unexpected schema columns if contract provided
        schema_failures = 0
        if allowed_columns is not None and rows:
            for idx, row in enumerate(rows):
                extra = set(row.keys()) - allowed_columns
                if extra:
                    row_failures[idx].append(f"unexpected_columns:{sorted(extra)}")
                    schema_failures += 1

        # Evaluate row-level & dataset-level rules
        for rule in rules:
            if rule.rule_type == "not_null":
                for idx, row in enumerate(rows):
                    if any(row.get(c) is None or row.get(c) == "" for c in rule.columns):
                        row_failures[idx].append(rule.rule_id)
                        rule_counts[rule.rule_id] += 1

            elif rule.rule_type == "unique_pk":
                seen: set[tuple[Any, ...]] = set()
                for idx, row in enumerate(rows):
                    key = tuple(row.get(c) for c in rule.columns)
                    if any(v is None for v in key) or key in seen:
                        row_failures[idx].append(rule.rule_id)
                        rule_counts[rule.rule_id] += 1
                    else:
                        seen.add(key)

            elif rule.rule_type == "valid_date":
                for idx, row in enumerate(rows):
                    if any(not _is_valid_date(row.get(c)) for c in rule.columns):
                        row_failures[idx].append(rule.rule_id)
                        rule_counts[rule.rule_id] += 1

            elif rule.rule_type == "numeric_min":
                min_val = float(rule.params["min"])
                for idx, row in enumerate(rows):
                    bad = False
                    for c in rule.columns:
                        v = row.get(c)
                        if v is not None:
                            try:
                                if float(v) < min_val:
                                    bad = True
                            except (TypeError, ValueError):
                                bad = True
                    if bad:
                        row_failures[idx].append(rule.rule_id)
                        rule_counts[rule.rule_id] += 1

            elif rule.rule_type == "numeric_max":
                max_val = float(rule.params["max"])
                for idx, row in enumerate(rows):
                    bad = False
                    for c in rule.columns:
                        v = row.get(c)
                        if v is not None:
                            try:
                                if float(v) > max_val:
                                    bad = True
                            except (TypeError, ValueError):
                                bad = True
                    if bad:
                        row_failures[idx].append(rule.rule_id)
                        rule_counts[rule.rule_id] += 1

            elif rule.rule_type == "allowed_values":
                allowed = set(rule.params["values"])
                for idx, row in enumerate(rows):
                    if any(row.get(c) is not None and row.get(c) not in allowed for c in rule.columns):
                        row_failures[idx].append(rule.rule_id)
                        rule_counts[rule.rule_id] += 1

            elif rule.rule_type == "fk_exists":
                ref_set = refs.get(rule.params.get("ref_key", rule.rule_id))
                if ref_set is not None:
                    for idx, row in enumerate(rows):
                        for c in rule.columns:
                            v = row.get(c)
                            if v is not None and v not in ref_set:
                                row_failures[idx].append(rule.rule_id)
                                rule_counts[rule.rule_id] += 1
                                break

            elif rule.rule_type == "type_check":
                expected = str(rule.params["expected_type"])
                for idx, row in enumerate(rows):
                    if any(not _matches_type(row.get(c), expected) for c in rule.columns):
                        row_failures[idx].append(rule.rule_id)
                        rule_counts[rule.rule_id] += 1

        valid_rows: list[dict[str, Any]] = []
        invalid_rows: list[dict[str, Any]] = []
        now = utc_now_iso()
        for row, reasons in zip(rows, row_failures):
            if reasons:
                bad_copy = dict(row)
                bad_copy["_dq_failed_rules"] = json.dumps(sorted(set(reasons)))
                bad_copy["_dq_quarantined_at"] = now
                invalid_rows.append(bad_copy)
            else:
                valid_rows.append(row)

        total = len(rows)
        valid_cnt = len(valid_rows)
        invalid_cnt = len(invalid_rows)
        score = round((valid_cnt / total) * 100.0, 2) if total > 0 else 100.0

        failed_list = [
            RuleFailure(
                rule_id=rid,
                rule_type=rule_meta[rid].rule_type,
                failed_count=cnt,
                description=rule_meta[rid].description,
            )
            for rid, cnt in rule_counts.items()
            if cnt > 0
        ]
        if schema_failures > 0:
            failed_list.append(
                RuleFailure(
                    rule_id="schema_contract",
                    rule_type="unexpected_columns",
                    failed_count=schema_failures,
                    description="Unexpected columns detected in batch payload",
                )
            )

        report = QualityReport(
            report_id=f"dq_{uuid.uuid4().hex[:12]}",
            tenant_id=self.tenant_id,
            batch_id=batch_id,
            table_id=table_id,
            total_records=total,
            valid_records=valid_cnt,
            invalid_records=invalid_cnt,
            quarantined_records=invalid_cnt,
            quality_score=score,
            failed_rules=failed_list,
        )
        self._persist_report(report)
        return ValidationOutcome(valid_rows=valid_rows, invalid_rows=invalid_rows, report=report)

    def validate_cdc_events(self, events: list[CDCEvent]) -> tuple[list[CDCEvent], list[CDCEvent]]:
        """Validate CDC operation codes and presence of primary keys / required images."""
        valid: list[CDCEvent] = []
        invalid: list[CDCEvent] = []
        seen_ids: set[str] = set()
        for ev in events:
            ok = (
                ev.operation in ("INSERT", "UPDATE", "DELETE")
                and bool(ev.primary_key)
                and ev.event_id not in seen_ids
                and (ev.after_image is not None if ev.operation in ("INSERT", "UPDATE") else True)
            )
            if ok:
                seen_ids.add(ev.event_id)
                valid.append(ev)
            else:
                invalid.append(ev)
        return valid, invalid

    def _persist_report(self, report: QualityReport) -> None:
        with self.cp.transaction() as conn:
            conn.execute(
                """
                INSERT INTO quality_reports (
                    report_id, tenant_id, batch_id, table_id, total_records,
                    valid_records, invalid_records, quarantined_records,
                    quality_score, failed_rules_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    report.report_id,
                    report.tenant_id,
                    report.batch_id,
                    report.table_id,
                    report.total_records,
                    report.valid_records,
                    report.invalid_records,
                    report.quarantined_records,
                    report.quality_score,
                    json.dumps([f.model_dump() for f in report.failed_rules]),
                    utc_now_iso(),
                ),
            )
