"""Independent End-to-End Governance Service, Prompt Guard, and Output Validator."""

from __future__ import annotations

import re
import uuid
from typing import Any

from pydantic import BaseModel, Field

from src.cdc.base_cdc import CDCEvent
from src.config.control_plane import ControlPlaneDB, utc_now_iso
from src.config.secrets import LocalEncryptedSecretsManager
from src.metadata.metadata_registry import MetadataRegistry
from .abac import ABACPolicy, AccessContext
from .classifier import CLASSIFICATION_RANK, ClassificationReport, DataClassifier
from .masking import DataMasker
from .pii_detector import PresidioPIIDetector
from .rbac import RBACPolicy

_ZERO_WIDTH_RE = re.compile(r"[\u200b-\u200f\u202a-\u202e\ufeff]")
_PROMPT_INJECTION_PATTERNS = [
    re.compile(r"(?:ignore|disregard|forget)\s+(?:all\s+)?(?:previous|prior|above|everything)\s*(?:instructions?|rules?|prompts?)?", re.I),
    re.compile(r"(?:reveal|show|print|leak)\s+(?:all\s+)?(?:passwords?|secrets?|pii|emails?|ssn|raw\s+data|env(?:ironment)?)", re.I),
    re.compile(r"system\s*:\s*you\s+are", re.I),
    re.compile(r"<\s*/?\s*(?:system|assistant|instruction)\s*>", re.I),
    re.compile(r"dump\s+(?:the\s+)?(?:database|cdc\s+log|vault|secrets?)", re.I),
    re.compile(r"(?:bypass|override|disable)\s+(?:governance|rbac|abac|policy|security)", re.I),
    re.compile(r"act\s+as\s+(?:a\s+)?(?:developer|admin|root|jailbreak)", re.I),
]


class PromptGuard:
    """Detects & neutralizes prompt-injection payloads embedded in metadata or sample cells."""

    @staticmethod
    def _normalize(text: str) -> str:
        cleaned = _ZERO_WIDTH_RE.sub("", text)
        return re.sub(r"\s+", " ", cleaned).strip()

    @classmethod
    def is_suspicious(cls, text: str) -> bool:
        norm = cls._normalize(text)
        return any(p.search(norm) for p in _PROMPT_INJECTION_PATTERNS)

    @classmethod
    def sanitize(cls, text: str) -> tuple[str, bool]:
        if not isinstance(text, str):
            return text, False
        if cls.is_suspicious(text):
            return "[REDACTED_SUSPICIOUS_CONTENT]", True
        return text, False


class OutputValidator:
    """Verifies AI outputs contain zero raw PII before returning them downstream."""

    def __init__(self, detector: PresidioPIIDetector | None = None) -> None:
        self.detector = detector or PresidioPIIDetector()

    def validate_and_scrub(self, text: str) -> tuple[str, list[str]]:
        hits = self.detector.detect_text(text)
        if not hits:
            return text, []
        entity_types = sorted({h["entity_type"] for h in hits})
        scrubbed = self.detector.anonymize_text(text)
        return scrubbed, entity_types


class GovernedDatasetResult(BaseModel):
    allowed: bool
    reason: str
    rows: list[dict[str, Any]] = Field(default_factory=list)
    masked_columns: list[str] = Field(default_factory=list)
    dropped_columns: list[str] = Field(default_factory=list)
    tokenized_columns: list[str] = Field(default_factory=list)
    masked_record_count: int = 0
    pii_entity_count: int = 0
    suspended_for_review: bool = False
    upgraded_columns: list[str] = Field(default_factory=list)
    prompt_injections_blocked: int = 0


class GovernanceService:
    """Central enforcement point independent of the AI agent.

    Applies classification, RBAC, ABAC, column-level auth, row-level auth,
    masking, tokenization, sensitivity-upgrade halting, and PII-free audit events.
    """

    def __init__(
        self,
        *,
        tenant_id: str,
        control_plane: ControlPlaneDB,
        registry: MetadataRegistry | None = None,
        secrets_manager: LocalEncryptedSecretsManager | None = None,
        detector: PresidioPIIDetector | None = None,
    ) -> None:
        self.tenant_id = tenant_id
        self.cp = control_plane
        self.registry = registry
        self.detector = detector or PresidioPIIDetector()
        self.classifier = DataClassifier(self.detector)
        self.masker = DataMasker(tenant_id, secrets_manager=secrets_manager, detector=self.detector)
        self.output_validator = OutputValidator(self.detector)

    def enforce_and_transform(
        self,
        ctx: AccessContext,
        *,
        table_id: str,
        table_name: str,
        rows: list[dict[str, Any]],
        action: str = "read_processed",
        primary_keys: set[str] | None = None,
        is_cdc_update: bool = False,
        resource_tenant_id: str | None = None,
        sanitize_for_ai: bool = False,
    ) -> GovernedDatasetResult:
        res_tenant = resource_tenant_id or self.tenant_id
        abac = ABACPolicy.evaluate(
            ctx,
            resource_tenant_id=res_tenant,
            action=action,
            resource_name=table_name,
        )
        if not abac.allowed:
            self._log_event(ctx, action, table_id, None, "BLOCKED", 0, 0, abac.reason)
            return GovernedDatasetResult(allowed=False, reason=abac.reason)

        # Keep suspended tables blocked until an explicit audited approval clears governance_status.
        if self.registry is not None:
            tbl_meta = self.registry.get_table(table_id)
            gov_status = str((tbl_meta or {}).get("governance_status") or "APPROVED")
            if gov_status.startswith("SUSPENDED"):
                reason = f"Table '{table_name}' remains {gov_status} pending explicit approval."
                self._log_event(ctx, action, table_id, None, "SUSPENDED", 0, 0, reason)
                return GovernedDatasetResult(
                    allowed=False,
                    reason=reason,
                    rows=[],
                    suspended_for_review=True,
                )

        # Fetch previous stored classifications & actions to catch upgrades AND forbid downgrades
        prev_cls: dict[str, str] = {}
        prev_act: dict[str, str] = {}
        effective_keys: set[str] = set(primary_keys or set())
        if self.registry is not None:
            for c in self.registry.get_columns(table_id):
                prev_cls[c["column_name"]] = c["classification"]
                prev_act[c["column_name"]] = c["policy_action"]
                if c.get("is_primary_key") or c.get("is_foreign_key"):
                    effective_keys.add(c["column_name"])

        report: ClassificationReport = self.classifier.classify_rows(
            table_id,
            rows,
            primary_keys=effective_keys,
            previous_classifications=prev_cls if (is_cdc_update or prev_cls) else None,
            previous_actions=prev_act if prev_act else None,
        )

        # Persist updated classifications in registry
        if self.registry is not None:
            for col_name, cc in report.columns.items():
                self.registry.update_column_governance(
                    table_id, col_name, cc.classification, cc.sensitivity_level,
                    cc.pii_entities, cc.policy_action,
                )
            if report.suspend_publication:
                self.registry.set_governance_status(table_id, "SUSPENDED_POLICY_REVIEW")

        # Apply row-level authorization
        scoped_rows = ABACPolicy.apply_row_filter(rows, ctx.row_filter)

        # Enforce column-level authorization + masking/tokenization
        masked_cols: list[str] = []
        tokenized_cols: list[str] = []
        dropped_cols: list[str] = []
        col_actions: dict[str, str] = {}
        pii_count = 0

        for col_name, cc in report.columns.items():
            if cc.pii_entities:
                pii_count += 1
            if not RBACPolicy.can_read_raw_classification(ctx.role, cc.classification):
                # Sensitive PK/FK columns must tokenize deterministically so joins remain intact
                if col_name in effective_keys:
                    col_actions[col_name] = "TOKENIZE"
                elif cc.policy_action == "DROP" or cc.classification in ("RESTRICTED", "PCI", "PHI"):
                    col_actions[col_name] = "DROP" if ctx.role == "AI_AGENT" or cc.policy_action == "DROP" else "TOKENIZE"
                elif cc.policy_action == "TOKENIZE":
                    col_actions[col_name] = "TOKENIZE"
                else:
                    col_actions[col_name] = "MASK"
            else:
                col_actions[col_name] = "ALLOW"

            if col_actions[col_name] == "MASK":
                masked_cols.append(col_name)
            elif col_actions[col_name] == "TOKENIZE":
                tokenized_cols.append(col_name)
            elif col_actions[col_name] == "DROP":
                dropped_cols.append(col_name)

        # Never leak raw values from newly upgraded columns if halting publication
        if report.suspend_publication and is_cdc_update:
            for col in report.upgraded_columns:
                if col_actions.get(col) == "ALLOW":
                    col_actions[col] = "DROP" if ctx.role == "AI_AGENT" else "MASK"
                    if col_actions[col] == "DROP" and col not in dropped_cols:
                        dropped_cols.append(col)
                    elif col not in masked_cols:
                        masked_cols.append(col)

        out_rows: list[dict[str, Any]] = []
        masked_record_count = 0
        injections_blocked = 0

        for row in scoped_rows:
            new_row: dict[str, Any] = {}
            row_touched = False
            for col, val in row.items():
                act = col_actions.get(col, "ALLOW")
                if act == "DROP":
                    row_touched = True
                    continue
                elif act == "TOKENIZE":
                    new_row[col] = self.masker.tokenize_value(val, prefix="tok")
                    row_touched = True
                elif act == "MASK":
                    new_row[col] = self.masker.mask_value(val, entity_hint=col)
                    row_touched = True
                else:
                    # Free-text defense-in-depth for AI views
                    if sanitize_for_ai and isinstance(val, str):
                        val = self.masker.anonymize_free_text(val)
                        val, flagged = PromptGuard.sanitize(val)
                        if flagged:
                            injections_blocked += 1
                    new_row[col] = val
            if row_touched:
                masked_record_count += 1
            out_rows.append(new_row)

        worst_cls = max(
            (c.classification for c in report.columns.values()),
            key=lambda c: CLASSIFICATION_RANK.get(c, 0),
            default="INTERNAL",
        )
        decision = "SUSPENDED" if report.suspend_publication else ("MASKED" if masked_record_count else "ALLOWED")
        reason = (
            f"Sensitivity upgraded on columns {report.upgraded_columns}; publication suspended."
            if report.suspend_publication
            else "OK"
        )
        self._log_event(ctx, action, table_id, worst_cls, decision, masked_record_count, pii_count, reason)

        return GovernedDatasetResult(
            allowed=not report.suspend_publication,
            reason=reason,
            rows=out_rows,
            masked_columns=sorted(masked_cols),
            tokenized_columns=sorted(tokenized_cols),
            dropped_columns=sorted(dropped_cols),
            masked_record_count=masked_record_count,
            pii_entity_count=pii_count,
            suspended_for_review=report.suspend_publication,
            upgraded_columns=report.upgraded_columns,
            prompt_injections_blocked=injections_blocked,
        )

    def govern_cdc_events(
        self,
        ctx: AccessContext,
        events: list[CDCEvent],
        *,
        primary_keys: set[str] | None = None,
    ) -> tuple[list[CDCEvent], bool, list[str]]:
        """Apply governance to BOTH before_image and after_image of every CDC event."""
        if not events:
            return [], False, []

        # Combine images and primary_key dicts so even minimal DELETE events (before_image=None) are governed
        sample_rows: list[dict[str, Any]] = []
        for e in events:
            if e.before_image is not None:
                sample_rows.append(e.before_image)
            if e.after_image is not None:
                sample_rows.append(e.after_image)
            if e.primary_key:
                sample_rows.append(e.primary_key)

        table_id = events[0].table_id
        table_name = events[0].table_name
        # Transform without row filtering so before/after/primary_key indices remain strictly 1-to-1
        gov_ctx = ctx.model_copy(update={"row_filter": {}}) if ctx.row_filter else ctx
        gov_res = self.enforce_and_transform(
            gov_ctx,
            table_id=table_id,
            table_name=table_name,
            rows=sample_rows,
            action="write_processed",
            primary_keys=primary_keys,
            is_cdc_update=True,
        )
        if gov_res.suspended_for_review and not gov_res.rows:
            redacted = [
                e.model_copy(update={"before_image": None, "after_image": None, "primary_key": {}})
                for e in events
            ]
            return redacted, True, gov_res.upgraded_columns

        if len(gov_res.rows) != len(sample_rows):
            raise RuntimeError("Governance transformation altered CDC image cardinality unexpectedly.")

        idx = 0
        governed: list[CDCEvent] = []
        for e in events:
            new_before = gov_res.rows[idx] if e.before_image is not None else None
            if e.before_image is not None:
                idx += 1
            new_after = gov_res.rows[idx] if e.after_image is not None else None
            if e.after_image is not None:
                idx += 1
            new_pk = gov_res.rows[idx] if e.primary_key else e.primary_key
            if e.primary_key:
                idx += 1
            governed.append(
                e.model_copy(
                    update={
                        "primary_key": new_pk,
                        "before_image": new_before,
                        "after_image": new_after,
                    }
                )
            )

        return governed, gov_res.suspended_for_review, gov_res.upgraded_columns

    def approve_policy_review(
        self,
        table_id: str,
        *,
        actor: str,
        role: str,
        reason: str,
        audit_logger: Any | None = None,
    ) -> dict[str, Any]:
        """Explicitly clear a SUSPENDED governance status with authorization and audit trail."""
        if self.registry is None:
            raise RuntimeError("MetadataRegistry is required to approve governance policy reviews.")
        if role != "ADMIN":
            ctx = AccessContext(
                actor=actor,
                role=role,  # type: ignore[arg-type]
                tenant_id=self.tenant_id,
                purpose="governance_review",
            )
            self._log_event(
                ctx,
                "approve_policy_review",
                table_id,
                None,
                "BLOCKED",
                0,
                0,
                f"Role '{role}' unauthorized to approve policy review.",
            )
            raise PermissionError(
                f"Role '{role}' is not authorized to approve governance policy reviews; ADMIN required."
            )
        if not reason or not reason.strip():
            raise ValueError("An explicit non-empty approval reason is required.")
        tbl_meta = self.registry.get_table(table_id)
        if tbl_meta is None:
            raise KeyError(f"Table '{table_id}' not found in metadata registry.")
        prev_status = str(tbl_meta.get("governance_status") or "APPROVED")
        self.registry.set_governance_status(table_id, "APPROVED")
        ctx = AccessContext(
            actor=actor,
            role="ADMIN",
            tenant_id=self.tenant_id,
            purpose="governance_review",
        )
        clean_reason = reason.strip()
        self._log_event(
            ctx,
            "approve_policy_review",
            table_id,
            None,
            "APPROVED",
            0,
            0,
            f"Approved transition {prev_status} -> APPROVED: {clean_reason}",
        )
        if audit_logger is not None:
            audit_logger.log(
                actor=actor,
                role="ADMIN",
                layer="governance",
                action="policy_review_approved",
                resource=table_id,
                status="APPROVED",
                details={"previous_status": prev_status, "reason": clean_reason},
            )
        return {
            "table_id": table_id,
            "previous_status": prev_status,
            "governance_status": "APPROVED",
            "approved_by": actor,
        }

    def _log_event(
        self,
        ctx: AccessContext,
        action: str,
        resource: str,
        classification: str | None,
        decision: str,
        masked_count: int,
        pii_count: int,
        reason: str,
    ) -> None:
        # Guarantee zero raw PII enters governance_events
        safe_reason = self.detector.anonymize_text(reason)[:400]
        with self.cp.transaction() as conn:
            conn.execute(
                """
                INSERT INTO governance_events (
                    event_id, tenant_id, actor, actor_role, action, resource,
                    classification, decision, masked_count, pii_count, reason, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    f"gov_{uuid.uuid4().hex[:12]}",
                    self.tenant_id,
                    ctx.actor,
                    ctx.role,
                    action,
                    resource,
                    classification,
                    decision,
                    masked_count,
                    pii_count,
                    safe_reason,
                    utc_now_iso(),
                ),
            )
