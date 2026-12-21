"""Attribute-Based Access Control (ABAC) enforcing tenant, purpose, and row-level rules."""

from __future__ import annotations

from typing import Any, Callable

from pydantic import BaseModel, Field

from .classifier import CLASSIFICATION_RANK
from .rbac import RBACPolicy, RoleName

_ALLOWED_PURPOSES: dict[RoleName, set[str]] = {
    "ADMIN": {"*"},
    "DATA_ENGINEER": {"ingestion", "transformation", "quality", "monitoring", "analytics"},
    "ANALYST": {"analytics", "bi_export", "forecasting", "monitoring"},
    "AI_AGENT": {"ai_modeling", "forecasting"},
    "VIEWER": {"analytics", "monitoring"},
}


class AccessContext(BaseModel):
    actor: str
    role: RoleName
    tenant_id: str
    purpose: str = "analytics"
    clearance_override: str | None = None
    allowed_tables: set[str] | None = None
    row_filter: dict[str, Any] = Field(default_factory=dict)  # e.g. {"region": "APAC"}


class ABACDecision(BaseModel):
    allowed: bool
    reason: str


class ABACPolicy:
    """Evaluates tenant isolation, purpose binding, table scoping, and row predicates."""

    @staticmethod
    def evaluate(
        ctx: AccessContext,
        *,
        resource_tenant_id: str,
        action: str,
        resource_name: str,
        classification: str = "INTERNAL",
    ) -> ABACDecision:
        if ctx.tenant_id != resource_tenant_id:
            return ABACDecision(
                allowed=False,
                reason=f"Cross-tenant access denied ({ctx.tenant_id} != {resource_tenant_id}).",
            )
        if not RBACPolicy.has_permission(ctx.role, action):
            return ABACDecision(
                allowed=False,
                reason=f"Role '{ctx.role}' lacks permission '{action}'.",
            )
        allowed_purposes = _ALLOWED_PURPOSES.get(ctx.role, set())
        if "*" not in allowed_purposes and ctx.purpose not in allowed_purposes:
            return ABACDecision(
                allowed=False,
                reason=f"Role '{ctx.role}' not authorized for purpose '{ctx.purpose}'.",
            )
        if ctx.allowed_tables is not None and resource_name not in ctx.allowed_tables:
            return ABACDecision(
                allowed=False,
                reason=f"Actor '{ctx.actor}' not permitted to access table '{resource_name}'.",
            )
        effective_max = RBACPolicy.max_classification(ctx.role)
        if ctx.clearance_override and ctx.role != "AI_AGENT":
            if CLASSIFICATION_RANK.get(ctx.clearance_override, 0) < CLASSIFICATION_RANK[effective_max]:
                effective_max = ctx.clearance_override
        if ctx.role == "AI_AGENT" and action in {"read_raw", "read_cdc", "modify_offsets", "modify_policy"}:
            return ABACDecision(allowed=False, reason=f"AI_AGENT strictly blocked from '{action}'.")
        return ABACDecision(allowed=True, reason="OK")

    @staticmethod
    def apply_row_filter(
        rows: list[dict[str, Any]], row_filter: dict[str, Any]
    ) -> list[dict[str, Any]]:
        if not row_filter:
            return rows
        return [
            r for r in rows
            if all(
                (r.get(col) in expected if isinstance(expected, (list, set, tuple)) else r.get(col) == expected)
                for col, expected in row_filter.items()
            )
        ]
