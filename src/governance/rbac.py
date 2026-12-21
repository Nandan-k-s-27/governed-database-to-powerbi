"""Role-Based Access Control (RBAC) enforcing strict AI_AGENT ceiling."""

from __future__ import annotations

from typing import Literal

from .classifier import CLASSIFICATION_RANK

RoleName = Literal["ADMIN", "DATA_ENGINEER", "ANALYST", "AI_AGENT", "VIEWER"]

_ROLE_CLEARANCE: dict[RoleName, str] = {
    "ADMIN": "RESTRICTED",
    "DATA_ENGINEER": "CONFIDENTIAL",
    "ANALYST": "INTERNAL",
    "AI_AGENT": "INTERNAL",  # AI agent can NEVER read PII, PCI, PHI, or RESTRICTED data!
    "VIEWER": "PUBLIC",
}

_ROLE_PERMISSIONS: dict[RoleName, set[str]] = {
    "ADMIN": {"*"},
    "DATA_ENGINEER": {"ingest", "discover", "read_processed", "write_processed", "read_analytics", "compact", "manage_models", "read_metrics"},
    "ANALYST": {"read_analytics", "read_sanitized", "forecast", "read_metrics", "generate_pbip"},
    "AI_AGENT": {"read_sanitized", "design_schema", "forecast"},
    "VIEWER": {"read_analytics", "read_metrics"},
}


class RBACPolicy:
    """Evaluates role permissions and classification clearance ceilings."""

    @staticmethod
    def max_classification(role: RoleName) -> str:
        return _ROLE_CLEARANCE[role]

    @staticmethod
    def has_permission(role: RoleName, action: str) -> bool:
        perms = _ROLE_PERMISSIONS.get(role, set())
        return "*" in perms or action in perms

    @staticmethod
    def can_read_raw_classification(role: RoleName, classification: str) -> bool:
        if role == "AI_AGENT" and CLASSIFICATION_RANK.get(classification, 5) >= CLASSIFICATION_RANK["PII"]:
            return False
        max_cls = _ROLE_CLEARANCE.get(role, "PUBLIC")
        return CLASSIFICATION_RANK.get(classification, 5) <= CLASSIFICATION_RANK[max_cls]
