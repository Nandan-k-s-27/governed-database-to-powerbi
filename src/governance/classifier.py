"""Automatic column classification & sensitivity-upgrade detection."""

from __future__ import annotations

import re
from typing import Any, Literal

from pydantic import BaseModel, Field

from .pii_detector import PresidioPIIDetector

_TOKEN_RE = re.compile(r"[A-Z]?[a-z]+|[A-Z]+(?=[A-Z]|$)|\d+")
_FLAG_TOKENS = frozenset({"consent", "flag", "verified", "subscribed", "enabled"})
_SOFTWARE_META_TOKENS = frozenset({"version", "ver", "app", "os", "platform", "build", "sdk", "release"})
_COUNT_METRIC_TOKENS = frozenset({"count", "cnt", "total", "qty", "quantity", "sum", "avg", "rate", "pct", "ratio"})
_DIRECT_TEXT_TOKENS = frozenset({"name", "notes", "text", "diagnosis", "prescription"})
_REF_ID_SUFFIXES = frozenset({"id", "key", "code", "ref", "pk", "fk"})
_FLAG_STR_VALUES = frozenset({"0", "1", "true", "false", "yes", "no", "y", "n", "t", "f"})
# A bare "name" column is a person only when the table holds people.
_PERSON_TABLE_TOKENS = frozenset(
    {"customer", "client", "employee", "user", "contact", "patient", "student", "member", "staff", "person", "people", "lead"}
)
_EXACT_NAME_RULES = {
    "pan": ("RESTRICTED", "CRITICAL", "TOKENIZE", "GOV_ID"),
    "owner": ("PII", "HIGH", "TOKENIZE", "PERSON"),
    "proprietor": ("PII", "HIGH", "TOKENIZE", "PERSON"),
}
_COUNT_SKIP_ENTITIES = frozenset(
    {"HEALTH_DATA", "PERSON", "EMAIL_ADDRESS", "PHONE_NUMBER", "ADDRESS", "DATE_OF_BIRTH", "IP_ADDRESS"}
)


def _name_tokens(name: str) -> tuple[str, ...]:
    return tuple(tok.lower() for tok in _TOKEN_RE.findall(name))


def _contains_token_seq(haystack: tuple[str, ...], needle: tuple[str, ...]) -> bool:
    n = len(needle)
    return n > 0 and any(haystack[i : i + n] == needle for i in range(len(haystack) - n + 1))


def _non_null_scalars(sample_values: list[Any]) -> list[Any]:
    return [v for v in _iter_scalar_values(sample_values) if v is not None]


def _all_flag_values(values: list[Any]) -> bool:
    for v in values:
        if isinstance(v, bool):
            continue
        if isinstance(v, int) and v in (0, 1):
            continue
        if isinstance(v, str) and v.strip().lower() in _FLAG_STR_VALUES:
            continue
        return False
    return True


def _all_numeric_values(values: list[Any]) -> bool:
    return all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in values)


def _is_benign_qualified_match(
    tokens: tuple[str, ...],
    entity: str,
    non_null_values: list[Any],
) -> bool:
    token_set = set(tokens)
    has_flag_name = (
        _contains_token_seq(tokens, ("opt", "in"))
        or _contains_token_seq(tokens, ("opt", "out"))
        or bool(token_set & _FLAG_TOKENS)
        or (bool(tokens) and tokens[0] in ("is", "has", "can"))
    )
    if has_flag_name and _all_flag_values(non_null_values):
        return True

    if entity == "PHONE_NUMBER" and (token_set & _SOFTWARE_META_TOKENS):
        if all(sum(c.isdigit() for c in str(v)) < 7 for v in non_null_values):
            return True

    if entity in _COUNT_SKIP_ENTITIES and (token_set & _COUNT_METRIC_TOKENS) and not (token_set & _DIRECT_TEXT_TOKENS):
        if _all_numeric_values(non_null_values):
            return True

    if entity == "ADDRESS" and tokens and tokens[-1] in _REF_ID_SUFFIXES and "ip" not in token_set:
        if all(
            (isinstance(v, (int, float)) and not isinstance(v, bool))
            or (isinstance(v, str) and " " not in v.strip() and len(v.strip()) <= 36)
            for v in non_null_values
        ):
            return True

    return False

Classification = Literal[
    "PUBLIC",
    "INTERNAL",
    "CONFIDENTIAL",
    "PII",
    "PCI",
    "PHI",
    "RESTRICTED",
]
SensitivityLevel = Literal["NONE", "LOW", "MEDIUM", "HIGH", "CRITICAL"]
PolicyAction = Literal["ALLOW", "MASK", "TOKENIZE", "DROP"]

CLASSIFICATION_RANK: dict[str, int] = {
    "PUBLIC": 0,
    "INTERNAL": 1,
    "CONFIDENTIAL": 2,
    "PII": 3,
    "PHI": 4,
    "PCI": 4,
    "RESTRICTED": 5,
}

_NAME_RULES: list[tuple[tuple[str, ...], Classification, SensitivityLevel, PolicyAction, str]] = [
    (("password", "passwd", "pwd", "secret", "api_key", "access_token", "private_key"), "RESTRICTED", "CRITICAL", "DROP", "CREDENTIAL"),
    (("card_number", "credit_card", "cvv", "cvc", "pan_number", "iban", "bank_account", "routing_number"), "PCI", "CRITICAL", "DROP", "PAYMENT_DATA"),
    (("ssn", "social_security", "aadhaar", "aadhar", "passport", "national_id", "tax_id"), "RESTRICTED", "CRITICAL", "TOKENIZE", "GOV_ID"),
    (("account_number", "account_no", "acct_no", "ifsc"), "PCI", "CRITICAL", "DROP", "PAYMENT_DATA"),
    (("upi", "vpa"), "PCI", "CRITICAL", "TOKENIZE", "PAYMENT_DATA"),
    (("gstin", "gst_number", "gst_no", "pan_no"), "RESTRICTED", "CRITICAL", "TOKENIZE", "GOV_ID"),
    (("father_name", "mother_name", "guardian_name", "nominee_name", "spouse_name", "owner_name", "client_name", "patient_name", "student_name", "member_name", "buyer_name", "user_name", "contact_person"), "PII", "HIGH", "TOKENIZE", "PERSON"),
    (("diagnosis", "medical", "patient", "prescription", "blood_type", "health_"), "PHI", "CRITICAL", "DROP", "HEALTH_DATA"),
    (("email", "e_mail"), "PII", "HIGH", "TOKENIZE", "EMAIL_ADDRESS"),
    (("phone", "mobile", "telephone", "cell_number", "whatsapp"), "PII", "HIGH", "MASK", "PHONE_NUMBER"),
    (("first_name", "last_name", "full_name", "customer_name", "employee_name", "contact_name"), "PII", "HIGH", "TOKENIZE", "PERSON"),
    (("address", "street", "postal", "zip_code", "home_addr"), "PII", "MEDIUM", "MASK", "ADDRESS"),
    (("dob", "date_of_birth", "birth_date", "birthdate"), "PII", "HIGH", "MASK", "DATE_OF_BIRTH"),
    (("salary", "compensation", "payroll", "wage", "ssn_last4"), "CONFIDENTIAL", "HIGH", "MASK", "FINANCIAL_COMP"),
    (("ip_address", "client_ip"), "PII", "MEDIUM", "MASK", "IP_ADDRESS"),
]

_ENTITY_TO_CLASS: dict[str, tuple[Classification, SensitivityLevel, PolicyAction]] = {
    "API_SECRET": ("RESTRICTED", "CRITICAL", "DROP"),
    "CREDIT_CARD": ("PCI", "CRITICAL", "DROP"),
    "IBAN_CODE": ("PCI", "CRITICAL", "DROP"),
    "US_SSN": ("RESTRICTED", "CRITICAL", "TOKENIZE"),
    "IN_AADHAAR": ("RESTRICTED", "CRITICAL", "TOKENIZE"),
    "IN_PAN": ("RESTRICTED", "CRITICAL", "TOKENIZE"),
    "EMAIL_ADDRESS": ("PII", "HIGH", "TOKENIZE"),
    "PHONE_NUMBER": ("PII", "HIGH", "MASK"),
    "IP_ADDRESS": ("PII", "MEDIUM", "MASK"),
}


class ColumnClassification(BaseModel):
    column_name: str
    classification: Classification = "INTERNAL"
    sensitivity_level: SensitivityLevel = "LOW"
    pii_entities: list[str] = Field(default_factory=list)
    policy_action: PolicyAction = "ALLOW"
    reasons: list[str] = Field(default_factory=list)


class ClassificationReport(BaseModel):
    table_id: str
    columns: dict[str, ColumnClassification] = Field(default_factory=dict)
    upgraded_columns: list[str] = Field(default_factory=list)
    suspend_publication: bool = False
    nlp_backend: str = "presidio_pattern_recognizers"


class DataClassifier:
    """Combines column semantics + Presidio content scanning on snapshots & CDC deltas."""

    def __init__(self, detector: PresidioPIIDetector | None = None) -> None:
        self.detector = detector or PresidioPIIDetector()

    def classify_column(
        self,
        column_name: str,
        sample_values: list[Any],
        *,
        is_key: bool = False,
        table_name: str = "",
    ) -> ColumnClassification:
        lower_name = column_name.lower()
        name_toks = _name_tokens(column_name)
        non_null_vals = _non_null_scalars(sample_values)
        cls: Classification = "INTERNAL"
        sens: SensitivityLevel = "LOW"
        action: PolicyAction = "ALLOW"
        entities: set[str] = set()
        reasons: list[str] = []

        # Match whole delimiter/camelCase token sequences with qualifier + value checks;
        # content-based Presidio scanning below always runs as a safety net.
        for tokens, r_cls, r_sens, r_act, ent in _NAME_RULES:
            if any(_contains_token_seq(name_toks, _name_tokens(tok)) for tok in tokens):
                if _is_benign_qualified_match(name_toks, ent, non_null_vals):
                    continue
                if CLASSIFICATION_RANK[r_cls] > CLASSIFICATION_RANK[cls]:
                    cls, sens, action = r_cls, r_sens, r_act
                entities.add(ent)
                reasons.append(f"name_match:{ent}")

        exact = _EXACT_NAME_RULES.get(lower_name)
        table_toks = {t.removesuffix("s") for t in _name_tokens(table_name)}
        if exact is None and lower_name == "name" and table_toks & _PERSON_TABLE_TOKENS:
            exact = ("PII", "HIGH", "TOKENIZE", "PERSON")
        if exact and CLASSIFICATION_RANK[exact[0]] > CLASSIFICATION_RANK[cls]:
            cls, sens, action = exact[0], exact[1], exact[2]
            entities.add(exact[3])
            reasons.append(f"name_match:{exact[3]}")

        # Content-based Presidio inspection across deduplicated values (prevents head-only blind spot!)
        seen_vals: set[str] = set()
        checked = 0
        for val in _iter_scalar_values(sample_values):
            if val is None or checked >= 500:
                continue
            if isinstance(val, (int, float, bool)) and not isinstance(val, bool):
                # Only scan numbers >= 10^9 (phone/card/SSN length)
                if abs(val) < 1_000_000_000:
                    continue
            s = str(val).strip()
            if len(s) < 6 or s in seen_vals:
                continue
            seen_vals.add(s)
            checked += 1
            for hit in self.detector.detect_text(s, context_hint=lower_name):
                et = hit["entity_type"]
                entities.add(et)
                if et in _ENTITY_TO_CLASS:
                    e_cls, e_sens, e_act = _ENTITY_TO_CLASS[et]
                    if CLASSIFICATION_RANK[e_cls] > CLASSIFICATION_RANK[cls]:
                        cls, sens, action = e_cls, e_sens, e_act
                        reasons.append(f"presidio:{et}({hit['score']})")

        # Primary/foreign keys classified as sensitive should tokenize (preserve joins!) rather than drop or mask
        if is_key and action in ("DROP", "MASK"):
            action = "TOKENIZE"

        return ColumnClassification(
            column_name=column_name,
            classification=cls,
            sensitivity_level=sens,
            pii_entities=sorted(entities),
            policy_action=action,
            reasons=sorted(set(reasons)),
        )

    def classify_rows(
        self,
        table_id: str,
        rows: list[dict[str, Any]],
        *,
        column_names: list[str] | None = None,
        primary_keys: set[str] | None = None,
        previous_classifications: dict[str, str] | None = None,
        previous_actions: dict[str, str] | None = None,
    ) -> ClassificationReport:
        # Collect union of columns across ALL rows (not just rows[0]) so sparse PII columns are caught
        cols = column_names or sorted({k for r in rows for k in r.keys()})
        pks = primary_keys or set()
        prev = previous_classifications or {}
        prev_act = previous_actions or {}
        result: dict[str, ColumnClassification] = {}
        upgraded: list[str] = []

        for col in cols:
            samples = [r.get(col) for r in rows[:5000]]
            table_name = table_id.rsplit("::", 1)[-1].rsplit(".", 1)[-1]
            cc = self.classify_column(col, samples, is_key=(col in pks), table_name=table_name)
            old_cls = prev.get(col)
            if old_cls is not None and old_cls != "UNCLASSIFIED":
                old_rank = CLASSIFICATION_RANK.get(old_cls, 1)
                new_rank = CLASSIFICATION_RANK.get(cc.classification, 1)
                # Sensitivity jump from previously-benign (< PII) to sensitive (>= PII) halts publication!
                if old_rank < CLASSIFICATION_RANK["PII"] <= new_rank:
                    upgraded.append(col)
                # Never silently downgrade an already-classified sensitive column on null/sparse deltas!
                elif old_rank > new_rank:
                    cc.classification = old_cls  # type: ignore[assignment]
                    kept_action = prev_act.get(col)
                    if kept_action in ("MASK", "TOKENIZE", "DROP"):
                        cc.policy_action = kept_action  # type: ignore[assignment]
                    cc.reasons.append(f"preserved_prior_classification:{old_cls}")
            result[col] = cc

        return ClassificationReport(
            table_id=table_id,
            columns=result,
            upgraded_columns=upgraded,
            suspend_publication=bool(upgraded),
            nlp_backend=self.detector.nlp_backend,
        )


def _iter_scalar_values(values: list[Any]):
    """Flatten nested dicts/lists so PII tucked inside JSON fields is still scanned."""
    for v in values:
        if isinstance(v, dict):
            yield from _iter_scalar_values(list(v.values()))
        elif isinstance(v, (list, tuple)):
            yield from _iter_scalar_values(list(v))
        else:
            yield v
