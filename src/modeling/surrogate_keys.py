"""Deterministic surrogate key generator (hash-based SKs for repeatable incremental loads)."""

from __future__ import annotations

import hashlib
from typing import Any

UNKNOWN_SK = -1


def generate_surrogate_key(
    dimension_name: str,
    natural_key_values: tuple[Any, ...] | list[Any],
    version_number: int = 1,
) -> int:
    """Deterministic positive 63-bit integer surrogate key safe for Arrow/DuckDB/Power BI."""
    parts = [dimension_name, str(version_number)] + [
        "__NULL__" if v is None else str(v) for v in natural_key_values
    ]
    raw = "|".join(parts).encode("utf-8")
    digest = hashlib.sha256(raw).digest()
    val = int.from_bytes(digest[:8], "big") & 0x7FFFFFFFFFFFFFFF
    return val if val > 0 else 1


def date_to_surrogate_key(date_value: Any) -> int:
    """Convert date/timestamp value into integer YYYYMMDD surrogate key (or -1 if invalid)."""
    if date_value is None:
        return UNKNOWN_SK
    s = str(date_value).strip()
    digits = "".join(c for c in s[:10] if c.isdigit())
    if len(digits) == 8:
        return int(digits)
    return UNKNOWN_SK
