"""Deterministic surrogate key generator (hash-based SKs for repeatable incremental loads)."""

from __future__ import annotations

import hashlib
import math
import re
from datetime import date, datetime, timezone
from typing import Any

UNKNOWN_SK = -1
MIN_DIM_DATE_YEAR = 1900
MAX_DIM_DATE_YEAR = 2100

_COMPACT_YYYYMMDD_RE = re.compile(r"^(\d{4})(\d{2})(\d{2})$")
_ISO_DATE_RE = re.compile(r"^(\d{4})-(\d{1,2})-(\d{1,2})(?:[T\s](.+))?$")
_NUMERIC_EPOCH_RE = re.compile(r"^-?\d+(?:\.\d+)?$")


def _epoch_to_date(value: float) -> date | None:
    if not math.isfinite(value):
        return None
    seconds = value / 1000.0 if abs(value) >= 1e11 else value
    try:
        return datetime.fromtimestamp(seconds, tz=timezone.utc).date()
    except (OSError, OverflowError, ValueError):
        return None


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


def date_to_surrogate_key(
    date_value: Any,
    *,
    min_year: int = MIN_DIM_DATE_YEAR,
    max_year: int = MAX_DIM_DATE_YEAR,
) -> int:
    """Convert a validated date/timestamp/epoch into YYYYMMDD surrogate key (or -1 if invalid/out of range)."""
    if date_value is None or isinstance(date_value, bool):
        return UNKNOWN_SK

    parsed: date | None = None
    if isinstance(date_value, datetime):
        parsed = date_value.astimezone(timezone.utc).date() if date_value.tzinfo else date_value.date()
    elif isinstance(date_value, date):
        parsed = date_value
    elif isinstance(date_value, (int, float)):
        if isinstance(date_value, int) and min_year * 10000 + 101 <= date_value <= max_year * 10000 + 1231:
            try:
                parsed = date(date_value // 10000, (date_value // 100) % 100, date_value % 100)
            except ValueError:
                parsed = _epoch_to_date(float(date_value))
        else:
            parsed = _epoch_to_date(float(date_value))
    else:
        s = str(date_value).strip()
        if not s:
            return UNKNOWN_SK
        # Reject ambiguous slash-separated dates (MM/DD/YYYY vs DD/MM/YYYY)
        if "/" in s:
            return UNKNOWN_SK
        m_compact = _COMPACT_YYYYMMDD_RE.match(s)
        if m_compact:
            try:
                parsed = date(int(m_compact.group(1)), int(m_compact.group(2)), int(m_compact.group(3)))
            except ValueError:
                return UNKNOWN_SK
        else:
            m_iso = _ISO_DATE_RE.match(s)
            if m_iso:
                y, mo, dy, tail = (
                    int(m_iso.group(1)),
                    int(m_iso.group(2)),
                    int(m_iso.group(3)),
                    m_iso.group(4),
                )
                try:
                    base_d = date(y, mo, dy)
                except ValueError:
                    return UNKNOWN_SK
                if tail is not None:
                    norm_iso = f"{y:04d}-{mo:02d}-{dy:02d}T{tail.strip().replace('Z', '+00:00')}"
                    try:
                        dt = datetime.fromisoformat(norm_iso)
                    except ValueError:
                        return UNKNOWN_SK
                    parsed = dt.astimezone(timezone.utc).date() if dt.tzinfo else dt.date()
                else:
                    parsed = base_d
            elif _NUMERIC_EPOCH_RE.match(s) and len(s.split(".", 1)[0].lstrip("-")) >= 9:
                parsed = _epoch_to_date(float(s))

    if parsed is None or parsed.year < min_year or parsed.year > max_year:
        return UNKNOWN_SK
    return parsed.year * 10000 + parsed.month * 100 + parsed.day
