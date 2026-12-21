"""Conformed DimDate and business Dimension table generator."""

from __future__ import annotations

from datetime import date, timedelta
from typing import Any

import polars as pl

from .scd_manager import SCDApplyStats, SCDManager
from .specs import DimensionSpec
from .surrogate_keys import (
    MAX_DIM_DATE_YEAR,
    MIN_DIM_DATE_YEAR,
    UNKNOWN_SK,
    date_to_surrogate_key,
)


class DimensionGenerator:
    """Generates and incrementally updates warehouse dimension tables."""

    def __init__(self, scd_manager: SCDManager | None = None) -> None:
        self.scd = scd_manager or SCDManager()

    def build_dim_date(self, start_year: int = 2022, end_year: int = 2030) -> pl.DataFrame:
        if start_year < MIN_DIM_DATE_YEAR or end_year > MAX_DIM_DATE_YEAR or start_year > end_year:
            raise ValueError(
                f"DimDate year range [{start_year}, {end_year}] outside allowed bounds "
                f"[{MIN_DIM_DATE_YEAR}, {MAX_DIM_DATE_YEAR}]."
            )
        cur = date(start_year, 1, 1)
        end = date(end_year, 12, 31)
        rows: list[dict[str, Any]] = [
            {
                "date_sk": UNKNOWN_SK,
                "date_iso": "1900-01-01",
                "year": 1900,
                "quarter": "Q1",
                "month_number": 1,
                "month_name": "Unknown",
                "year_month": "1900-01",
                "week_of_year": 1,
                "day_name": "Unknown",
                "is_weekend": False,
            }
        ]
        while cur <= end:
            iso = cur.isoformat()
            q = ((cur.month - 1) // 3) + 1
            rows.append(
                {
                    "date_sk": date_to_surrogate_key(iso),
                    "date_iso": iso,
                    "year": cur.year,
                    "quarter": f"Q{q}",
                    "month_number": cur.month,
                    "month_name": cur.strftime("%B"),
                    "year_month": cur.strftime("%Y-%m"),
                    "week_of_year": cur.isocalendar().week,
                    "day_name": cur.strftime("%A"),
                    "is_weekend": cur.weekday() >= 5,
                }
            )
            cur += timedelta(days=1)
        return pl.DataFrame(rows)

    def apply_dimension_update(
        self,
        spec: DimensionSpec,
        existing_df: pl.DataFrame,
        incoming_rows: list[dict[str, Any]],
        *,
        change_ts: str | None = None,
    ) -> tuple[pl.DataFrame, SCDApplyStats]:
        if spec.source_table == "__generated__" and spec.name == "DimDate":
            df = self.build_dim_date()
            return df, SCDApplyStats(
                dimension_name="DimDate", scd_type=0, total_rows=df.height
            )
        return self.scd.apply_delta(spec, existing_df, incoming_rows, change_ts=change_ts)
