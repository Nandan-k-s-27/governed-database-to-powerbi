"""Efficient Polars batch transformations (Arrow-native, no Pandas detours)."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import polars as pl


class PolarsEngine:
    """Provides lazy/streaming Polars utilities for cleaning, profiling, and dedup."""

    @staticmethod
    def scan_parquet_dir(directory: Path) -> pl.LazyFrame:
        glob = str(Path(directory) / "**" / "*.parquet").replace("\\", "/")
        return pl.scan_parquet(glob)

    @staticmethod
    def deduplicate_latest(
        df: pl.DataFrame,
        primary_keys: list[str],
        order_columns: list[str],
    ) -> pl.DataFrame:
        """Keep the latest version per PK based on ordering columns (CDC/late-arrival safe)."""
        if df.is_empty() or not primary_keys:
            return df
        valid_order = [c for c in order_columns if c in df.columns]
        if valid_order:
            df = df.sort(valid_order, descending=False, nulls_last=False)
        return df.unique(subset=primary_keys, keep="last", maintain_order=True)

    @staticmethod
    def profile_dataframe(df: pl.DataFrame) -> dict[str, Any]:
        """Compute deterministic profiling statistics without leaking raw PII."""
        col_profiles: list[dict[str, Any]] = []
        row_count = df.height
        for col in df.columns:
            series = df[col]
            null_cnt = int(series.null_count())
            n_unique = int(series.n_unique())
            prof: dict[str, Any] = {
                "name": col,
                "dtype": str(series.dtype),
                "null_count": null_cnt,
                "null_pct": round((null_cnt / row_count) * 100.0, 2) if row_count else 0.0,
                "distinct_count": n_unique,
                "is_unique_candidate": (row_count > 0 and n_unique == row_count and null_cnt == 0),
                "cardinality_ratio": round(n_unique / row_count, 4) if row_count else 0.0,
            }
            if series.dtype.is_numeric() and row_count > null_cnt:
                prof["min"] = float(series.min()) if series.min() is not None else None
                prof["max"] = float(series.max()) if series.max() is not None else None
                prof["mean"] = round(float(series.mean()), 4) if series.mean() is not None else None
            col_profiles.append(prof)
        return {
            "row_count": row_count,
            "column_count": df.width,
            "columns": col_profiles,
        }
