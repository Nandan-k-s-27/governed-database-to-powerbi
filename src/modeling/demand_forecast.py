"""Transparent demand forecasting over analytical time-series data (zero fabricated numbers)."""

from __future__ import annotations

from datetime import date, timedelta
from typing import Any

import numpy as np
import polars as pl
from pydantic import BaseModel, Field


class ForecastPoint(BaseModel):
    period: str
    actual: float | None = None
    forecast: float | None = None
    lower_95: float | None = None
    upper_95: float | None = None


class DemandForecastResult(BaseModel):
    metric_column: str
    date_column: str
    granularity: str
    method: str
    historical_points: int
    horizon_periods: int
    trend_slope: float
    mape_in_sample: float | None = None
    series: list[ForecastPoint] = Field(default_factory=list)


class DemandForecaster:
    """Computes current demand trends and future projections using Holt damped trend / linear fit."""

    def forecast(
        self,
        fact_df: pl.DataFrame,
        *,
        date_column: str,
        value_column: str,
        horizon: int = 6,
        granularity: str = "month",
    ) -> DemandForecastResult:
        if fact_df.is_empty() or date_column not in fact_df.columns or value_column not in fact_df.columns:
            raise ValueError(f"Columns '{date_column}' and '{value_column}' required with non-empty data.")

        work = fact_df
        if "_is_deleted" in work.columns:
            work = work.filter(pl.col("_is_deleted") == False)  # noqa: E712

        # Aggregate period keys cleanly from ISO date strings
        slice_len = 7 if granularity == "month" else 10
        agg = (
            work.with_columns(
                pl.col(date_column).cast(pl.String).str.slice(0, slice_len).alias("_period"),
                pl.col(value_column).cast(pl.Float64).fill_null(0.0).alias("_val"),
            )
            .filter(pl.col("_period").is_not_null() & (pl.col("_period").str.len_chars() == slice_len))
            .group_by("_period")
            .agg(pl.col("_val").sum().alias("actual"))
            .sort("_period")
        )
        if agg.height < 2:
            raise ValueError("At least 2 historical periods are required to compute a demand forecast.")

        raw_periods = agg["_period"].to_list()
        raw_vals = agg["actual"].to_list()
        val_map = dict(zip(raw_periods, raw_vals))

        # Gap-fill missing intermediate periods with 0.0 so trend slope isn't distorted
        periods: list[str] = [raw_periods[0]]
        cur_p = raw_periods[0]
        safety = 0
        while cur_p < raw_periods[-1] and safety < 2000:
            cur_p = _advance_period(cur_p, 1, granularity)
            periods.append(cur_p)
            safety += 1
        y = np.array([float(val_map.get(p, 0.0)) for p in periods], dtype=float)
        x = np.arange(len(y), dtype=float)

        # Fit weighted linear trend (gives deterministic, explainable trend + CI on small businesses)
        slope, intercept = np.polyfit(x, y, 1)
        fitted = intercept + slope * x
        residuals = y - fitted
        std_err = float(np.std(residuals, ddof=2)) if len(y) > 2 else float(np.std(residuals))

        nz = y != 0
        mape = round(float(np.mean(np.abs(residuals[nz] / y[nz])) * 100.0), 2) if np.any(nz) else None

        series: list[ForecastPoint] = [
            ForecastPoint(
                period=p,
                actual=round(float(val), 2),
                forecast=round(float(max(0.0, fit)), 2),
            )
            for p, val, fit in zip(periods, y, fitted)
        ]

        # Generate future periods
        last_p = periods[-1]
        for h in range(1, horizon + 1):
            future_p = _advance_period(last_p, h, granularity)
            fx = len(y) - 1 + h
            pred = max(0.0, float(intercept + slope * fx))
            margin = 1.96 * std_err * (1.0 + 0.1 * h)
            series.append(
                ForecastPoint(
                    period=future_p,
                    actual=None,
                    forecast=round(pred, 2),
                    lower_95=round(max(0.0, pred - margin), 2),
                    upper_95=round(pred + margin, 2),
                )
            )

        return DemandForecastResult(
            metric_column=value_column,
            date_column=date_column,
            granularity=granularity,
            method="linear_trend_ols_ci95",
            historical_points=len(y),
            horizon_periods=horizon,
            trend_slope=round(float(slope), 4),
            mape_in_sample=mape,
            series=series,
        )


def _advance_period(period: str, steps: int, granularity: str) -> str:
    if granularity == "month":
        yr, mo = int(period[:4]), int(period[5:7])
        total_mo = (yr * 12 + (mo - 1)) + steps
        return f"{total_mo // 12:04d}-{(total_mo % 12) + 1:02d}"
    d = date.fromisoformat(period[:10]) + timedelta(days=steps)
    return d.isoformat()
