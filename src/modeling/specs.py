"""Pydantic intermediate specification models (Spec -> Compiler -> Validator pattern)."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field

SCDType = Literal[0, 1, 2]
Cardinality = Literal["many_to_one", "one_to_one"]
CrossFilterDirection = Literal["single", "both"]


class ColumnProfile(BaseModel):
    name: str
    dtype: str
    classification: str = "INTERNAL"
    null_pct: float = 0.0
    distinct_count: int = 0
    is_primary_key: bool = False
    is_foreign_key: bool = False
    fk_target: str | None = None
    numeric_min: float | None = None
    numeric_max: float | None = None
    numeric_mean: float | None = None


class SanitizedTableProfile(BaseModel):
    table_name: str
    table_id: str
    row_count: int
    primary_keys: list[str] = Field(default_factory=list)
    columns: list[ColumnProfile] = Field(default_factory=list)
    sample_rows: list[dict[str, Any]] = Field(default_factory=list)  # Governance-sanitized ONLY!


class SanitizedDatasetContext(BaseModel):
    tenant_id: str
    tables: list[SanitizedTableProfile] = Field(default_factory=list)
    prompt_injections_blocked: int = 0


class DimensionSpec(BaseModel):
    name: str  # e.g., DimCustomer
    source_table: str  # e.g., customers (or "__generated__" for DimDate)
    surrogate_key: str  # e.g., customer_sk
    natural_keys: list[str] = Field(default_factory=list)
    attributes: list[str] = Field(default_factory=list)
    scd_type: SCDType = 1
    scd2_tracked_columns: list[str] = Field(default_factory=list)
    scd0_immutable_columns: list[str] = Field(default_factory=list)
    hierarchies: dict[str, list[str]] = Field(default_factory=dict)
    description: str = ""


class FactMeasureSpec(BaseModel):
    name: str
    source_column: str | None = None  # None for row-count or derived measures
    aggregation: Literal["SUM", "AVERAGE", "COUNT", "DISTINCTCOUNT", "MIN", "MAX"] = "SUM"
    dax_expression: str
    format_string: str = "#,##0.00"
    display_folder: str = "Measures"
    description: str = ""


class FactSpec(BaseModel):
    name: str  # e.g., FactOrders
    source_table: str
    grain_description: str
    natural_keys: list[str] = Field(default_factory=list)
    foreign_keys: dict[str, str] = Field(default_factory=dict)  # source_fk_col -> DimName
    date_column: str | None = None
    numeric_columns: list[str] = Field(default_factory=list)
    degenerate_columns: list[str] = Field(default_factory=list)
    measures: list[FactMeasureSpec] = Field(default_factory=list)
    incremental_refresh_date_col: str | None = None
    description: str = ""


class RelationshipSpec(BaseModel):
    from_table: str
    from_column: str
    to_table: str
    to_column: str
    cardinality: Cardinality = "many_to_one"
    cross_filter_direction: CrossFilterDirection = "single"
    is_active: bool = True


class StarSchemaSpec(BaseModel):
    tenant_id: str
    business_domain: str = "general"
    model_version: int = 1
    dimensions: list[DimensionSpec] = Field(default_factory=list)
    facts: list[FactSpec] = Field(default_factory=list)
    relationships: list[RelationshipSpec] = Field(default_factory=list)
    recommended_kpis: list[str] = Field(default_factory=list)
    documentation: str = ""
    generated_by: str = "deterministic_offline"
