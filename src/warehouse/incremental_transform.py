"""Incremental Star Schema transformer updating only impacted dims/facts via DAG."""

from __future__ import annotations

from typing import Any

import polars as pl
from pydantic import BaseModel, Field

from src.config.control_plane import ControlPlaneDB
from src.config.locking import file_lock
from src.config.settings import TenantPaths
from src.modeling import (
    DimensionGenerator,
    DimensionSpec,
    FactGenerator,
    FactSpec,
    SCDManager,
    StarSchemaSpec,
)
from src.modeling.surrogate_keys import MAX_DIM_DATE_YEAR, MIN_DIM_DATE_YEAR
from .dependency_graph import WarehouseDependencyGraph
from .snapshot_publisher import PublishedWarehouseSnapshot, WarehouseSnapshotPublisher


class IncrementalTransformResult(BaseModel):
    snapshot: PublishedWarehouseSnapshot
    rebuilt_dimensions: list[str] = Field(default_factory=list)
    rebuilt_facts: list[str] = Field(default_factory=list)
    unchanged_tables: list[str] = Field(default_factory=list)
    scd2_new_versions: int = 0
    inferred_dims_created: int = 0
    ri_valid: bool = True
    ri_violations: list[str] = Field(default_factory=list)
    full_rebuild: bool = False


class IncrementalWarehouseTransformer:
    """Selectively updates impacted dimensions and facts using source deltas and SCD 0/1/2."""

    def __init__(
        self,
        tenant_paths: TenantPaths,
        control_plane: ControlPlaneDB,
    ) -> None:
        self.paths = tenant_paths
        self.cp = control_plane
        self.publisher = WarehouseSnapshotPublisher(tenant_paths, control_plane)
        self.scd = SCDManager()
        self.dim_gen = DimensionGenerator(self.scd)
        self.fact_gen = FactGenerator(self.scd)

    def apply_source_deltas(
        self,
        spec: StarSchemaSpec,
        source_deltas: dict[str, list[dict[str, Any]]],
        *,
        full_rebuild: bool = False,
        change_ts: str | None = None,
        soft_delete_facts: bool = True,
        reset_history: bool = False,
    ) -> IncrementalTransformResult:
        """Apply deltas for changed source tables ONLY; untouched dims/facts stay pinned."""
        with file_lock(self.paths.lock_file):
            return self._apply_source_deltas_locked(
                spec,
                source_deltas,
                full_rebuild=full_rebuild,
                change_ts=change_ts,
                soft_delete_facts=soft_delete_facts,
                reset_history=reset_history,
            )

    def _apply_source_deltas_locked(
        self,
        spec: StarSchemaSpec,
        source_deltas: dict[str, list[dict[str, Any]]],
        *,
        full_rebuild: bool = False,
        change_ts: str | None = None,
        soft_delete_facts: bool = True,
        reset_history: bool = False,
    ) -> IncrementalTransformResult:
        dag = WarehouseDependencyGraph(spec)
        dim_specs: dict[str, DimensionSpec] = {d.name: d for d in spec.dimensions}
        fact_specs: dict[str, FactSpec] = {f.name: f for f in spec.facts}

        if full_rebuild or self.publisher.current_pointer() is None:
            impacted_dims = sorted(dim_specs.keys())
            impacted_facts = sorted(fact_specs.keys())
            is_full = True
        else:
            impacted = dag.impacted_by_sources(set(source_deltas.keys()))
            impacted_dims = impacted["dimensions"]
            # Facts only need row refresh if their OWN source table changed (or full rebuild);
            # SCD2 dim changes preserve historical fact SKs automatically!
            direct_facts = {
                f.name for f in spec.facts if f.source_table in source_deltas
            }
            impacted_facts = sorted(direct_facts)
            is_full = False

        updated_tables: dict[str, pl.DataFrame] = {}
        current_dims: dict[str, pl.DataFrame] = {}
        has_prev_snapshot = self.publisher.current_pointer() is not None
        for d_name, d_spec in dim_specs.items():
            if not is_full:
                current_dims[d_name] = self.publisher.load_current_table(d_name)
            elif has_prev_snapshot and not reset_history and d_spec.source_table != "__generated__":
                prev_dim = self.publisher.load_current_table(d_name)
                if not prev_dim.is_empty():
                    missing_keys = [
                        k for k in (d_spec.surrogate_key, *d_spec.natural_keys)
                        if k not in prev_dim.columns
                    ]
                    if missing_keys:
                        raise ValueError(
                            f"Cannot preserve SCD history for '{d_name}' during full_rebuild: "
                            f"missing key columns {missing_keys}. Pass reset_history=True to discard history."
                        )
                current_dims[d_name] = prev_dim
            else:
                current_dims[d_name] = pl.DataFrame()

        scd2_total = 0
        rebuilt_dims: list[str] = []

        # 1. Update impacted dimensions (and generate DimDate on initial/full build)
        for d_name in impacted_dims:
            d_spec = dim_specs[d_name]
            if d_spec.source_table == "__generated__":
                if is_full or current_dims[d_name].is_empty():
                    df_dim, _ = self.dim_gen.apply_dimension_update(d_spec, current_dims[d_name], [])
                    current_dims[d_name] = df_dim
                    updated_tables[d_name] = df_dim
                    rebuilt_dims.append(d_name)
                continue

            rows = source_deltas.get(d_spec.source_table, [])
            if not rows and not is_full:
                continue
            df_dim, stats = self.dim_gen.apply_dimension_update(
                d_spec, current_dims[d_name], rows, change_ts=change_ts
            )
            current_dims[d_name] = df_dim
            updated_tables[d_name] = df_dim
            rebuilt_dims.append(d_name)
            scd2_total += stats.scd2_new_versions

        # 2. Update impacted fact tables (handles late-arriving dims/facts & SCD2 as_of resolution)
        inferred_total = 0
        rebuilt_facts: list[str] = []
        current_facts: dict[str, pl.DataFrame] = {}
        for f_name in fact_specs:
            current_facts[f_name] = (
                self.publisher.load_current_table(f_name)
                if (not is_full or (has_prev_snapshot and not reset_history))
                else pl.DataFrame()
            )

        for f_name in impacted_facts:
            f_spec = fact_specs[f_name]
            rows = source_deltas.get(f_spec.source_table, [])
            if not rows and not is_full:
                continue
            prev_fact = current_facts[f_name]
            if is_full and has_prev_snapshot and not reset_history and not prev_fact.is_empty() and f_spec.natural_keys:
                needed_sks = [
                    dim_specs[dn].surrogate_key for dn in f_spec.foreign_keys.values() if dn in dim_specs
                ]
                if all(k in prev_fact.columns for k in (*f_spec.natural_keys, *needed_sks)):
                    # Preserve historical point-in-time SK assignments for unchanged fact rows on rebuild
                    prev_by_nk = {
                        tuple(r.get(k) for k in f_spec.natural_keys): r for r in prev_fact.to_dicts()
                    }
                    check_cols = list(f_spec.numeric_columns) + list(f_spec.degenerate_columns)
                    if f_spec.date_column:
                        check_cols.append(f_spec.date_column)
                    rows_to_apply: list[dict[str, Any]] = []
                    for r in rows:
                        nk = tuple(r.get(k) for k in f_spec.natural_keys)
                        ex = prev_by_nk.get(nk)
                        if ex is None:
                            rows_to_apply.append(r)
                        elif bool(r.get("_is_deleted", False)) != bool(ex.get("_is_deleted", False)):
                            rows_to_apply.append(r)
                        elif any(r.get(c) != ex.get(c) for c in check_cols):
                            rows_to_apply.append(r)
                    rows = rows_to_apply
                else:
                    prev_fact = pl.DataFrame()
            elif is_full and has_prev_snapshot and not reset_history and not f_spec.natural_keys:
                # Keyless facts rely on apply_fact_delta replay dedup (Bug 4)
                pass
            new_fact_df, new_dims_map, f_stats, inf_cnt = self.fact_gen.apply_fact_delta(
                f_spec,
                prev_fact,
                rows,
                dim_specs=dim_specs,
                dim_frames=current_dims,
                soft_delete=soft_delete_facts,
            )
            current_facts[f_name] = new_fact_df
            updated_tables[f_name] = new_fact_df
            rebuilt_facts.append(f_name)
            inferred_total += inf_cnt
            for d_name, d_df in new_dims_map.items():
                if d_df is not current_dims.get(d_name):
                    current_dims[d_name] = d_df
                    updated_tables[d_name] = d_df
                    if d_name not in rebuilt_dims:
                        rebuilt_dims.append(d_name)

        # 2b. Dynamically expand DimDate if any fact row contains dates outside current calendar window
        if "DimDate" in dim_specs and "DimDate" in current_dims:
            needed_years: list[int] = []
            for f_df in current_facts.values():
                if not f_df.is_empty() and "date_sk" in f_df.columns:
                    for dk in f_df["date_sk"].drop_nulls().unique().to_list():
                        dk_i = int(dk)
                        yr = dk_i // 10000
                        if dk_i > 19000101 and MIN_DIM_DATE_YEAR <= yr <= MAX_DIM_DATE_YEAR:
                            needed_years.append(yr)
            if needed_years:
                cur_dd = current_dims["DimDate"]
                cur_min_y = int(cur_dd.filter(pl.col("date_sk") > 19000101)["year"].min()) if not cur_dd.is_empty() else 2022
                cur_max_y = int(cur_dd.filter(pl.col("date_sk") > 19000101)["year"].max()) if not cur_dd.is_empty() else 2030
                new_min_y = max(MIN_DIM_DATE_YEAR, min(cur_min_y, min(needed_years)))
                new_max_y = min(MAX_DIM_DATE_YEAR, max(cur_max_y, max(needed_years)))
                if new_min_y < cur_min_y or new_max_y > cur_max_y:
                    expanded_dd = self.dim_gen.build_dim_date(start_year=new_min_y, end_year=new_max_y)
                    current_dims["DimDate"] = expanded_dd
                    updated_tables["DimDate"] = expanded_dd
                    if "DimDate" not in rebuilt_dims:
                        rebuilt_dims.append("DimDate")

        # 3. Validate referential integrity + dimension SK uniqueness across all active relationships
        ri_violations = self._check_referential_integrity(spec, dim_specs, current_dims, current_facts)
        ri_valid = len(ri_violations) == 0

        all_names = set(dim_specs) | set(fact_specs)
        unchanged = sorted(all_names - set(updated_tables.keys()))

        snap = self.publisher.publish_version(
            updated_tables,
            scd2_changes=scd2_total if ri_valid else 0,
            ri_valid=ri_valid,
            notes=(
                "; ".join(ri_violations)
                if not ri_valid
                else ("full_rebuild" if is_full else f"incremental:{sorted(source_deltas.keys())}")
            ),
            force_full_rebuild=is_full,
        )
        return IncrementalTransformResult(
            snapshot=snap,
            rebuilt_dimensions=sorted(rebuilt_dims),
            rebuilt_facts=sorted(rebuilt_facts),
            unchanged_tables=unchanged,
            scd2_new_versions=scd2_total,
            inferred_dims_created=inferred_total,
            ri_valid=ri_valid,
            ri_violations=ri_violations,
            full_rebuild=is_full,
        )

    @staticmethod
    def _check_referential_integrity(
        spec: StarSchemaSpec,
        dim_specs: dict[str, DimensionSpec],
        dims: dict[str, pl.DataFrame],
        facts: dict[str, pl.DataFrame],
    ) -> list[str]:
        violations: list[str] = []
        # Verify dimension surrogate key uniqueness (guards against accidental fan-out joins)
        for d_name, d_spec in dim_specs.items():
            d_df = dims.get(d_name)
            if d_df is not None and not d_df.is_empty() and d_spec.surrogate_key in d_df.columns:
                n_uniq = int(d_df[d_spec.surrogate_key].n_unique())
                if n_uniq != d_df.height:
                    violations.append(
                        f"Duplicate surrogate keys in {d_name}.{d_spec.surrogate_key}: {d_df.height} rows vs {n_uniq} unique."
                    )
        for rel in spec.relationships:
            if not rel.is_active:
                continue
            f_df = facts.get(rel.from_table)
            d_df = dims.get(rel.to_table)
            if f_df is None or d_df is None or f_df.is_empty() or d_df.is_empty():
                continue
            if rel.from_column not in f_df.columns or rel.to_column not in d_df.columns:
                violations.append(
                    f"Missing key column for relationship {rel.from_table}.{rel.from_column} -> {rel.to_table}.{rel.to_column}"
                )
                continue
            dim_keys = set(d_df[rel.to_column].to_list())
            fact_keys = set(f_df[rel.from_column].drop_nulls().to_list())
            orphans = fact_keys - dim_keys
            if orphans:
                violations.append(
                    f"RI violation: {len(orphans)} orphan keys in {rel.from_table}.{rel.from_column} -> {rel.to_table}.{rel.to_column}"
                )
        return violations
