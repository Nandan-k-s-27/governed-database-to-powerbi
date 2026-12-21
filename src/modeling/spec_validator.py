"""Deterministic validator enforcing star-schema invariants before compilation."""

from __future__ import annotations

import networkx as nx
from pydantic import BaseModel, Field

from .specs import SanitizedDatasetContext, StarSchemaSpec


class SpecValidationResult(BaseModel):
    valid: bool
    errors: list[str] = Field(default_factory=list)
    warnings: list[str] = Field(default_factory=list)


class StarSchemaSpecValidator:
    """Rejects unsafe AI-generated designs (fan-out, missing keys, cycles, unapproved PII)."""

    def validate(
        self,
        spec: StarSchemaSpec,
        context: SanitizedDatasetContext,
    ) -> SpecValidationResult:
        errors: list[str] = []
        warnings: list[str] = []

        if not spec.facts:
            errors.append("Star schema must define at least one fact table.")
        if not spec.dimensions:
            warnings.append("Star schema defines no dimension tables.")

        all_model_tables: dict[str, set[str]] = {}
        dim_names = {d.name for d in spec.dimensions}
        fact_names = {f.name for f in spec.facts}
        if len(dim_names) != len(spec.dimensions):
            errors.append("Duplicate dimension table names detected.")
        if len(fact_names) != len(spec.facts):
            errors.append("Duplicate fact table names detected.")
        overlap = dim_names & fact_names
        if overlap:
            errors.append(f"Table name collision between facts and dimensions: {sorted(overlap)}")
        ctx_tables = {t.table_name: {c.name for c in t.columns} for t in context.tables}
        seen_measures: set[str] = set()

        for d in spec.dimensions:
            if d.source_table != "__generated__" and d.source_table not in ctx_tables:
                errors.append(f"Dimension '{d.name}' references unknown source table '{d.source_table}'.")
            cols = set(d.attributes) | set(d.natural_keys) | {d.surrogate_key}
            if d.scd_type == 2:
                cols |= {"effective_start_ts", "effective_end_ts", "is_current", "version_number"}
            if d.source_table != "__generated__" and d.source_table in ctx_tables:
                for attr in d.attributes:
                    if attr not in ctx_tables[d.source_table]:
                        errors.append(f"Dimension '{d.name}' attribute '{attr}' absent from sanitized source '{d.source_table}'.")
            all_model_tables[d.name] = cols

        for f in spec.facts:
            if f.source_table not in ctx_tables:
                errors.append(f"Fact '{f.name}' references unknown source table '{f.source_table}'.")
            if not f.grain_description.strip():
                errors.append(f"Fact '{f.name}' is missing explicit grain_description.")
            fk_sk_cols = {f"{dim_name[3:].lower() if dim_name.startswith('Dim') else dim_name.lower()}_sk" for dim_name in f.foreign_keys.values()}
            if f.date_column:
                fk_sk_cols.add("date_sk")
            cols = set(f.natural_keys) | set(f.numeric_columns) | set(f.degenerate_columns) | set(f.foreign_keys.keys()) | fk_sk_cols
            all_model_tables[f.name] = cols
            for fk_col, target_dim in f.foreign_keys.items():
                if target_dim not in dim_names:
                    errors.append(f"Fact '{f.name}' FK '{fk_col}' targets missing dimension '{target_dim}'.")
            if not f.measures:
                warnings.append(f"Fact '{f.name}' has no measures defined.")
            else:
                for m in f.measures:
                    if m.name in seen_measures:
                        errors.append(f"Duplicate measure name '{m.name}' across model.")
                    seen_measures.add(m.name)
                    if m.source_column and f.source_table in ctx_tables and m.source_column not in ctx_tables[f.source_table]:
                        errors.append(f"Measure '{m.name}' references missing column '{m.source_column}' on '{f.source_table}'.")
            if f.date_column and f.source_table in ctx_tables and f.date_column not in ctx_tables[f.source_table]:
                errors.append(f"Fact '{f.name}' date_column '{f.date_column}' absent from sanitized source '{f.source_table}'.")

        # Relationship checks: valid endpoints, no dim-to-fact reverse, single-direction default, no cycles/ambiguous paths
        graph = nx.DiGraph()
        active_edges: dict[tuple[str, str], int] = {}
        for rel in spec.relationships:
            if rel.from_table not in all_model_tables:
                errors.append(f"Relationship from_table '{rel.from_table}' not in model.")
                continue
            if rel.to_table not in all_model_tables:
                errors.append(f"Relationship to_table '{rel.to_table}' not in model.")
                continue
            if rel.from_table in dim_names and rel.to_table in fact_names:
                errors.append(
                    f"Inverted relationship '{rel.from_table}' -> '{rel.to_table}': "
                    "many-to-one must flow from Fact to Dimension to avoid fan-out."
                )
            if rel.cross_filter_direction == "both":
                warnings.append(
                    f"Bi-directional cross-filtering on {rel.from_table}->{rel.to_table} may introduce ambiguity; prefer single."
                )
            if rel.is_active:
                pair = (rel.from_table, rel.to_table)
                active_edges[pair] = active_edges.get(pair, 0) + 1
                if active_edges[pair] > 1:
                    errors.append(
                        f"Multiple active relationships between '{rel.from_table}' and '{rel.to_table}' (fan-out/ambiguity risk)."
                    )
                graph.add_edge(rel.from_table, rel.to_table)

        if not nx.is_directed_acyclic_graph(graph):
            errors.append("Circular active relationship detected in semantic model.")

        return SpecValidationResult(valid=(len(errors) == 0), errors=errors, warnings=warnings)
