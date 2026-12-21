"""TMDL relationship generator preferring clean single-direction star-schema joins."""

from __future__ import annotations

import uuid

from src.modeling.specs import RelationshipSpec
from .dax_generator import tmdl_quote_name


def render_relationships_tmdl(relationships: list[RelationshipSpec]) -> str:
    if not relationships:
        return ""
    blocks: list[str] = []
    for rel in relationships:
        rel_id = str(uuid.uuid5(uuid.NAMESPACE_DNS, f"{rel.from_table}.{rel.from_column}->{rel.to_table}.{rel.to_column}"))
        lines = [
            f"relationship {rel_id}",
            f"\tfromColumn: {tmdl_quote_name(rel.from_table)}.{tmdl_quote_name(rel.from_column)}",
            f"\ttoColumn: {tmdl_quote_name(rel.to_table)}.{tmdl_quote_name(rel.to_column)}",
        ]
        if rel.cardinality == "one_to_one":
            lines.append("\tfromCardinality: one")
            lines.append("\ttoCardinality: one")
        else:
            lines.append("\tfromCardinality: many")
            lines.append("\ttoCardinality: one")
        if rel.cross_filter_direction == "both":
            lines.append("\tcrossFilteringBehavior: bothDirections")
        else:
            lines.append("\tcrossFilteringBehavior: oneDirection")
        if not rel.is_active:
            lines.append("\tisActive: false")
        blocks.append("\n".join(lines))
    return "\n\n".join(blocks) + "\n"
