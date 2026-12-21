"""Deterministic relationship discovery from declared FKs + naming/key heuristics."""

from __future__ import annotations

from pydantic import BaseModel

from .specs import SanitizedDatasetContext


class DiscoveredRelationship(BaseModel):
    from_table: str
    from_column: str
    to_table: str
    to_column: str
    source: str  # "foreign_key" | "naming_convention"
    confidence: float


class RelationshipDiscovery:
    """Infers many-to-one relationships cleanly without creating ambiguous fan-out."""

    def discover(self, context: SanitizedDatasetContext) -> list[DiscoveredRelationship]:
        rels: list[DiscoveredRelationship] = []
        seen: set[tuple[str, str, str, str]] = set()
        tables_by_name = {t.table_name: t for t in context.tables}

        # Map singular/plural table names to PK column
        pk_lookup: dict[str, tuple[str, str]] = {}
        for t in context.tables:
            if len(t.primary_keys) == 1:
                pk = t.primary_keys[0]
                pk_lookup[pk.lower()] = (t.table_name, pk)

        # 1. Explicit declared foreign keys (confidence = 1.0)
        for t in context.tables:
            for col in t.columns:
                if col.is_foreign_key and col.fk_target:
                    parts = col.fk_target.split(".")
                    if len(parts) >= 2:
                        ref_tbl, ref_col = parts[-2], parts[-1]
                        if ref_tbl in tables_by_name and ref_tbl != t.table_name:
                            key = (t.table_name, col.name, ref_tbl, ref_col)
                            if key not in seen:
                                seen.add(key)
                                rels.append(
                                    DiscoveredRelationship(
                                        from_table=t.table_name,
                                        from_column=col.name,
                                        to_table=ref_tbl,
                                        to_column=ref_col,
                                        source="foreign_key",
                                        confidence=1.0,
                                    )
                                )

        # 2. High-confidence matching PK column name convention
        for t in context.tables:
            pk_set = set(t.primary_keys)
            for col in t.columns:
                if col.name in pk_set:
                    continue
                target = pk_lookup.get(col.name.lower())
                if target and target[0] != t.table_name:
                    ref_tbl, ref_col = target
                    key = (t.table_name, col.name, ref_tbl, ref_col)
                    if key not in seen:
                        seen.add(key)
                        rels.append(
                            DiscoveredRelationship(
                                from_table=t.table_name,
                                from_column=col.name,
                                to_table=ref_tbl,
                                to_column=ref_col,
                                source="naming_convention",
                                confidence=0.85,
                            )
                        )
        return rels
