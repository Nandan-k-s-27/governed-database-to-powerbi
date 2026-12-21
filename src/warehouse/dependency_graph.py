"""Source -> Dimension -> Fact -> KPI dependency DAG for selective incremental rebuilds."""

from __future__ import annotations

import networkx as nx

from src.modeling.specs import StarSchemaSpec


class WarehouseDependencyGraph:
    """Computes exact impacted dimensions, facts, and KPIs when a source table changes."""

    def __init__(self, spec: StarSchemaSpec) -> None:
        self.spec = spec
        self.graph = nx.DiGraph()
        self._build()

    def _build(self) -> None:
        for d in self.spec.dimensions:
            src_node = f"src:{d.source_table}"
            dim_node = f"dim:{d.name}"
            self.graph.add_node(src_node, kind="source", name=d.source_table)
            self.graph.add_node(dim_node, kind="dimension", name=d.name)
            if d.source_table != "__generated__":
                self.graph.add_edge(src_node, dim_node)

        for f in self.spec.facts:
            src_node = f"src:{f.source_table}"
            fact_node = f"fact:{f.name}"
            self.graph.add_node(src_node, kind="source", name=f.source_table)
            self.graph.add_node(fact_node, kind="fact", name=f.name)
            self.graph.add_edge(src_node, fact_node)
            for dim_name in f.foreign_keys.values():
                self.graph.add_edge(f"dim:{dim_name}", fact_node)
            if f.date_column:
                self.graph.add_edge("dim:DimDate", fact_node)
            for m in f.measures:
                m_node = f"measure:{f.name}.{m.name}"
                self.graph.add_node(m_node, kind="measure", name=m.name)
                self.graph.add_edge(fact_node, m_node)

    def impacted_by_sources(self, changed_source_tables: set[str]) -> dict[str, list[str]]:
        dims: set[str] = set()
        facts: set[str] = set()
        measures: set[str] = set()
        for src in changed_source_tables:
            node = f"src:{src}"
            if node not in self.graph:
                continue
            for desc in nx.descendants(self.graph, node):
                kind = self.graph.nodes[desc]["kind"]
                name = self.graph.nodes[desc]["name"]
                if kind == "dimension":
                    dims.add(name)
                elif kind == "fact":
                    facts.add(name)
                elif kind == "measure":
                    measures.add(name)
        return {
            "dimensions": sorted(dims),
            "facts": sorted(facts),
            "measures": sorted(measures),
        }

    def export_edges(self) -> list[tuple[str, str]]:
        return list(self.graph.edges())
