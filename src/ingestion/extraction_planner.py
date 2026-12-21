"""FK-aware extraction planner computing topological load levels."""

from __future__ import annotations

import networkx as nx
from src.connectors.base_connector import DiscoveredTable


class ExtractionPlanner:
    """Orders parent/dimension tables before dependent child/fact tables."""

    def plan_levels(self, tables: list[DiscoveredTable]) -> list[list[DiscoveredTable]]:
        by_name: dict[str, DiscoveredTable] = {t.table_name: t for t in tables}
        graph = nx.DiGraph()
        for t in tables:
            graph.add_node(t.table_name)
        for t in tables:
            for fk in t.foreign_keys:
                if fk.referred_table in by_name and fk.referred_table != t.table_name:
                    # Parent must be extracted before child
                    graph.add_edge(fk.referred_table, t.table_name)

        if nx.is_directed_acyclic_graph(graph):
            return [
                [by_name[name] for name in sorted(gen)]
                for gen in nx.topological_generations(graph)
            ]

        # Break cyclic FKs gracefully by falling back to alphabetical single level
        return [[by_name[name] for name in sorted(by_name)]]

    def plan_flat(self, tables: list[DiscoveredTable]) -> list[DiscoveredTable]:
        return [t for level in self.plan_levels(tables) for t in level]
