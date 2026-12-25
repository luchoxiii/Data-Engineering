"""Motor de linaje de datos a nivel dataset y columna con detección de ciclos y análisis de impacto."""

from __future__ import annotations

from collections import defaultdict, deque
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

from .security import validate_identifier


class LineageCycleError(ValueError):
    """Se dispara si el grafo de linaje contiene dependencias circulares."""


@dataclass(frozen=True)
class LineageEdge:
    upstream_dataset: str
    downstream_dataset: str
    transformation: str
    column_mappings: tuple[dict[str, str], ...]


class LineageGraph:
    """Grafo dirigido acíclico (DAG) para trazabilidad upstream y análisis de impacto downstream."""

    def __init__(self, edges: list[LineageEdge]) -> None:
        self.edges: list[LineageEdge] = []
        self._downstream: dict[str, list[str]] = defaultdict(list)
        self._upstream: dict[str, list[str]] = defaultdict(list)
        self._nodes: set[str] = set()
        seen_pairs: set[tuple[str, str]] = set()
        for e in edges:
            u = validate_identifier(e.upstream_dataset, "upstream_dataset")
            d = validate_identifier(e.downstream_dataset, "downstream_dataset")
            if (u, d) in seen_pairs:
                raise ValueError(f"Arista de linaje duplicada detectada: {u} -> {d}")
            seen_pairs.add((u, d))
            self.edges.append(
                LineageEdge(
                    upstream_dataset=u,
                    downstream_dataset=d,
                    transformation=e.transformation,
                    column_mappings=e.column_mappings,
                )
            )
            self._downstream[u].append(d)
            self._upstream[d].append(u)
            self._nodes.update((u, d))
        self._assert_acyclic()

    def _assert_acyclic(self) -> None:
        in_deg: dict[str, int] = {n: 0 for n in self._nodes}
        for n in self._nodes:
            for dep in self._downstream.get(n, []):
                in_deg[dep] += 1
        q: deque[str] = deque(n for n, deg in in_deg.items() if deg == 0)
        visited = 0
        while q:
            cur = q.popleft()
            visited += 1
            for nxt in self._downstream.get(cur, []):
                in_deg[nxt] -= 1
                if in_deg[nxt] == 0:
                    q.append(nxt)
        if visited != len(self._nodes):
            raise LineageCycleError("Ciclo detectado en el grafo de linaje de datos.")

    def get_upstream(self, dataset_id: str) -> list[str]:
        target = validate_identifier(dataset_id, "dataset_id")
        seen: set[str] = set()
        q: deque[str] = deque(self._upstream.get(target, []))
        while q:
            cur = q.popleft()
            if cur not in seen:
                seen.add(cur)
                for parent in self._upstream.get(cur, []):
                    if parent not in seen:
                        q.append(parent)
        return sorted(seen)

    def get_downstream_impact(self, dataset_id: str) -> list[str]:
        target = validate_identifier(dataset_id, "dataset_id")
        seen: set[str] = set()
        q: deque[str] = deque(self._downstream.get(target, []))
        while q:
            cur = q.popleft()
            if cur not in seen:
                seen.add(cur)
                for child in self._downstream.get(cur, []):
                    if child not in seen:
                        q.append(child)
        return sorted(seen)

    def column_lineage_for(self, dataset_id: str, include_transitive: bool = False) -> list[dict[str, str]]:
        target = validate_identifier(dataset_id, "dataset_id")
        relevant_targets = {target}
        if include_transitive:
            relevant_targets.update(self.get_upstream(target))
        out: list[dict[str, str]] = []
        for e in self.edges:
            if e.downstream_dataset in relevant_targets:
                for m in e.column_mappings:
                    out.append(
                        {
                            "upstream_dataset": e.upstream_dataset,
                            "downstream_dataset": e.downstream_dataset,
                            "source_column": str(m.get("source", "")),
                            "target_column": str(m.get("target", "")),
                            "rule": str(m.get("rule", "")),
                            "transformation": e.transformation,
                        }
                    )
        return out


def load_lineage_graph(lineage_yaml: Path) -> LineageGraph:
    raw: dict[str, Any] = yaml.safe_load(lineage_yaml.read_text(encoding="utf-8")) or {}
    edges = [
        LineageEdge(
            upstream_dataset=str(e["upstream_dataset"]),
            downstream_dataset=str(e["downstream_dataset"]),
            transformation=str(e["transformation"]),
            column_mappings=tuple(e.get("column_mappings", [])),
        )
        for e in raw.get("edges", [])
    ]
    return LineageGraph(edges)
