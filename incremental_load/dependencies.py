from __future__ import annotations

from collections import defaultdict
from typing import Any


def discover_parent_map(
    source_connector: Any,
    source_schema: str,
    batch_size: int = 1000,
) -> dict[str, set[str]]:
    escaped_schema = source_schema.replace("'", "''")
    query = f"""
        SELECT DISTINCT child.table_name, parent.table_name
        FROM information_schema.referential_constraints AS rc
        JOIN information_schema.key_column_usage AS child
          ON child.constraint_catalog = rc.constraint_catalog
         AND child.constraint_schema = rc.constraint_schema
         AND child.constraint_name = rc.constraint_name
        JOIN information_schema.constraint_column_usage AS parent
          ON parent.constraint_catalog = rc.unique_constraint_catalog
         AND parent.constraint_schema = rc.unique_constraint_schema
         AND parent.constraint_name = rc.unique_constraint_name
        WHERE child.table_schema = '{escaped_schema}'
          AND parent.table_schema = '{escaped_schema}'
    """
    result: dict[str, set[str]] = {}
    for batch in source_connector.read_batches(query=query, batch_size=batch_size):
        for child, parent in batch:
            result.setdefault(str(child).casefold(), set()).add(str(parent))
    return result


def build_dependency_graph(parent_map: dict[str, set[str]]) -> dict[str, set[str]]:
    return {
        child.casefold(): {parent.casefold() for parent in parents}
        for child, parents in parent_map.items()
    }


def add_required_parents(
    selected: list[str],
    parent_map: dict[str, set[str]],
    *,
    interactive: bool = True,
) -> list[str]:
    graph = build_dependency_graph(parent_map)
    selected_keys = {table.casefold() for table in selected}

    for child in list(selected):
        for parent in sorted(graph.get(child.casefold(), set())):
            if parent in selected_keys:
                continue
            if interactive:
                answer = input(
                    f"Child {child} requires parent {parent}. Include parent? (Y/N): "
                ).strip().casefold()
                if answer not in {"y", "yes"}:
                    raise ValueError(
                        f"Cannot load child {child} without parent {parent}."
                    )
            selected.append(parent)
            selected_keys.add(parent)
    return selected


def parent_first_order(
    tables: list[str],
    parent_map: dict[str, set[str]],
) -> list[str]:
    graph = build_dependency_graph(parent_map)
    names = {table.casefold(): table for table in tables}
    indegree = {name: 0 for name in names}
    children: dict[str, set[str]] = defaultdict(set)
    for child, parents in graph.items():
        if child not in names:
            continue
        for parent in parents:
            if parent in names:
                indegree[child] += 1
                children[parent].add(child)

    ready = sorted(name for name, degree in indegree.items() if degree == 0)
    result: list[str] = []
    while ready:
        parent = ready.pop(0)
        result.append(names[parent])
        for child in sorted(children[parent]):
            indegree[child] -= 1
            if indegree[child] == 0:
                ready.append(child)
    if len(result) != len(names):
        raise ValueError("A cycle was detected in table dependencies.")
    return result


def dependency_batches(
    tables: list[str],
    parent_map: dict[str, set[str]],
) -> list[list[str]]:
    graph = build_dependency_graph(parent_map)
    names = {table.casefold(): table for table in tables}
    remaining = set(names)
    dependencies = {
        name: graph.get(name, set()) & names.keys()
        for name in names
    }

    batches: list[list[str]] = []
    while remaining:
        ready = [
            name for name in names
            if name in remaining and not dependencies[name] & remaining
        ]
        if not ready:
            raise ValueError("A cycle was detected in table dependencies.")
        batches.append([names[name] for name in ready])
        remaining.difference_update(ready)
    return batches
