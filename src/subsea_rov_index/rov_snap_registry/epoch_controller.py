"""Non-recursive Tarjan/DFS cycle detection for snapshot lineage and dependency graphs."""

from __future__ import annotations

from subsea_rov_index.core import SnapshotLineageCycleError


def detect_lineage_cycle(adjacency: dict[int, list[int]]) -> list[int] | None:
    """Iterative 3-color DFS detecting cycles in snapshot lineage graphs without recursion."""
    white, gray, black = 0, 1, 2
    color: dict[int, int] = {node: white for node in adjacency}
    for neighbors in adjacency.values():
        for dst in neighbors:
            if dst not in color:
                color[dst] = white

    parent_in_dfs: dict[int, int | None] = {}
    for start in sorted(color.keys()):
        if color[start] != white:
            continue
        stack: list[tuple[int, int]] = [(start, 0)]
        color[start] = gray
        parent_in_dfs[start] = None

        while stack:
            node, next_idx = stack[-1]
            neighbors = adjacency.get(node, [])
            if next_idx < len(neighbors):
                stack[-1] = (node, next_idx + 1)
                nxt = neighbors[next_idx]
                if nxt == node:
                    return [node, node]
                nxt_state = color.get(nxt, white)
                if nxt_state == gray:
                    cycle = [nxt, node]
                    cur = parent_in_dfs.get(node)
                    while cur is not None and cur != nxt:
                        cycle.append(cur)
                        cur = parent_in_dfs.get(cur)
                    cycle.append(nxt)
                    cycle.reverse()
                    return cycle
                if nxt_state == white:
                    color[nxt] = gray
                    parent_in_dfs[nxt] = node
                    stack.append((nxt, 0))
            else:
                color[node] = black
                stack.pop()
    return None


def assert_acyclic_lineage(
    existing_edges: list[tuple[int, int | None]],
    candidate_epoch: int,
    candidate_parent: int | None,
) -> None:
    adjacency: dict[int, list[int]] = {}
    for epoch_seq, parent_epoch in existing_edges:
        adjacency.setdefault(epoch_seq, [])
        if parent_epoch is not None:
            adjacency[epoch_seq].append(parent_epoch)

    adjacency.setdefault(candidate_epoch, [])
    if candidate_parent is not None:
        if candidate_parent not in adjacency[candidate_epoch]:
            adjacency[candidate_epoch].append(candidate_parent)

    cycle = detect_lineage_cycle(adjacency)
    if cycle is not None:
        raise SnapshotLineageCycleError(
            f"Snapshot lineage cycle detected: {' -> '.join(str(x) for x in cycle)}",
            {"cycle_path": cycle},
        )
