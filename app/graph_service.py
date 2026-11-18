"""Dependency-graph validation, replacement and fault classification."""
from __future__ import annotations

import sqlite3
from collections import deque

from .database import read_tx, write_tx
from .errors import (
    GraphError,
    InvalidRollbackTarget,
    NoGraph,
    RevisionConflict,
    SnapshotIntegrityError,
    UnknownRevision,
)
from .schemas import GraphPayload, GraphResponse, RollbackPayload, ServiceIn

# ---------------------------------------------------------------------------
# Validation
# ---------------------------------------------------------------------------


def validate_graph(payload: GraphPayload) -> tuple[list[str], dict[str, list[str]]]:
    """Validate a full-graph payload.

    Returns ``(nodes, upstream)`` where ``upstream[s]`` is the sorted list of
    services ``s`` depends on.  Raises :class:`GraphError` on any structural
    problem (duplicate names, unknown references or cycles); the caller keeps
    the previously committed graph untouched in that case.
    """
    nodes: list[str] = []
    seen: set[str] = set()
    duplicates: list[str] = []
    for svc in payload.services:
        if svc.name in seen:
            duplicates.append(svc.name)
        seen.add(svc.name)
        nodes.append(svc.name)
    if duplicates:
        raise GraphError(f"duplicate service names: {sorted(set(duplicates))}")

    node_set = set(nodes)
    upstream: dict[str, list[str]] = {}
    unknown: set[tuple[str, str]] = set()
    dup_edges: set[tuple[str, str]] = set()

    for svc in payload.services:
        deps: list[str] = []
        edge_seen: set[str] = set()
        for dep in svc.dependencies:
            if dep == svc.name:
                raise GraphError(f"service {svc.name!r} cannot depend on itself")
            if dep not in node_set:
                unknown.add((svc.name, dep))
            if dep in edge_seen:
                dup_edges.add((svc.name, dep))
            edge_seen.add(dep)
            deps.append(dep)
        upstream[svc.name] = deps

    if unknown:
        detail = ", ".join(f"{a}->{b}" for a, b in sorted(unknown))
        raise GraphError(f"unknown service references: {detail}")
    if dup_edges:
        detail = ", ".join(f"{a}->{b}" for a, b in sorted(dup_edges))
        raise GraphError(f"duplicate dependency edges: {detail}")

    _ensure_acyclic(nodes, upstream)
    return nodes, upstream


def _ensure_acyclic(nodes: list[str], upstream: dict[str, list[str]]) -> None:
    """Kahn's algorithm; anything left over when the queue drains is on a cycle."""
    indegree = {n: 0 for n in nodes}
    dependents: dict[str, list[str]] = {n: [] for n in nodes}
    for downstream, deps in upstream.items():
        for up in deps:
            indegree[downstream] += 1
            dependents[up].append(downstream)

    queue = deque(sorted(n for n, d in indegree.items() if d == 0))
    visited = 0
    while queue:
        node = queue.popleft()
        visited += 1
        for child in sorted(dependents[node]):
            indegree[child] -= 1
            if indegree[child] == 0:
                queue.append(child)

    if visited != len(nodes):
        cyclic = sorted(n for n, d in indegree.items() if d > 0)
        raise GraphError(f"dependency cycle detected involving: {cyclic}")


# ---------------------------------------------------------------------------
# Replacement / rollback
# ---------------------------------------------------------------------------


def _edge_rows(upstream: dict[str, list[str]]) -> list[tuple[str, str]]:
    return [
        (up, downstream)
        for downstream, deps in upstream.items()
        for up in deps
    ]


def _write_snapshot(
    conn: sqlite3.Connection,
    revision: int,
    version: str | None,
    operation: str,
    source_revision: int | None,
    nodes: list[str],
    upstream: dict[str, list[str]],
    committed_at: str | None = None,
) -> tuple[int, str]:
    """Insert one immutable snapshot; caller already holds the write txn.

    Returns ``(edge_count, committed_at)`` so the live graph metadata can be
    stamped with exactly the same time as its archived copy.
    """
    edges = _edge_rows(upstream)
    if committed_at is None:
        conn.execute(
            "INSERT INTO graph_snapshots "
            "(revision, version, operation, source_revision, service_count, edge_count) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            (revision, version, operation, source_revision, len(nodes), len(edges)),
        )
    else:
        conn.execute(
            "INSERT INTO graph_snapshots "
            "(revision, version, operation, source_revision, service_count, "
            "edge_count, committed_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                revision,
                version,
                operation,
                source_revision,
                len(nodes),
                len(edges),
                committed_at,
            ),
        )
    conn.executemany(
        "INSERT INTO snapshot_nodes (revision, service) VALUES (?, ?)",
        [(revision, n) for n in nodes],
    )
    conn.executemany(
        "INSERT INTO snapshot_edges (revision, upstream, downstream) VALUES (?, ?, ?)",
        [(revision, up, down) for up, down in edges],
    )
    stored_at = conn.execute(
        "SELECT committed_at FROM graph_snapshots WHERE revision = ?", (revision,)
    ).fetchone()["committed_at"]
    return len(edges), stored_at


def _replace_current_graph(
    conn: sqlite3.Connection,
    revision: int,
    version: str | None,
    committed_at: str,
    nodes: list[str],
    upstream: dict[str, list[str]],
) -> None:
    """Swap the live graph tables; caller already holds the write txn."""
    conn.execute("DELETE FROM edges")
    conn.execute("DELETE FROM nodes")
    conn.executemany(
        "INSERT INTO nodes (service, revision) VALUES (?, ?)",
        [(n, revision) for n in nodes],
    )
    conn.executemany(
        "INSERT INTO edges (revision, upstream, downstream) VALUES (?, ?, ?)",
        [(revision, up, down) for up, down in _edge_rows(upstream)],
    )
    conn.execute(
        "INSERT INTO graph_meta (id, revision, version) VALUES (1, ?, ?) "
        "ON CONFLICT(id) DO UPDATE SET revision = excluded.revision, "
        "version = excluded.version, committed_at = ?",
        (revision, version, committed_at),
    )


def _preserved_state(conn: sqlite3.Connection, nodes: list[str]) -> list[str]:
    if not nodes:
        return []
    return [
        r["service"]
        for r in conn.execute(
            "SELECT service FROM service_state WHERE service IN (%s) ORDER BY service"
            % ",".join("?" * len(nodes)),
            nodes,
        )
    ]


def replace_graph(payload: GraphPayload) -> dict:
    """Atomically replace the whole graph and archive its revision.

    Service-state rows (up/down + last seq) are keyed by service name and live
    outside the graph tables, so states of same-named services survive a
    replacement.  The swap of nodes/edges/meta and the immutable snapshot of
    the new revision happen in one write transaction: a failure leaves neither
    a new graph nor a partial snapshot behind.
    """
    nodes, upstream = validate_graph(payload)

    with write_tx() as conn:
        row = conn.execute("SELECT revision FROM graph_meta WHERE id = 1").fetchone()
        new_revision = (row["revision"] + 1) if row else 1

        edge_count, committed_at = _write_snapshot(
            conn, new_revision, payload.version, "replace", None, nodes, upstream
        )
        _replace_current_graph(
            conn, new_revision, payload.version, committed_at, nodes, upstream
        )
        preserved = _preserved_state(conn, nodes)

    return {
        "accepted": True,
        "revision": new_revision,
        "version": payload.version,
        "service_count": len(nodes),
        "edge_count": edge_count,
        "preserved_state": preserved,
    }


def _load_snapshot(
    conn: sqlite3.Connection, revision: int
) -> tuple[sqlite3.Row, list[str], dict[str, list[str]]]:
    """Load and integrity-check one historical snapshot."""
    meta = conn.execute(
        "SELECT revision, version, committed_at, operation, source_revision, "
        "service_count, edge_count FROM graph_snapshots WHERE revision = ?",
        (revision,),
    ).fetchone()
    if meta is None:
        raise UnknownRevision(f"no stored snapshot for graph revision {revision}")

    nodes = [
        r["service"]
        for r in conn.execute(
            "SELECT service FROM snapshot_nodes WHERE revision = ? ORDER BY service",
            (revision,),
        )
    ]
    upstream: dict[str, list[str]] = {n: [] for n in nodes}
    edge_rows = list(
        conn.execute(
            "SELECT upstream, downstream FROM snapshot_edges WHERE revision = ? "
            "ORDER BY upstream, downstream",
            (revision,),
        )
    )
    if (
        len(nodes) != meta["service_count"]
        or len(edge_rows) != meta["edge_count"]
        or len(upstream) != len(nodes)
    ):
        raise SnapshotIntegrityError(
            f"snapshot {revision} is incomplete: metadata says "
            f"{meta['service_count']} nodes / {meta['edge_count']} edges, "
            f"stored {len(nodes)} nodes / {len(edge_rows)} edges"
        )
    for edge in edge_rows:
        up, down = edge["upstream"], edge["downstream"]
        if up not in upstream or down not in upstream or up == down:
            raise SnapshotIntegrityError(
                f"snapshot {revision} has an invalid edge {up!r}->{down!r}"
            )
        upstream[down].append(up)

    try:
        _ensure_acyclic(nodes, upstream)
    except GraphError as exc:
        raise SnapshotIntegrityError(
            f"snapshot {revision} is not a valid DAG: {exc}"
        ) from exc
    return meta, nodes, upstream


def rollback_graph(payload: RollbackPayload) -> dict:
    """Restore nodes and edges from a historical revision as a new revision.

    ``expected_revision`` is the revision the caller observed.  It is compared
    against the committed revision *inside* the write transaction, so a graph
    replacement that committed in between makes the rollback fail with 409
    instead of silently overwriting the newer graph.

    Only topology (nodes/edges) is restored.  ``service_state`` (fault status
    and per-service last seq) is never touched, and states of services that
    re-enter the graph keep the usual by-name preservation semantics.
    """
    with write_tx() as conn:
        meta = conn.execute("SELECT revision FROM graph_meta WHERE id = 1").fetchone()
        if meta is None:
            raise NoGraph("no dependency graph has been committed yet")
        current_revision = meta["revision"]

        if payload.expected_revision != current_revision:
            raise RevisionConflict(
                f"expected current revision {payload.expected_revision}, "
                f"but current revision is {current_revision}; rollback refused",
                current_revision=current_revision,
                expected_revision=payload.expected_revision,
            )

        # Resolve the target snapshot first: an absent revision is a 404,
        # regardless of how it compares to the current revision.
        target_meta, nodes, upstream = _load_snapshot(
            conn, payload.target_revision
        )
        if payload.target_revision >= current_revision:
            raise InvalidRollbackTarget(
                f"revision {payload.target_revision} is not an earlier revision "
                f"(current is {current_revision}); rollback would not restore history"
            )

        new_revision = current_revision + 1
        version = target_meta["version"]
        edge_count, committed_at = _write_snapshot(
            conn,
            new_revision,
            version,
            "rollback",
            payload.target_revision,
            nodes,
            upstream,
        )
        _replace_current_graph(
            conn, new_revision, version, committed_at, nodes, upstream
        )
        preserved = _preserved_state(conn, nodes)

    return {
        "accepted": True,
        "revision": new_revision,
        "version": version,
        "target_revision": payload.target_revision,
        "service_count": len(nodes),
        "edge_count": edge_count,
        "preserved_state": preserved,
    }


# ---------------------------------------------------------------------------
# Reads
# ---------------------------------------------------------------------------


def _load_graph(conn: sqlite3.Connection) -> tuple[int, str | None, dict[str, list[str]]]:
    meta = conn.execute("SELECT revision, version FROM graph_meta WHERE id = 1").fetchone()
    if meta is None:
        raise NoGraph("no dependency graph has been committed yet")
    upstream: dict[str, list[str]] = {
        r["service"]: [] for r in conn.execute("SELECT service FROM nodes")
    }
    for r in conn.execute(
        "SELECT edges.upstream AS upstream, edges.downstream AS downstream "
        "FROM edges ORDER BY edges.upstream, edges.downstream"
    ):
        upstream[r["downstream"]].append(r["upstream"])
    return meta["revision"], meta["version"], upstream


def get_graph() -> GraphResponse:
    with read_tx() as conn:
        revision, version, upstream = _load_graph(conn)
        meta = conn.execute(
            "SELECT committed_at FROM graph_meta WHERE id = 1"
        ).fetchone()
        services = [
            ServiceIn(name=name, dependencies=sorted(deps))
            for name, deps in sorted(upstream.items())
        ]
    return GraphResponse(
        revision=revision,
        version=version,
        committed_at=meta["committed_at"],
        services=services,
    )


def list_snapshots() -> dict:
    """List all stored revisions (newest first) from one committed snapshot."""
    with read_tx() as conn:
        meta = conn.execute("SELECT revision FROM graph_meta WHERE id = 1").fetchone()
        if meta is None:
            raise NoGraph("no dependency graph has been committed yet")
        rows = conn.execute(
            "SELECT revision, version, committed_at, operation, source_revision, "
            "service_count, edge_count FROM graph_snapshots ORDER BY revision DESC"
        ).fetchall()
    return {
        "current_revision": meta["revision"],
        "snapshots": [
            {
                "revision": r["revision"],
                "version": r["version"],
                "committed_at": r["committed_at"],
                "operation": r["operation"],
                "source_revision": r["source_revision"],
                "service_count": r["service_count"],
                "edge_count": r["edge_count"],
            }
            for r in rows
        ],
    }


def get_snapshot(revision: int) -> dict:
    """Return one historical revision's topology (read-only)."""
    with read_tx() as conn:
        meta, _, upstream = _load_snapshot(conn, revision)
        services = [
            ServiceIn(name=name, dependencies=sorted(deps))
            for name, deps in sorted(upstream.items())
        ]
    return {
        "revision": meta["revision"],
        "version": meta["version"],
        "committed_at": meta["committed_at"],
        "operation": meta["operation"],
        "source_revision": meta["source_revision"],
        "services": services,
    }


def archive_legacy_graph() -> dict:
    """Archive the current graph once when upgrading a pre-snapshot database.

    Only the *currently committed* graph is stored, under its actual
    revision, marked ``legacy_import``.  No earlier revision is invented.
    Runs in the usual write transaction, so it is a no-op if a snapshot for
    the current revision already exists (including under concurrent startup).
    """
    with write_tx() as conn:
        meta = conn.execute(
            "SELECT revision, version, committed_at FROM graph_meta WHERE id = 1"
        ).fetchone()
        if meta is None:
            return {"imported": False, "revision": None}
        revision = meta["revision"]
        present = conn.execute(
            "SELECT 1 FROM graph_snapshots WHERE revision = ?", (revision,)
        ).fetchone()
        if present is not None:
            return {"imported": False, "revision": revision}

        nodes = [
            r["service"]
            for r in conn.execute("SELECT service FROM nodes ORDER BY service")
        ]
        upstream: dict[str, list[str]] = {n: [] for n in nodes}
        for r in conn.execute(
            "SELECT upstream, downstream FROM edges ORDER BY upstream, downstream"
        ):
            if r["downstream"] not in upstream or r["upstream"] not in upstream:
                raise SnapshotIntegrityError(
                    "current graph is inconsistent; refusing to archive it"
                )
            upstream[r["downstream"]].append(r["upstream"])
        _write_snapshot(
            conn,
            revision,
            meta["version"],
            "legacy_import",
            None,
            nodes,
            upstream,
            committed_at=meta["committed_at"],
        )
    return {"imported": True, "revision": revision}


# ---------------------------------------------------------------------------
# Fault classification
# ---------------------------------------------------------------------------


def classify_alerts() -> dict:
    """Compute actionable vs suppressed faults from one committed snapshot.

    A faulty service is *suppressed* only when there exists a dependency path
    on which **every** node is faulty leading to a root cause (a faulty
    service with no faulty upstream).  Healthy or never-reported nodes cut
    paths, so a fault behind such a node stays actionable.
    """
    with read_tx() as conn:
        revision, version, upstream = _load_graph(conn)
        down: set[str] = {
            r["service"]
            for r in conn.execute("SELECT service FROM service_state WHERE status = 'down'")
        }
        seq_rows = {
            r["service"]: r["last_seq"]
            for r in conn.execute("SELECT service, last_seq FROM service_state")
        }

    down_here = {s for s in down if s in upstream}
    roots = sorted(s for s in down_here if not any(u in down_here for u in upstream[s]))

    # Memoized DFS over the DAG: roots reachable from a node through down nodes only.
    memo: dict[str, list[str]] = {}

    def reachable_roots(node: str) -> list[str]:
        if node in memo:
            return memo[node]
        if node in roots:
            memo[node] = [node]
            return memo[node]
        found: set[str] = set()
        for up in upstream.get(node, []):
            if up in down_here:
                found.update(reachable_roots(up))
        memo[node] = sorted(found)
        return memo[node]

    # All-all-down paths from a node up to a given root (for transparency).
    def all_down_paths(node: str, root: str) -> list[list[str]]:
        if node == root:
            return [[node]]
        paths: list[list[str]] = []
        for up in upstream.get(node, []):
            if up in down_here:
                for tail in all_down_paths(up, root):
                    paths.append([node] + tail)
        return paths

    actionable: list[dict] = []
    suppressed: list[dict] = []
    for svc in sorted(down_here):
        # A root cause (faulty node with no faulty upstream) is always
        # actionable; only non-root nodes can be suppressed.
        if svc in roots:
            actionable.append({"service": svc, "last_seq": seq_rows[svc]})
            continue
        svc_roots = reachable_roots(svc)
        if svc_roots:
            paths: list[list[str]] = []
            for root in svc_roots:
                paths.extend(all_down_paths(svc, root))
            suppressed.append(
                {
                    "service": svc,
                    "last_seq": seq_rows[svc],
                    "root_causes": svc_roots,
                    "paths": sorted(paths),
                }
            )
        else:
            actionable.append({"service": svc, "last_seq": seq_rows[svc]})

    all_nodes = set(upstream)
    unreported = sorted(all_nodes - set(seq_rows))
    healthy = sorted(s for s in seq_rows if s in all_nodes and s not in down_here)

    return {
        "graph_revision": revision,
        "graph_version": version,
        "services": sorted(all_nodes),
        "actionable_faults": actionable,
        "suppressed_faults": suppressed,
        "down_services": sorted(down_here),
        "unreported_services": unreported,
        "healthy_services": healthy,
    }
