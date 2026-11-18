"""In-process tests for write-failure atomicity and legacy-database upgrade.

Uses only the standard library.  Injects SQLite trigger failures *inside* the
service transactions to prove that a failed graph archive / swap / rollback
leaves neither a new graph nor a partial snapshot behind.

    python tests/test_atomicity.py

Exits non-zero on failure.
"""
from __future__ import annotations

import os
import sqlite3
import sys
import tempfile
import threading
import traceback

TMPDIR = tempfile.mkdtemp(prefix="alert-atomicity-")
os.environ["ALERT_DB_PATH"] = os.path.join(TMPDIR, "test.db")

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app import database  # noqa: E402
from app.database import init_db, read_tx, write_tx  # noqa: E402
from app.errors import (  # noqa: E402
    InvalidRollbackTarget,
    RevisionConflict,
)
from app.graph_service import (  # noqa: E402
    archive_legacy_graph,
    get_graph,
    get_snapshot,
    list_snapshots,
    replace_graph,
    rollback_graph,
)
from app.schemas import GraphPayload, RollbackPayload  # noqa: E402

PASS = 0
FAIL = 0
FAILURES: list[str] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  PASS  {name}")
    else:
        FAIL += 1
        FAILURES.append(f"{name} {detail}")
        print(f"  FAIL  {name} {detail}")


def reset() -> None:
    with write_tx() as conn:
        for table in (
            "events",
            "service_state",
            "edges",
            "nodes",
            "graph_meta",
            "snapshot_edges",
            "snapshot_nodes",
            "graph_snapshots",
        ):
            conn.execute(f"DELETE FROM {table}")


def payload(version: str, spec: dict[str, list[str]]) -> GraphPayload:
    return GraphPayload(
        version=version,
        services=[{"name": n, "dependencies": d} for n, d in spec.items()],
    )


G1 = {"A": ["B"], "B": ["C"], "C": []}
G2 = {"A": ["X"], "X": []}

FAILPOINT_SQL = """
CREATE TABLE IF NOT EXISTS failpoint (name TEXT PRIMARY KEY);
CREATE TRIGGER IF NOT EXISTS fail_snapshot BEFORE INSERT ON snapshot_edges
WHEN EXISTS (SELECT 1 FROM failpoint WHERE name = 'snapshot')
BEGIN SELECT RAISE(ABORT, 'injected snapshot failure'); END;
CREATE TRIGGER IF NOT EXISTS fail_nodes BEFORE INSERT ON nodes
WHEN EXISTS (SELECT 1 FROM failpoint WHERE name = 'nodes')
BEGIN SELECT RAISE(ABORT, 'injected live-graph failure'); END;
"""


def enable_failpoint(name: str) -> None:
    with write_tx() as conn:
        conn.executescript(FAILPOINT_SQL)
        conn.execute("INSERT OR REPLACE INTO failpoint (name) VALUES (?)", (name,))


def disable_failpoints() -> None:
    with write_tx() as conn:
        conn.execute("CREATE TABLE IF NOT EXISTS failpoint (name TEXT PRIMARY KEY)")
        conn.execute("DELETE FROM failpoint")


def snapshot_revisions() -> list[int]:
    with read_tx() as conn:
        return [
            r["revision"]
            for r in conn.execute(
                "SELECT revision FROM graph_snapshots ORDER BY revision"
            )
        ]


def current_revision() -> int | None:
    with read_tx() as conn:
        row = conn.execute("SELECT revision FROM graph_meta WHERE id = 1").fetchone()
        return row["revision"] if row else None


def current_topology() -> dict[str, list[str]]:
    graph = get_graph()
    return {s.name: s.dependencies for s in graph.services}


def expect_failure(fn, label: str) -> bool:
    try:
        fn()
    except Exception:  # noqa: BLE001 - any database error is the expected outcome
        return True
    print(f"    (no exception raised for {label})")
    return False


def test_replace_failure_atomicity() -> None:
    print("[A1] failed replacement leaves no new graph / no partial snapshot")
    reset()
    replace_graph(payload("v1", G1))
    rev = current_revision()
    topo = current_topology()
    snapshots = snapshot_revisions()
    check("baseline revision 1 archived", rev == 1 and snapshots == [1], str(snapshots))

    # 1a: failure while writing the snapshot edges.
    enable_failpoint("snapshot")
    failed = expect_failure(lambda: replace_graph(payload("v2", G2)), "snapshot")
    disable_failpoints()
    check("snapshot write failure propagates", failed)
    check("graph unchanged after snapshot failure",
          current_revision() == rev and current_topology() == topo,
          f"{current_revision()} {current_topology()}")
    check("no partial snapshot row after snapshot failure",
          snapshot_revisions() == snapshots, str(snapshot_revisions()))

    # 1b: failure after a complete snapshot, while swapping the live graph.
    enable_failpoint("nodes")
    failed = expect_failure(lambda: replace_graph(payload("v2", G2)), "nodes")
    disable_failpoints()
    check("live-graph write failure propagates", failed)
    check("graph unchanged after live-graph failure",
          current_revision() == rev and current_topology() == topo,
          f"{current_revision()} {current_topology()}")
    check("snapshot written earlier in the failed txn is rolled back",
          snapshot_revisions() == snapshots, str(snapshot_revisions()))

    # The connection remains usable after rollback.
    status = replace_graph(payload("v2", G2))
    check("replacement works after a rolled-back failure",
          status["revision"] == 2 and snapshot_revisions() == [1, 2],
          str(status))


def test_rollback_failure_atomicity() -> None:
    print("[A2] failed rollback leaves current graph and history untouched")
    reset()
    replace_graph(payload("v1", G1))   # 1
    replace_graph(payload("v2", G2))   # 2
    topo = current_topology()
    snapshots = snapshot_revisions()

    # 2a: failure while archiving the rollback revision.
    enable_failpoint("snapshot")
    failed = expect_failure(
        lambda: rollback_graph(RollbackPayload(target_revision=1, expected_revision=2)),
        "rollback snapshot",
    )
    disable_failpoints()
    check("rollback snapshot failure propagates", failed)
    check("rollback failure leaves graph at revision 2",
          current_revision() == 2 and current_topology() == topo,
          f"{current_revision()} {current_topology()}")
    check("rollback failure leaves no snapshot",
          snapshot_revisions() == snapshots, str(snapshot_revisions()))

    # 2b: failure after archiving, while swapping the live graph.
    enable_failpoint("nodes")
    failed = expect_failure(
        lambda: rollback_graph(RollbackPayload(target_revision=1, expected_revision=2)),
        "rollback live graph",
    )
    disable_failpoints()
    check("rollback live-graph failure propagates", failed)
    check("rollback live-graph failure leaves graph unchanged",
          current_revision() == 2 and current_topology() == topo,
          f"{current_revision()} {current_topology()}")
    check("rollback live-graph failure leaves no snapshot",
          snapshot_revisions() == snapshots, str(snapshot_revisions()))

    # 2c: a corrupted snapshot is detected and refused without touching state.
    with write_tx() as conn:
        conn.execute("DELETE FROM snapshot_edges WHERE revision = 1")
    failed = expect_failure(
        lambda: rollback_graph(RollbackPayload(target_revision=1, expected_revision=2)),
        "integrity",
    )
    check("incomplete snapshot refused", failed)
    check("integrity failure leaves graph unchanged",
          current_revision() == 2 and current_topology() == topo,
          f"{current_revision()} {current_topology()}")


def test_stale_expected_revision() -> None:
    print("[A3] expected_revision guard")
    reset()
    replace_graph(payload("v1", G1))   # 1
    replace_graph(payload("v2", G2))   # 2
    try:
        rollback_graph(RollbackPayload(target_revision=1, expected_revision=1))
    except RevisionConflict as exc:
        check("stale expectation rejected with current revision",
              exc.current_revision == 2 and exc.expected_revision == 1, str(exc))
    else:
        check("stale expectation rejected", False, "no RevisionConflict")
    check("stale rollback did not change graph", current_revision() == 2)
    try:
        rollback_graph(RollbackPayload(target_revision=2, expected_revision=2))
    except InvalidRollbackTarget:
        check("rolling back to current revision refused", True)
    else:
        check("rolling back to current revision refused", False, "no error")
    check("history gained no spurious revision", snapshot_revisions() == [1, 2],
          str(snapshot_revisions()))


def create_legacy_db(path: str) -> None:
    """Create a database with the pre-snapshot schema and some state."""
    conn = sqlite3.connect(path)
    conn.executescript(
        """
        PRAGMA journal_mode = WAL;
        CREATE TABLE graph_meta (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            revision INTEGER NOT NULL,
            version TEXT,
            committed_at TEXT NOT NULL
        );
        CREATE TABLE nodes (service TEXT PRIMARY KEY, revision INTEGER NOT NULL);
        CREATE TABLE edges (
            revision INTEGER NOT NULL,
            upstream TEXT NOT NULL,
            downstream TEXT NOT NULL,
            PRIMARY KEY (revision, upstream, downstream)
        );
        CREATE TABLE service_state (
            service TEXT PRIMARY KEY,
            status TEXT NOT NULL CHECK (status IN ('up', 'down')),
            last_seq INTEGER NOT NULL CHECK (last_seq > 0)
        );
        CREATE TABLE events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            service TEXT NOT NULL,
            seq INTEGER NOT NULL,
            status TEXT NOT NULL CHECK (status IN ('up', 'down')),
            applied INTEGER NOT NULL,
            recorded_at TEXT NOT NULL
        );
        INSERT INTO graph_meta VALUES (1, 7, 'legacy', '2020-01-01T00:00:00.000Z');
        INSERT INTO nodes VALUES ('A', 7), ('B', 7);
        INSERT INTO edges VALUES (7, 'B', 'A');
        INSERT INTO service_state VALUES ('A', 'down', 3), ('B', 'up', 1);
        """
    )
    conn.commit()
    conn.close()


def test_legacy_upgrade() -> None:
    print("[A4] legacy database upgrade archives only the existing graph")
    path = os.path.join(TMPDIR, "legacy.db")
    create_legacy_db(path)
    original = database.DB_PATH

    conn = sqlite3.connect(path, isolation_level=None)
    conn.row_factory = sqlite3.Row
    old_local = getattr(database._local, "conn", None)
    database._local.conn = conn
    database.DB_PATH = path
    try:
        init_db()
        result = archive_legacy_graph()
        check("legacy graph archived exactly once",
              result == {"imported": True, "revision": 7}, str(result))
        check("only the existing revision is archived",
              snapshot_revisions() == [7], str(snapshot_revisions()))
        check("no earlier revision is invented",
              all(s["revision"] >= 7 for s in list_snapshots()["snapshots"]),
              str(list_snapshots()))
        snap = get_snapshot(7)
        deps = {s.name: s.dependencies for s in snap["services"]}
        check("archived snapshot matches the live legacy graph",
              deps == {"A": ["B"], "B": []}, str(deps))
        check("snapshot marked legacy_import",
              snap["operation"] == "legacy_import")
        check("legacy committed_at preserved",
              snap["committed_at"] == "2020-01-01T00:00:00.000Z",
              str(snap["committed_at"]))

        # Startup runs archive_legacy_graph every time; it must be a no-op.
        again = archive_legacy_graph()
        check("repeat upgrade is idempotent",
              again == {"imported": False, "revision": 7}, str(again))
        check("repeat upgrade adds no snapshot", snapshot_revisions() == [7],
              str(snapshot_revisions()))

        # Concurrent startups must also archive at most once.
        results: list[dict] = []
        lock = threading.Lock()

        def worker() -> None:
            c = sqlite3.connect(path, isolation_level=None, timeout=30)
            c.row_factory = sqlite3.Row
            database._local.conn = c
            try:
                results.append(archive_legacy_graph())
            finally:
                c.close()

        threads = [threading.Thread(target=worker) for _ in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        check("concurrent upgrades archive at most once",
              sum(1 for r in results if r["imported"]) <= 1
              and snapshot_revisions() == [7],
              str(results))
    finally:
        conn.close()
        database._local.conn = old_local
        database.DB_PATH = original


def test_snapshot_immutability() -> None:
    print("[A5] archived revisions are immutable")
    reset()
    replace_graph(payload("v1", G1))  # 1
    replace_graph(payload("v2", G2))  # 2
    attempts = [
        "UPDATE graph_snapshots SET version = 'tampered' WHERE revision = 1",
        "UPDATE snapshot_nodes SET service = 'Z' WHERE revision = 1",
        "UPDATE snapshot_edges SET upstream = 'Z' WHERE revision = 1",
    ]
    blocked = 0
    for sql in attempts:
        try:
            with write_tx() as conn:
                conn.execute(sql)
        except sqlite3.IntegrityError:
            blocked += 1
    check("direct snapshot rewrites are rejected", blocked == len(attempts), str(blocked))
    check("snapshot content still original",
          {s.name: s.dependencies for s in get_snapshot(1)["services"]}
          == {"A": ["B"], "B": ["C"], "C": []},
          str(get_snapshot(1)))


def main() -> int:
    try:
        init_db()
        test_replace_failure_atomicity()
        test_rollback_failure_atomicity()
        test_stale_expected_revision()
        test_legacy_upgrade()
        test_snapshot_immutability()
    except Exception:  # noqa: BLE001
        traceback.print_exc()
        return 2
    print(f"\n{'-' * 60}\nPASS={PASS} FAIL={FAIL}")
    if FAIL:
        print("Failures:")
        for f in FAILURES:
            print(" -", f)
        return 1
    print("ALL CHECKS PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
