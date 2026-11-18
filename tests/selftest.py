"""End-to-end self-test for the Dependency Alert API.

Runs entirely on the Python standard library so it works inside the slim
Docker container as well as on a host.  Point it at a running server:

    python tests/selftest.py            # default http://127.0.0.1:8000
    BASE_URL=http://host:8000 python tests/selftest.py

Exits non-zero on any failed check.  Covers graph validation/replacement,
report sequence semantics, suppression rules, recovery reclassification and
key concurrent interleavings.
"""
from __future__ import annotations

import json
import os
import sys
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

BASE_URL = os.environ.get("BASE_URL", "http://127.0.0.1:8000")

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


def request(method: str, path: str, body: dict | None = None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        BASE_URL + path,
        data=data,
        method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return resp.status, json.loads(resp.read().decode() or "{}")
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode() or "{}")


def reset() -> None:
    status, _ = request("POST", "/admin/reset")
    assert status == 200, status


# ---------------------------------------------------------------------------
# Test graphs
# ---------------------------------------------------------------------------

# A -> B -> D, A -> C -> D, plus X -> Y  (edges stored as "downstream deps on upstream")
GRAPH_V1 = {
    "version": "v1",
    "services": [
        {"name": "A", "dependencies": ["B", "C"]},
        {"name": "B", "dependencies": ["D"]},
        {"name": "C", "dependencies": ["D"]},
        {"name": "D", "dependencies": []},
        {"name": "X", "dependencies": ["Y"]},
        {"name": "Y", "dependencies": []},
    ],
}

# v2: same A/B/C/D topology (states preserved), Y removed, Z added (X->Z)
GRAPH_V2 = {
    "version": "v2",
    "services": [
        {"name": "A", "dependencies": ["B", "C"]},
        {"name": "B", "dependencies": ["D"]},
        {"name": "C", "dependencies": ["D"]},
        {"name": "D", "dependencies": []},
        {"name": "X", "dependencies": ["Z"]},
        {"name": "Z", "dependencies": []},
    ],
}

CYCLIC_GRAPH = {
    "services": [
        {"name": "A", "dependencies": ["B"]},
        {"name": "B", "dependencies": ["C"]},
        {"name": "C", "dependencies": ["A"]},
    ]
}

UNKNOWN_REF_GRAPH_BAD = {
    "services": [{"name": "A", "dependencies": ["GHOST"]}]
}


def test_graph_validation() -> None:
    print("[T1] graph validation & atomic replacement")
    reset()

    status, body = request("GET", "/alerts")
    check("alerts before any graph -> 409", status == 409, str(body))

    status, body = request("POST", "/graph", CYCLIC_GRAPH)
    check("cyclic graph rejected 422", status == 422 and body["error"] == "invalid_graph", str(body))

    status, body = request("POST", "/graph", UNKNOWN_REF_GRAPH_BAD)
    check("unknown reference rejected 422", status == 422, str(body))

    status, body = request("POST", "/graph", {
        "services": [
            {"name": "A", "dependencies": ["B"]},
            {"name": "A", "dependencies": []},
            {"name": "B", "dependencies": []},
        ]
    })
    check("duplicate service rejected 422", status == 422, str(body))

    status, body = request("POST", "/graph", {
        "services": [
            {"name": "A", "dependencies": ["B", "B"]},
            {"name": "B", "dependencies": []},
        ]
    })
    check("duplicate edge rejected 422", status == 422, str(body))

    status, body = request("POST", "/graph", {
        "services": [{"name": "A", "dependencies": ["A"]}]
    })
    check("self dependency rejected 422", status == 422, str(body))

    status, body = request("POST", "/graph", GRAPH_V1)
    check("valid graph accepted", status == 200 and body["revision"] == 1, str(body))
    check("edge count correct", body["edge_count"] == 5, str(body))

    # Rejected replacement must keep the old version.
    status, _ = request("POST", "/graph", CYCLIC_GRAPH)
    status, body = request("GET", "/graph")
    check(
        "old graph retained after rejected replacement",
        status == 200 and body["revision"] == 1 and body["version"] == "v1",
        str(body),
    )

    status, body = request("POST", "/graph", GRAPH_V1)
    check("re-commit increments revision", status == 200 and body["revision"] == 2, str(body))


def test_report_semantics() -> None:
    print("[T2] report sequence semantics")
    reset()
    request("POST", "/graph", GRAPH_V1)

    status, body = request("POST", "/reports", {"service": "NOPE", "seq": 1, "status": "fault"})
    check("unknown service report -> 404", status == 404, str(body))

    status, body = request("POST", "/reports", {"service": "D", "seq": 0, "status": "fault"})
    check("non-positive seq -> 422", status == 422, str(body))

    status, body = request("POST", "/reports", {"service": "D", "seq": 1, "status": "fault"})
    check("first fault applied", status == 200 and body["applied"] is True, str(body))

    status, body = request("POST", "/reports", {"service": "D", "seq": 1, "status": "fault"})
    check(
        "same seq same content idempotent retry",
        status == 200 and body["applied"] is False and body["duplicate"] is True,
        str(body),
    )

    status, body = request("POST", "/reports", {"service": "D", "seq": 1, "status": "recover"})
    check("same seq different content -> 409", status == 409, str(body))

    # State must not have been changed by the conflicting retry.
    status, alerts = request("GET", "/alerts")
    d_down = "D" in alerts["down_services"]
    check("conflict did not change state", d_down, str(alerts))

    status, body = request("POST", "/reports", {"service": "D", "seq": 3, "status": "recover"})
    check("higher seq applies (gaps allowed)", status == 200 and body["applied"] is True, str(body))

    status, body = request("POST", "/reports", {"service": "D", "seq": 2, "status": "fault"})
    check("late lower seq -> 409", status == 409, str(body))

    status, alerts = request("GET", "/alerts")
    check("late report never rolls state back", "D" not in alerts["down_services"], str(alerts))

    status, body = request("POST", "/reports", {"service": "D", "seq": 3, "status": "fault"})
    check("retry of old seq after newer state -> 409", status == 409, str(body))


def test_suppression() -> None:
    print("[T3] suppression: only all-faulty paths suppress; healthy/unreported cut paths")
    reset()
    request("POST", "/graph", GRAPH_V1)

    def fault(svc: str, seq: int):
        return request("POST", "/reports", {"service": svc, "seq": seq, "status": "fault"})

    fault("D", 1)
    fault("B", 1)
    fault("A", 1)

    status, alerts = request("GET", "/alerts")
    actionable = [f["service"] for f in alerts["actionable_faults"]]
    suppressed = {f["service"]: f for f in alerts["suppressed_faults"]}
    check("root D is actionable", actionable == ["D"], str(alerts))
    check("B suppressed by D", "B" in suppressed and suppressed["B"]["root_causes"] == ["D"], str(alerts))
    check(
        "A suppressed only via all-down B-D path (C healthy cuts the other branch)",
        "A" in suppressed and suppressed["A"]["root_causes"] == ["D"],
        str(alerts),
    )
    check(
        "A path list only contains all-down paths",
        suppressed["A"]["paths"] == [["A", "B", "D"]],
        str(suppressed["A"]),
    )

    # C becomes faulty too: second all-down path opens.
    fault("C", 1)
    _, alerts = request("GET", "/alerts")
    suppressed = {f["service"]: f for f in alerts["suppressed_faults"]}
    check(
        "A gains second all-down path A-C-D",
        suppressed["A"]["paths"] == [["A", "B", "D"], ["A", "C", "D"]],
        str(suppressed["A"]),
    )

    # B recovers: A must stay suppressed via C, B becomes actionable if still down?
    # B is up now -> A's B-branch is cut, C-branch still all down.
    request("POST", "/reports", {"service": "B", "seq": 2, "status": "recover"})
    _, alerts = request("GET", "/alerts")
    actionable = [f["service"] for f in alerts["actionable_faults"]]
    suppressed = {f["service"]: f for f in alerts["suppressed_faults"]}
    check("after B recovery: D remains actionable", actionable == ["D"], str(alerts))
    check(
        "A remains suppressed via C only; B removed from suppressed (healthy)",
        "A" in suppressed and "B" not in suppressed
        and suppressed["A"]["paths"] == [["A", "C", "D"]],
        str(alerts),
    )

    # D recovers: C is still faulty with no faulty upstream, so C becomes the
    # root (actionable) and A stays suppressed via the all-down A->C path --
    # reclassification happens immediately, no resend needed.
    request("POST", "/reports", {"service": "D", "seq": 2, "status": "recover"})
    _, alerts = request("GET", "/alerts")
    actionable = sorted(f["service"] for f in alerts["actionable_faults"])
    suppressed = {f["service"]: f for f in alerts["suppressed_faults"]}
    check(
        "D recovery immediately makes C the new actionable root",
        actionable == ["C"],
        str(alerts),
    )
    check(
        "A reclassified to suppressed-by-C without resend",
        "A" in suppressed and suppressed["A"]["root_causes"] == ["C"]
        and suppressed["A"]["paths"] == [["A", "C"]],
        str(alerts),
    )

    # C recovers too: A is still faulty but no all-down path remains at all,
    # so it must immediately become actionable.
    request("POST", "/reports", {"service": "C", "seq": 2, "status": "recover"})
    _, alerts = request("GET", "/alerts")
    actionable = sorted(f["service"] for f in alerts["actionable_faults"])
    check(
        "once all all-down paths are cut, A becomes actionable without resend",
        actionable == ["A"],
        str(alerts),
    )
    check("no suppressed faults remain", alerts["suppressed_faults"] == [], str(alerts))
    check("healthy list includes recovered B, C and D",
          {"B", "C", "D"}.issubset(set(alerts["healthy_services"])), str(alerts))

    # Never-reported nodes cut paths.  Fresh graph: X down, Y never reported.
    reset()
    request("POST", "/graph", GRAPH_V1)
    fault("X", 1)
    _, alerts = request("GET", "/alerts")
    actionable = [f["service"] for f in alerts["actionable_faults"]]
    check("unreported upstream Y means X stays actionable", actionable == ["X"], str(alerts))
    check("Y listed as unreported", "Y" in alerts["unreported_services"], str(alerts))

    # A single isolated fault with no upstream is always actionable.
    fault("Y", 1)
    _, alerts = request("GET", "/alerts")
    actionable = sorted(f["service"] for f in alerts["actionable_faults"])
    suppressed = {f["service"] for f in alerts["suppressed_faults"]}
    check("Y root actionable", "Y" in actionable, str(alerts))
    check("X now suppressed by Y", "X" in suppressed, str(alerts))


def test_graph_replace_preserves_state() -> None:
    print("[T4] graph replacement preserves same-named states; dropped node state hidden")
    reset()
    request("POST", "/graph", GRAPH_V1)
    request("POST", "/reports", {"service": "D", "seq": 1, "status": "fault"})
    request("POST", "/reports", {"service": "B", "seq": 7, "status": "fault"})
    request("POST", "/reports", {"service": "Y", "seq": 1, "status": "fault"})

    status, body = request("POST", "/graph", GRAPH_V2)
    check("v2 accepted", status == 200 and body["revision"] == 2, str(body))
    check(
        "same-named service states in the new graph are preserved",
        set(body["preserved_state"]) == {"B", "D"},
        str(body),
    )

    _, alerts = request("GET", "/alerts")
    check("D still down after swap", "D" in alerts["down_services"], str(alerts))
    check("B still down after swap", "B" in alerts["down_services"], str(alerts))
    check("dropped-node state not exposed", "Y" not in alerts["down_services"], str(alerts))
    check("new node Z reported as unreported", "Z" in alerts["unreported_services"], str(alerts))

    # Sequence numbers preserved as well: seq 7 already used for B.
    status, body = request("POST", "/reports", {"service": "B", "seq": 7, "status": "fault"})
    check("seq history preserved across swap (idempotent)", body["duplicate"] is True, str(body))
    status, _ = request("POST", "/reports", {"service": "B", "seq": 6, "status": "recover"})
    check("stale seq after swap still rejected", status == 409)

    # And if Y comes back in a later version, its old state resurfaces.
    status, _ = request("POST", "/graph", GRAPH_V1)
    _, alerts = request("GET", "/alerts")
    check("re-added Y shows its preserved down state", "Y" in alerts["down_services"], str(alerts))


def test_concurrency() -> None:
    print("[T5] concurrent interleavings")
    reset()
    request("POST", "/graph", GRAPH_V1)

    # 5a: parallel reports with distinct seqs for one service.  Under real
    # at processing time must be rejected (409) and state may never roll back.
    seqs = [2, 5, 3, 8, 1]
    with ThreadPoolExecutor(max_workers=5) as pool:
        futs = [
            pool.submit(request, "POST", "/reports",
                        {"service": "A", "seq": s, "status": "fault" if s % 2 else "recover"})
            for s in seqs
        ]
        results = [f.result() for f in futs]
    ok = [b for st, b in results if st == 200]
    stale_pairs = [(st, b) for st, b in results if st == 409 and "stale" in b["detail"]]
    stale_seqs = [s for s in seqs if any(f"seq {s} <" in b["detail"] for _, b in stale_pairs)]
    applied_seqs = sorted(b["seq"] for b in ok if b["applied"])
    check(
        "applied seqs form a strictly increasing chain",
        all(a < b for a, b in zip(applied_seqs, applied_seqs[1:])),
        str(results),
    )
    check(
        "a report rejected as stale is one that arrived out of order",
        all(s < max(applied_seqs) for s in stale_seqs),
        str(results),
    )
    check("no unexpected error codes", all(st in (200, 409) for st, _ in results), str(results))
    _, alerts = request("GET", "/alerts")
    # Final state matches the content of the highest-seq report (seq 8 -> recover),
    # proving a late low seq never rolled the state backwards.
    check(
        "state never rolled back: A reflects highest seq (seq 8 recover -> up)",
        "A" in alerts["healthy_services"],
        str(alerts),
    )

    # 5b: burst of identical (service, seq, content): one apply, rest idempotent.
    reset()
    request("POST", "/graph", GRAPH_V1)
    with ThreadPoolExecutor(max_workers=8) as pool:
        futs = [pool.submit(request, "POST", "/reports",
                            {"service": "A", "seq": 1, "status": "fault"})
                for _ in range(8)]
        burst = [f.result() for f in futs]
    applied = sum(1 for st, b in burst if st == 200 and b["applied"])
    dupes = sum(1 for st, b in burst if st == 200 and b["duplicate"])
    check("identical concurrent retries: exactly 1 apply", applied == 1, str(burst))
    check("identical concurrent retries: 7 idempotent", dupes == 7, str(burst))

    # 5c: same seq, different content in parallel: one wins, others 409, no crash.
    reset()
    request("POST", "/graph", GRAPH_V1)
    with ThreadPoolExecutor(max_workers=4) as pool:
        futs = [
            pool.submit(request, "POST", "/reports",
                        {"service": "A", "seq": 1, "status": "fault"}),
            pool.submit(request, "POST", "/reports",
                        {"service": "A", "seq": 1, "status": "recover"}),
        ]
        race = [f.result() for f in futs]
    ok = [b for st, b in race if st == 200]
    conf = [st for st, _ in race if st == 409]
    check("same-seq conflicting race: one accepted, one 409",
          len(ok) == 1 and len(conf) == 1, str(race))

    # 5d: parallel graph replacements: every observed revision is a fully
    # committed graph; no mixed node/edge sets.
    alt_graphs = [
        {"version": f"g{i}", "services": [
            {"name": f"S{j}", "dependencies": [f"S{j-1}"] if j else []}
            for j in range(i + 1)
        ]}
        for i in range(1, 4)
    ]
    with ThreadPoolExecutor(max_workers=6) as pool:
        futs = [pool.submit(request, "POST", "/graph", g) for g in alt_graphs for _ in range(2)]
        replacements = [f.result() for f in futs]
    check("all parallel replacements accepted", all(st == 200 for st, _ in replacements),
          str(replacements))
    status, graph = request("GET", "/graph")
    names = sorted(s["name"] for s in graph["services"])
    expected = sorted(
        s["name"]
        for s in next(g for g in alt_graphs if g["version"] == graph["version"])["services"]
    )
    check("final graph internally consistent", names == expected, str(graph))

    # 5e: replace + query interleaving: every alerts snapshot must be
    # internally consistent with exactly one committed revision.
    with ThreadPoolExecutor(max_workers=6) as pool:
        writer = [pool.submit(request, "POST", "/graph", g) for g in alt_graphs for _ in range(3)]
        reader = [pool.submit(request, "GET", "/alerts") for _ in range(30)]
        for f in writer:
            f.result()
        reads = [f.result() for f in reader]

    consistent = True
    for st, body in reads:
        if st != 200:
            consistent = False
            break
        nodes = set(body["services"])
        classified = (
            set(body["down_services"])
            | set(body["unreported_services"])
            | set(body["healthy_services"])
        )
        action = {f["service"] for f in body["actionable_faults"]}
        supp = {f["service"] for f in body["suppressed_faults"]}
        if classified != nodes:
            consistent = False  # every node belongs to exactly one class
        if action | supp != set(body["down_services"]) or action & supp:
            consistent = False  # every down node is either actionable or suppressed
    check(
        "every concurrent read is a consistent single-revision snapshot",
        consistent,
        str(reads[:2]),
    )


def test_graph_rollback() -> None:
    print("[T6] revision snapshots & rollback")
    reset()
    request("POST", "/graph", GRAPH_V1)          # revision 1
    request("POST", "/reports", {"service": "D", "seq": 1, "status": "fault"})
    request("POST", "/reports", {"service": "Y", "seq": 4, "status": "fault"})
    request("POST", "/graph", GRAPH_V2)          # revision 2 (Y dropped)
    request("POST", "/reports", {"service": "D", "seq": 2, "status": "recover"})
    request("POST", "/reports", {"service": "B", "seq": 8, "status": "fault"})
    request("POST", "/reports", {"service": "A", "seq": 1, "status": "fault"})
    request("POST", "/reports", {"service": "X", "seq": 1, "status": "fault"})

    # Snapshot list is newest-first and complete, one entry per revision.
    status, body = request("GET", "/graph/snapshots")
    revs = [s["revision"] for s in body["snapshots"]]
    check("snapshot list available and newest-first", status == 200 and revs == [2, 1], str(body))
    check("snapshot list marks current revision", body["current_revision"] == 2, str(body))
    check(
        "snapshot metadata records operation and counts",
        all(s["operation"] == "replace" and s["service_count"] == 6
            and s["edge_count"] == 5 for s in body["snapshots"]),
        str(body),
    )

    status, snap1 = request("GET", "/graph/snapshots/1")
    names1 = {s["name"] for s in snap1["services"]}
    deps = {s["name"]: s["dependencies"] for s in snap1["services"]}
    check("historical revision 1 readable", status == 200 and names1 == {"A", "B", "C", "D", "X", "Y"}, str(snap1))
    check("historical revision 1 topology exact", deps.get("X") == ["Y"] and deps.get("A") == ["B", "C"], str(snap1))

    status, body = request("GET", "/graph/snapshots/999")
    check("unknown revision -> 404", status == 404 and body["error"] == "unknown_revision", str(body))

    # Rollback request needs the revision the caller observed.
    status, body = request("POST", "/graph/rollback",
                           {"target_revision": 1, "expected_revision": 1})
    check("stale expected_revision -> 409 revision_conflict",
          status == 409 and body["error"] == "revision_conflict"
          and body["current_revision"] == 2, str(body))
    _, alerts = request("GET", "/alerts")
    check("refused rollback did not change the graph", alerts["graph_revision"] == 2, str(alerts))

    status, body = request("POST", "/graph/rollback",
                           {"target_revision": 2, "expected_revision": 2})
    check("current/younger target -> 409 invalid_rollback_target", status == 409, str(body))

    status, body = request("POST", "/graph/rollback",
                           {"target_revision": 7, "expected_revision": 2})
    check("unknown target -> 404", status == 404 and body["error"] == "unknown_revision", str(body))

    status, body = request("POST", "/graph/rollback",
                           {"target_revision": 1, "expected_revision": 2})
    check("rollback accepted", status == 200 and body["accepted"] is True, str(body))
    check("rollback generates a new increasing revision",
          body["revision"] == 3 and body["target_revision"] == 1, str(body))
    check("rollback reports restored topology size",
          body["service_count"] == 6 and body["edge_count"] == 5, str(body))

    status, graph = request("GET", "/graph")
    check("current graph is the restored v1 topology",
          graph["revision"] == 3 and graph["version"] == "v1"
          and {s["name"] for s in graph["services"]} == names1, str(graph))

    # Fault states and seq must keep their *current* values (D up/seq 2,
    # B down/seq 8, Y down/seq 4 from before it was dropped).
    _, alerts = request("GET", "/alerts")
    down = set(alerts["down_services"])
    check("rollback keeps current fault states (D recovered stays up)",
          "D" not in down and "B" in down, str(alerts))
    check("re-added Y resurfaces with its preserved state", "Y" in down, str(alerts))
    check("rollback reclassifies /alerts against the restored graph immediately",
          alerts["graph_revision"] == 3
          and {f["service"] for f in alerts["suppressed_faults"]} == {"A", "X"}
          and {f["service"] for f in alerts["actionable_faults"]} == {"B", "Y"},
          str(alerts))

    status, body = request("POST", "/reports", {"service": "B", "seq": 8, "status": "fault"})
    check("rollback did not roll seq back (seq 8 still current)",
          status == 200 and body["duplicate"] is True, str(body))
    status, _ = request("POST", "/reports", {"service": "D", "seq": 2, "status": "recover"})
    check("rollback did not roll seq back for recovered D (seq 2 idempotent)", status == 200)

    # The rollback itself is archived immutably and is a valid rollback target.
    status, body = request("GET", "/graph/snapshots")
    check("snapshot list now has 3 revisions with rollback metadata",
          [s["revision"] for s in body["snapshots"]] == [3, 2, 1]
          and body["snapshots"][0]["operation"] == "rollback"
          and body["snapshots"][0]["source_revision"] == 1, str(body))
    status, body = request("POST", "/graph/rollback",
                           {"target_revision": 3, "expected_revision": 3})
    check("cannot roll back to the current revision", status == 409, str(body))
    status, body = request("POST", "/graph/rollback",
                           {"target_revision": 2, "expected_revision": 3})
    check("can roll forward to a later archived revision as a new revision",
          status == 200 and body["revision"] == 4, str(body))

    # Bad payloads are rejected by request validation.
    status, _ = request("POST", "/graph/rollback",
                        {"target_revision": 0, "expected_revision": 4})
    check("non-positive target -> 422", status == 422)
    status, _ = request("POST", "/graph/rollback", {"target_revision": 1})
    check("missing expected_revision -> 422", status == 422)


def test_rollback_concurrency() -> None:
    print("[T7] rollback concurrency & atomicity")
    reset()
    request("POST", "/graph", GRAPH_V1)  # rev 1

    # 7a: two rollbacks with the same expected revision race; exactly one wins.
    request("POST", "/graph", GRAPH_V2)  # rev 2
    with ThreadPoolExecutor(max_workers=2) as pool:
        futs = [pool.submit(request, "POST", "/graph/rollback",
                            {"target_revision": 1, "expected_revision": 2})
                for _ in range(2)]
        race = [f.result() for f in futs]
    wins = [b for st, b in race if st == 200]
    conflicts = [b for st, b in race if st == 409]
    check("same-expected rollback race: exactly one commits",
          len(wins) == 1 and len(conflicts) == 1, str(race))
    check("loser sees revision_conflict",
          conflicts and conflicts[0]["error"] == "revision_conflict", str(race))
    _, graph = request("GET", "/graph")
    check("winning rollback revision is exactly expected+1",
          graph["revision"] == 3 and wins[0]["revision"] == 3, str(graph))
    _, snaps = request("GET", "/graph/snapshots")
    check("exactly one snapshot per committed revision",
          sorted(s["revision"] for s in snaps["snapshots"]) == [1, 2, 3], str(snaps))

    # 7b: replacement racing a rollback with a now-stale expectation.
    request("POST", "/graph", GRAPH_V1)  # rev 4
    _, graph = request("GET", "/graph")
    observed = graph["revision"]
    with ThreadPoolExecutor(max_workers=2) as pool:
        replace_fut = pool.submit(request, "POST", "/graph", GRAPH_V2)
        rollback_fut = pool.submit(request, "POST", "/graph/rollback",
                                   {"target_revision": 1, "expected_revision": observed})
        rep, rb = replace_fut.result(), rollback_fut.result()
    # Whichever order they commit in, the rollback may only succeed if it
    # actually ran before the replacement; the committed state must be a
    # single coherent revision and history must remain gapless.
    _, graph = request("GET", "/graph")
    _, snaps = request("GET", "/graph/snapshots")
    revs = sorted(s["revision"] for s in snaps["snapshots"])
    check("replace/rollback race leaves a coherent current revision",
          graph["revision"] == max(revs), str(graph))
    check("replace/rollback race leaves gapless history",
          revs == list(range(1, graph["revision"] + 1)), str(revs))
    check("rollback outcome is either committed or revision_conflict",
          rb[0] in (200, 409), str(rb))

    # 7c: rollback interleaved with reads: every /alerts snapshot matches one
    # committed revision and a single node/edge set.
    request("POST", "/graph", GRAPH_V1)
    _, start = request("GET", "/graph/snapshots")
    base = start["current_revision"]
    with ThreadPoolExecutor(max_workers=8) as pool:
        writers = [
            pool.submit(request, "POST", "/graph/rollback",
                        {"target_revision": 1, "expected_revision": base + i})
            for i in range(4)
        ]
        readers = [pool.submit(request, "GET", "/alerts") for _ in range(40)]
        for f in writers:
            f.result()
        reads = [f.result() for f in readers]

    consistent = True
    for st, body in reads:
        if st != 200:
            consistent = False
            break
        nodes = set(body["services"])
        classified = (set(body["down_services"]) | set(body["unreported_services"])
                      | set(body["healthy_services"]))
        action = {f["service"] for f in body["actionable_faults"]}
        supp = {f["service"] for f in body["suppressed_faults"]}
        if classified != nodes or action | supp != set(body["down_services"]) \
                or action & supp:
            consistent = False
    check("every read during concurrent rollbacks is a single-revision snapshot",
          consistent, str(reads[:2]))

    # 7d: reports racing a rollback that drops the reported service.  Either
    # the report is accepted before the rollback (state preserved by name) or
    # rejected with 404 after it; both are consistent, never a torn state.
    request("POST", "/graph", GRAPH_V1)  # revision ids keep increasing
    _, snaps = request("GET", "/graph/snapshots")
    current = snaps["current_revision"]
    with ThreadPoolExecutor(max_workers=2) as pool:
        rollback_fut = pool.submit(request, "POST", "/graph/rollback",
                                   {"target_revision": 2, "expected_revision": current})
        report_fut = pool.submit(request, "POST", "/reports",
                                 {"service": "Y", "seq": 9, "status": "fault"})
        rb, rp = rollback_fut.result(), report_fut.result()
    check("rollback alongside report: rollback committed", rb[0] == 200, str(rb))
    check("rollback alongside report: report accepted or unknown-service",
          rp[0] in (200, 404), str(rp))
    status, alerts = request("GET", "/alerts")
    down = set(alerts["down_services"])
    check("torn state impossible: Y state consistent with its report outcome",
          (rp[0] == 200) == ("Y" in down) or "Y" not in alerts["services"],
          f"{rp} {alerts}")


def main() -> int:
    print(f"Self-test against {BASE_URL}\n")
    try:
        urllib.request.urlopen(BASE_URL + "/health", timeout=5)
    except Exception as exc:  # noqa: BLE001
        print(f"server not reachable: {exc}")
        return 2

    test_graph_validation()
    test_report_semantics()
    test_suppression()
    test_graph_replace_preserves_state()
    test_concurrency()
    test_graph_rollback()
    test_rollback_concurrency()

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
