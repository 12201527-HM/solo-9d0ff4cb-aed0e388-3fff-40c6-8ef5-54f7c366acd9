"""FastAPI application: dependency-alert API."""
from __future__ import annotations

from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from .database import close_connection, get_connection, init_db, write_tx
from .errors import (
    GraphError,
    InvalidRollbackTarget,
    NoGraph,
    ReportConflict,
    RevisionConflict,
    SnapshotIntegrityError,
    UnknownRevision,
    UnknownService,
)
from .graph_service import (
    archive_legacy_graph,
    classify_alerts,
    get_graph,
    get_snapshot,
    list_snapshots,
    replace_graph,
    rollback_graph,
)
from .report_service import submit_report
from .schemas import (
    AlertsResponse,
    GraphPayload,
    GraphResponse,
    ReplaceResponse,
    ReportPayload,
    ReportResponse,
    RollbackPayload,
    RollbackResponse,
    SnapshotListResponse,
    SnapshotResponse,
)


@asynccontextmanager
async def lifespan(_: FastAPI):
    init_db()
    try:
        archive_legacy_graph()
    finally:
        close_connection()
    yield


app = FastAPI(
    title="Dependency Alert API",
    version="1.1.0",
    description=(
        "Service dependency graph + fault/recovery reports with monotonic "
        "sequence numbers, upstream-root-cause alert suppression and "
        "revisioned, atomically archived graph rollback."
    ),
    lifespan=lifespan,
)


@app.middleware("http")
async def _db_session(request: Request, call_next):
    # One SQLite connection per request (thread-local); always released.
    get_connection()
    try:
        return await call_next(request)
    finally:
        close_connection()


@app.exception_handler(GraphError)
async def _graph_error(_: Request, exc: GraphError):
    return JSONResponse(
        status_code=exc.status_code,
        content={"error": exc.code, "detail": str(exc)},
    )


@app.exception_handler(ReportConflict)
async def _conflict(_: Request, exc: ReportConflict):
    return JSONResponse(
        status_code=exc.status_code,
        content={"error": exc.code, "detail": str(exc)},
    )


@app.exception_handler(UnknownService)
async def _unknown(_: Request, exc: UnknownService):
    return JSONResponse(
        status_code=exc.status_code,
        content={"error": exc.code, "detail": str(exc)},
    )


@app.exception_handler(NoGraph)
async def _no_graph(_: Request, exc: NoGraph):
    return JSONResponse(
        status_code=exc.status_code,
        content={"error": exc.code, "detail": str(exc)},
    )


@app.exception_handler(RevisionConflict)
async def _revision_conflict(_: Request, exc: RevisionConflict):
    return JSONResponse(
        status_code=exc.status_code,
        content={
            "error": exc.code,
            "detail": str(exc),
            "expected_revision": exc.expected_revision,
            "current_revision": exc.current_revision,
        },
    )


@app.exception_handler(UnknownRevision)
async def _unknown_revision(_: Request, exc: UnknownRevision):
    return JSONResponse(
        status_code=exc.status_code,
        content={"error": exc.code, "detail": str(exc)},
    )


@app.exception_handler(InvalidRollbackTarget)
async def _invalid_target(_: Request, exc: InvalidRollbackTarget):
    return JSONResponse(
        status_code=exc.status_code,
        content={"error": exc.code, "detail": str(exc)},
    )


@app.exception_handler(SnapshotIntegrityError)
async def _snapshot_integrity(_: Request, exc: SnapshotIntegrityError):
    return JSONResponse(
        status_code=exc.status_code,
        content={"error": exc.code, "detail": str(exc)},
    )


@app.post("/graph", response_model=ReplaceResponse, status_code=200)
def put_graph(payload: GraphPayload) -> ReplaceResponse:
    """Replace the **whole** dependency graph.

    Invalid payloads (cycles, unknown references, duplicate names/edges) are
    rejected and the previously committed graph is retained.  States of
    same-named services survive the replacement.
    """
    return ReplaceResponse(**replace_graph(payload))


@app.get("/graph", response_model=GraphResponse)
def read_graph() -> GraphResponse:
    """Return the currently committed graph."""
    return get_graph()


@app.post("/graph/rollback", response_model=RollbackResponse, status_code=200)
def rollback(payload: RollbackPayload) -> RollbackResponse:
    """Restore nodes/edges from a historical revision as a new revision.

    ``expected_revision`` must equal the currently committed revision,
    otherwise the request fails with ``409 revision_conflict`` (someone else
    swapped the graph meanwhile).  Fault states and per-service seq numbers
    are **not** restored: they keep their current values, and services that
    re-enter the graph follow the normal by-name state-preservation rule.
    """
    return RollbackResponse(**rollback_graph(payload))


@app.get("/graph/snapshots", response_model=SnapshotListResponse)
def read_snapshots() -> SnapshotListResponse:
    """List immutable archived graph revisions, newest first."""
    return SnapshotListResponse(**list_snapshots())


@app.get("/graph/snapshots/{revision}", response_model=SnapshotResponse)
def read_snapshot(revision: int) -> SnapshotResponse:
    """Return one archived graph revision (never changes once committed)."""
    return SnapshotResponse(**get_snapshot(revision))


@app.post("/reports", response_model=ReportResponse, status_code=200)
def post_report(payload: ReportPayload) -> ReportResponse:
    """Report a service fault or recovery with a per-service increasing seq."""
    return ReportResponse(**submit_report(payload))


@app.get("/alerts", response_model=AlertsResponse)
def read_alerts() -> AlertsResponse:
    """Return actionable faults, suppressed faults and their upstream root causes."""
    return AlertsResponse(**classify_alerts())


@app.post("/admin/reset", status_code=200)
def admin_reset() -> dict:
    """Clear all data (test/operations helper)."""
    with write_tx() as conn:
        conn.execute("DELETE FROM events")
        conn.execute("DELETE FROM service_state")
        conn.execute("DELETE FROM edges")
        conn.execute("DELETE FROM nodes")
        conn.execute("DELETE FROM graph_meta")
        conn.execute("DELETE FROM snapshot_edges")
        conn.execute("DELETE FROM snapshot_nodes")
        conn.execute("DELETE FROM graph_snapshots")
    return {"reset": True}


@app.get("/health")
def health() -> dict:
    return {"status": "ok"}
