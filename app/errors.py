"""Domain errors mapped to HTTP responses in main.py."""
from __future__ import annotations


class GraphError(Exception):
    """Graph payload is structurally invalid (unknown reference, cycle, ...)."""

    status_code = 422
    code = "invalid_graph"


class ReportConflict(Exception):
    """Same seq with different content, or stale (lower) seq."""

    status_code = 409
    code = "conflict"


class UnknownService(Exception):
    """Report references a service that is not in the current graph."""

    status_code = 404
    code = "unknown_service"


class NoGraph(Exception):
    """No dependency graph has been committed yet."""

    status_code = 409
    code = "no_graph"


class RevisionConflict(Exception):
    """The caller's expected current revision is no longer current."""

    status_code = 409
    code = "revision_conflict"

    def __init__(self, message: str, current_revision: int, expected_revision: int):
        super().__init__(message)
        self.current_revision = current_revision
        self.expected_revision = expected_revision


class UnknownRevision(Exception):
    """A requested graph revision has no stored snapshot."""

    status_code = 404
    code = "unknown_revision"


class InvalidRollbackTarget(Exception):
    """The rollback target exists but cannot be rolled back to."""

    status_code = 409
    code = "invalid_rollback_target"


class SnapshotIntegrityError(Exception):
    """A stored snapshot is incomplete or internally inconsistent."""

    status_code = 500
    code = "snapshot_integrity_error"
