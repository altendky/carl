"""Synchronous stage publication fences within the caller's existing snapshot."""

from __future__ import annotations

from enum import Enum
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from apsw import Connection

    from carl.core.stages import StageLease


def _integer(value: object) -> int:
    assert isinstance(value, int)
    return value


class LeaseFenceFailure(Enum):
    CANCELLED = "cancelled"
    MISSING = "missing"


def stage_execution_owned(connection: Connection, lease: StageLease) -> bool:
    return (
        connection.execute(
            """
        SELECT 1 FROM work_stages WHERE id = ? AND state = 'running'
          AND token = ? AND execution = ? AND worker_identifier = ?
          AND coordination_scope = ? AND definition_json = ?
        """,
            (
                lease.definition.identifier,
                lease.token,
                lease.execution,
                lease.work_lease.worker_identifier,
                lease.coordination_scope,
                lease.definition.model_dump_json(),
            ),
        ).fetchone()
        is not None
    )


def owned_execution(connection: Connection, lease: StageLease, now: int) -> bool:
    if not stage_execution_owned(connection, lease):
        return False
    row = connection.execute(
        "SELECT lease_expires_at_utc_ns FROM work_stages WHERE id = ?",
        (lease.definition.identifier,),
    ).fetchone()
    assert row is not None
    return _integer(row[0]) > now


def has_cancelled_work_dependencies(connection: Connection, work: str) -> bool:
    return (
        connection.execute(
            """
        WITH RECURSIVE descendants(id) AS (
            SELECT child_work_item_id FROM work_dependencies WHERE parent_work_item_id=?
            UNION
            SELECT dependency.child_work_item_id FROM work_dependencies AS dependency
            JOIN descendants ON dependency.parent_work_item_id=descendants.id
        ) SELECT 1 FROM descendants JOIN work_items AS work ON work.id=descendants.id
          WHERE work.state IN ('cancelled','cancelling') LIMIT 1
        """,
            (work,),
        ).fetchone()
        is not None
    )


def active_lease(
    connection: Connection, *, work: str, token: str, worker: str, now: int
) -> tuple[int, int] | LeaseFenceFailure:
    cancellation = connection.execute(
        "SELECT 1 FROM work_items WHERE id=? AND state='cancelling' AND lease_token=? AND lease_owner=?",
        (work, token, worker),
    ).fetchone()
    if cancellation is not None:
        return LeaseFenceFailure.CANCELLED
    row = connection.execute(
        """
        SELECT attempt, lease_expires_at_utc_ns
        FROM work_items
        WHERE id = ? AND state = 'leased' AND lease_token = ?
          AND lease_owner = ? AND lease_expires_at_utc_ns > ?
        """,
        (work, token, worker, now),
    ).fetchone()
    if row is None:
        return LeaseFenceFailure.MISSING
    if has_cancelled_work_dependencies(connection, work):
        return LeaseFenceFailure.CANCELLED
    return _integer(row[0]), _integer(row[1])


def bound_operation(
    connection: Connection, *, operation: str, work: str, attempt: int, token: str, worker: str
) -> bool:
    return (
        connection.execute(
            """
        SELECT 1 FROM work_operations
        WHERE operation_id = ? AND work_item_id = ? AND attempt = ?
          AND lease_token = ? AND worker_identifier = ?
        """,
            (operation, work, attempt, token, worker),
        ).fetchone()
        is not None
    )


def work_operation(connection: Connection, lease: StageLease, now: int) -> bool:
    active = active_lease(
        connection,
        work=lease.definition.work_item_identifier,
        token=lease.token,
        worker=lease.work_lease.worker_identifier,
        now=now,
    )
    if isinstance(active, LeaseFenceFailure):
        return False
    attempt, _ = active
    if attempt != lease.work_lease.attempt:
        return False
    if not bound_operation(
        connection,
        operation=lease.definition.operation_identifier,
        work=lease.definition.work_item_identifier,
        attempt=attempt,
        token=lease.token,
        worker=lease.work_lease.worker_identifier,
    ):
        return False
    return (
        connection.execute(
            "SELECT 1 FROM operations WHERE id = ? AND state = 'started'",
            (lease.definition.operation_identifier,),
        ).fetchone()
        is not None
    )


def publication_fences(connection: Connection, lease: StageLease, now: int) -> bool:
    """Check ordinary stages in one handoff, before the public permit validator."""
    return owned_execution(connection, lease, now) and work_operation(connection, lease, now)
