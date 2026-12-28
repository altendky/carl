"""Fence-only reads match the frozen checkpoint-loading ownership policy."""

# Synthetic transaction mutations and SQL traces intentionally inspect storage internals.
# pyright: reportPrivateUsage=false

from __future__ import annotations

import time
import tracemalloc
from collections.abc import Callable
from pathlib import Path
from typing import TYPE_CHECKING, cast

import pytest

from carl._tests.test_fair_discovery_native import _controller as _controller
from carl._tests.test_fair_discovery_native import anyio_backend as anyio_backend
from carl._tests.test_logical_execution_storage import _setup
from carl.core.executions import (
    ExecutionCancelled,
    ExecutionFenceError,
    ExecutionState,
    LogicalExecution,
    LogicalExecutionSnapshot,
)
from carl.core.json import decode_json, encode_json
from carl.io import logical_execution_storage as storage
from carl.io.sqlite import Database

if TYPE_CHECKING:
    from apsw import Connection

pytestmark = pytest.mark.anyio


def _legacy_active(
    connection: Connection, execution: LogicalExecution, *, allow_cancelled: bool = False
) -> LogicalExecutionSnapshot:
    """Frozen pre-optimization load()+_active(), independent of production helpers."""
    row = connection.execute(
        """SELECT e.work_item_id,e.operation_id,e.attempt,e.token,e.owner_identifier,
                  e.owner_epoch,e.revision,e.state,e.resume_json,e.cancel_requested,o.result_json
           FROM logical_executions e JOIN operations o ON o.id=e.operation_id
           WHERE e.work_item_id=?""",
        (execution.work_item_identifier,),
    ).fetchone()
    current = (
        None
        if row is None
        else LogicalExecutionSnapshot(
            execution=LogicalExecution(
                work_item_identifier=cast(str, row[0]),
                operation_identifier=cast(str, row[1]),
                attempt=cast(int, row[2]),
                token=cast(str, row[3]),
                owner_identifier=cast(str, row[4]),
                owner_epoch=cast(int, row[5]),
                revision=cast(int, row[6]),
            ),
            state=cast(ExecutionState, row[7]),
            resume_descriptor=None if row[8] is None else decode_json(cast(str, row[8])),
            cancel_requested=bool(row[9]),
            result=None if row[10] is None else decode_json(cast(str, row[10])),
        )
    )
    if current is None or current.execution != execution or current.state != "active":
        raise ExecutionFenceError("The logical execution or revision no longer owns publication")
    work = connection.execute(
        "SELECT state FROM work_items WHERE id=?", (execution.work_item_identifier,)
    ).fetchone()
    assert work is not None
    if (current.cancel_requested or work[0] == "cancelled") and not allow_cancelled:
        raise ExecutionCancelled("The logical execution was cancelled")
    if work[0] != "pending" and not (allow_cancelled and work[0] == "cancelled"):
        raise ExecutionFenceError("Logical work is no longer pending under this execution")
    binding = connection.execute(
        """SELECT 1 FROM work_operations b JOIN operations o ON o.id=b.operation_id
           WHERE b.operation_id=? AND b.work_item_id=? AND b.attempt=?
             AND b.lease_token=? AND b.worker_identifier=? AND o.state='started'""",
        (
            execution.operation_identifier,
            execution.work_item_identifier,
            execution.attempt,
            execution.token,
            execution.owner_identifier,
        ),
    ).fetchone()
    if binding is None:
        raise ExecutionFenceError("The logical operation binding no longer owns publication")
    return current


def _outcome(call: Callable[[], object]) -> tuple[type[Exception] | None, str]:
    try:
        _ = call()
    except Exception as error:
        return type(error), str(error)
    return None, ""


def _assert_frozen_outcome(
    connection: Connection,
    execution: LogicalExecution,
    legacy: tuple[type[Exception] | None, str],
    current: tuple[type[Exception] | None, str],
) -> None:
    # Only the ownership error gained diagnostics; keep all other outcomes exact.
    if legacy != (
        ExecutionFenceError,
        "The logical execution or revision no longer owns publication",
    ):
        assert current == legacy
        return
    assert current[0] is legacy[0]
    prefix, separator, detail = current[1].partition(": ")
    assert separator and prefix == legacy[1]
    row = connection.execute(
        """SELECT e.work_item_id,e.operation_id,e.owner_identifier,e.attempt,
                  e.owner_epoch,e.revision,e.state
           FROM logical_executions e JOIN operations o ON o.id=e.operation_id
           WHERE e.work_item_id=?""",
        (execution.work_item_identifier,),
    ).fetchone()
    assert decode_json(detail) == {
        "expected": {
            "work": execution.work_item_identifier,
            "operation": execution.operation_identifier,
            "owner": execution.owner_identifier,
            "attempt": execution.attempt,
            "epoch": execution.owner_epoch,
            "revision": execution.revision,
        },
        "current": None
        if row is None
        else dict(
            zip(
                ("work", "operation", "owner", "attempt", "epoch", "revision", "state"),
                row,
                strict=True,
            )
        ),
    }


@pytest.mark.parametrize(
    "field,value",
    (
        ("work_item_identifier", "missing"),
        ("operation_identifier", "other"),
        ("attempt", 2),
        ("token", "other"),
        ("owner_identifier", "other"),
        ("owner_epoch", 2),
        ("revision", 1),
    ),
)
async def test_every_execution_identity_field_retains_exact_fence(
    tmp_path: Path, field: str, value: str | int
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        _, original = await _setup(database)
        execution = original.model_copy(update={field: value})

        def compare(connection: Connection) -> None:
            legacy = _outcome(lambda: _legacy_active(connection, execution))
            current = _outcome(lambda: storage._active(connection, execution))
            _assert_frozen_outcome(connection, execution, legacy, current)
            assert current[0] is ExecutionFenceError

        await database._connections.run_read(compare)


@pytest.mark.parametrize("allow_cancelled", (False, True))
@pytest.mark.parametrize(
    "mutation",
    (
        "SELECT 1",
        "UPDATE logical_executions SET state='completed'",
        "UPDATE logical_executions SET cancel_requested=1",
        "UPDATE work_items SET state='cancelled'",
        "UPDATE work_items SET state='leased',lease_owner='legacy',lease_token='legacy',lease_expires_at_utc_ns=1",
        "UPDATE work_operations SET lease_token='other'",
        "UPDATE work_operations SET attempt=2",
        "UPDATE work_operations SET worker_identifier='other'",
        "UPDATE operations SET state='completed'",
        "DELETE FROM work_operations",
        "UPDATE logical_executions SET revision=1,cancel_requested=1",
        "UPDATE logical_executions SET cancel_requested=1; DELETE FROM work_operations",
        "UPDATE logical_executions SET owner_identifier=''",
    ),
)
async def test_state_cancellation_binding_and_failure_order_match_frozen_policy(
    tmp_path: Path, mutation: str, allow_cancelled: bool
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        _, execution = await _setup(database)

        def compare(connection: Connection) -> None:
            _ = connection.execute(mutation)
            legacy = _outcome(
                lambda: _legacy_active(connection, execution, allow_cancelled=allow_cancelled)
            )
            current = _outcome(
                lambda: storage._active(connection, execution, allow_cancelled=allow_cancelled)
            )
            _assert_frozen_outcome(connection, execution, legacy, current)

        await database._connections.run_write(compare)


async def test_large_checkpoint_payloads_are_not_selected_or_decoded_by_fencing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        _, execution = await _setup(database)
        payload = encode_json({"large": "x" * 1_048_576})

        def check(connection: Connection) -> None:
            _ = connection.execute("UPDATE operations SET result_json=?", (payload,))
            _ = connection.execute("UPDATE logical_executions SET resume_json=?", (payload,))
            statements: list[str] = []

            def trace(_cursor: object, statement: str, _bindings: object) -> bool:
                statements.append(statement)
                return True

            connection.set_exec_trace(trace)
            try:
                assert storage._active(connection, execution) is None
            finally:
                connection.set_exec_trace(None)
            assert len(statements) == 1
            assert all("resume_json" not in sql and "result_json" not in sql for sql in statements)

        def no_decode(_value: str) -> object:
            pytest.fail("Ownership fencing decoded an unused checkpoint payload")

        monkeypatch.setattr(storage, "decode_json", no_decode)
        await database._connections.run_write(check)


async def test_checkpoint_projection_reduces_measured_native_cpu_and_peak_allocations(
    tmp_path: Path, record_property: Callable[[str, object], None]
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        _, execution = await _setup(database)
        payload = encode_json({"large": "x" * 1_048_576})

        def measure(connection: Connection) -> tuple[tuple[int, int], tuple[int, int]]:
            _ = connection.execute("UPDATE operations SET result_json=?", (payload,))
            _ = connection.execute("UPDATE logical_executions SET resume_json=?", (payload,))
            _ = _legacy_active(connection, execution)
            storage._active(connection, execution)

            def sample(call: Callable[[], object]) -> tuple[int, int]:
                tracemalloc.start()
                try:
                    started = time.thread_time_ns()
                    for _ in range(8):
                        _ = call()
                    cpu = time.thread_time_ns() - started
                    return cpu, tracemalloc.get_traced_memory()[1]
                finally:
                    tracemalloc.stop()

            return (
                sample(lambda: _legacy_active(connection, execution)),
                sample(lambda: storage._active(connection, execution)),
            )

        old, new = await database._connections.run_write(measure)
        record_property("legacy_cpu_ns", old[0])
        record_property("fence_only_cpu_ns", new[0])
        record_property("legacy_peak_bytes", old[1])
        record_property("fence_only_peak_bytes", new[1])
        print(f"fence projection: legacy(cpu_ns,peak_bytes)={old}; optimized={new}")
        assert new[1] < old[1] // 10
        # This isolates the deliberately removed 2MiB decode in one native thread,
        # rather than comparing event-loop latency or disk cache behavior.
        assert new[0] < old[0]
