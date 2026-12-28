"""Sparse ordinary continuations preserve the frozen wait-projection policy."""

# Native SQL oracles compare every durable table after success and partial failure.
# pyright: reportPrivateUsage=false

from __future__ import annotations

import hashlib
import itertools
import time
from collections.abc import Awaitable, Callable
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, cast

import apsw
import apsw.aio
import pytest

from carl._tests.test_fair_discovery_native import _controller as _controller
from carl._tests.test_fair_discovery_native import anyio_backend as anyio_backend
from carl._tests.test_logical_execution_storage import _setup
from carl._tests.test_stage_storage import _enqueue
from carl.core.json import encode_json
from carl.io import logical_waits
from carl.io.sqlite import Database

if TYPE_CHECKING:
    from carl.core.models import JsonValue

pytestmark = pytest.mark.anyio
type Snapshot = dict[str, tuple[tuple[apsw.SQLiteValue, ...], ...]]
type Send = Callable[[object, Callable[[], object]], Awaitable[object]]

_LEGACY_READY = """NOT EXISTS(
    SELECT 1 FROM logical_wait_members member
    LEFT JOIN work_items child ON child.id=member.child_work_id
    WHERE member.work_item_id=logical_waits.work_item_id AND member.role='terminal'
      AND (child.state IS NULL OR child.state NOT IN ('completed','terminal_failure','cancelled')))
AND (baseline IS NULL
    OR EXISTS(SELECT 1 FROM logical_wait_members member
        JOIN work_progress_revisions revision ON revision.work_id=member.child_work_id
        WHERE member.work_item_id=logical_waits.work_item_id AND member.role='progress'
          AND revision.revision>logical_waits.baseline)
    OR EXISTS(SELECT 1 FROM logical_wait_groups watched
        JOIN consumer_group_progress progress ON progress.parent_work_id=watched.work_item_id
          AND progress.kind_json=watched.kind_json
        WHERE watched.work_item_id=logical_waits.work_item_id AND progress.revision>logical_waits.baseline)
    OR EXISTS(SELECT 1 FROM logical_wait_groups watched
        JOIN work_consumer_edges edge ON edge.parent_work_id=watched.work_item_id AND edge.kind_json=watched.kind_json
        JOIN work_progress_revisions revision ON revision.work_id=edge.child_work_id
        WHERE watched.work_item_id=logical_waits.work_item_id AND revision.revision>logical_waits.baseline))"""


def _legacy_project(connection: apsw.Connection, work: str, resume_json: str) -> None:
    """Independent frozen six-statement implementation before sparse classification."""
    _ = connection.execute("DELETE FROM logical_waits WHERE work_item_id=?", (work,))
    _ = connection.execute(
        """INSERT INTO logical_waits(work_item_id,baseline)
        SELECT ?,CASE WHEN json_extract(?,'$.wait_kind')='dependency'
            AND json_type(?,'$.progress_wait')='object'
            THEN json_extract(?,'$.progress_wait.observed_through_revision') END
        WHERE EXISTS(SELECT 1 FROM json_each(?,'$.stage.dependency_work_identifiers'))
          OR (json_extract(?,'$.wait_kind')='dependency' AND json_type(?,'$.progress_wait')='object')""",
        (work, resume_json, resume_json, resume_json, resume_json, resume_json, resume_json),
    )
    _ = connection.execute(
        """INSERT OR IGNORE INTO logical_wait_members
        SELECT ?,value,'terminal' FROM json_each(?,'$.stage.dependency_work_identifiers')
        WHERE EXISTS(SELECT 1 FROM logical_waits WHERE work_item_id=?)
        UNION SELECT ?,value,'progress' FROM json_each(?,'$.progress_wait.watch.work_identifiers')
        WHERE EXISTS(SELECT 1 FROM logical_waits WHERE work_item_id=? AND baseline IS NOT NULL)""",
        (work, resume_json, work, work, resume_json, work),
    )
    _ = connection.execute(
        """INSERT OR IGNORE INTO logical_wait_groups
        SELECT ?,value FROM json_each(?,'$.progress_wait.watch.consumer_requester_kinds')
        WHERE EXISTS(SELECT 1 FROM logical_waits WHERE work_item_id=? AND baseline IS NOT NULL)""",
        (work, resume_json, work),
    )
    _ = connection.execute(
        f"UPDATE logical_waits SET ready=1 WHERE work_item_id=? AND {_LEGACY_READY}", (work,)
    )
    _ = connection.execute(
        """UPDATE fair_ready SET active=CASE WHEN EXISTS(
            SELECT 1 FROM logical_waits WHERE work_item_id=? AND ready=0)
            AND NOT EXISTS(SELECT 1 FROM logical_executions WHERE work_item_id=? AND cancel_requested=1)
            THEN 0 ELSE 1 END WHERE work_item_id=?""",
        (work, work, work),
    )


def _snapshot(connection: apsw.Connection) -> Snapshot:
    tables = connection.execute(
        "SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name"
    ).fetchall()
    return {
        cast(str, row[0]): tuple(
            sorted(connection.execute(f'SELECT * FROM "{row[0]}"').fetchall(), key=repr)
        )
        for row in tables
    }


def _observe(
    connection: apsw.Connection, call: Callable[[], None]
) -> tuple[tuple[type[Exception] | None, str], Snapshot]:
    _ = connection.execute("SAVEPOINT frozen_wait_oracle")
    try:
        error: tuple[type[Exception] | None, str] = None, ""
        try:
            call()
        except Exception as caught:
            error = type(caught), str(caught)
        return error, _snapshot(connection)
    finally:
        _ = connection.execute("ROLLBACK TO frozen_wait_oracle; RELEASE frozen_wait_oracle")


def _descriptors() -> tuple[str, ...]:
    values: tuple[JsonValue, ...] = (
        None,
        True,
        False,
        7,
        "scalar",
        [],
        {},
        {"stage": "wrong-shape"},
        {"stage": {"dependency_work_identifiers": []}},
        {"stage": {"dependency_work_identifiers": None}},
        {"stage": {"dependency_work_identifiers": False}},
        {"stage": {"dependency_work_identifiers": 0}},
        {"stage": {"dependency_work_identifiers": "child"}},
        {"stage": {"dependency_work_identifiers": {"key": "child"}}},
        {"stage": {"dependency_work_identifiers": [None]}},
        {"stage": {"dependency_work_identifiers": ["child", "missing"]}},
        {"wait_kind": "dependency", "progress_wait": None},
        {"wait_kind": "dependency", "progress_wait": []},
        {"wait_kind": "dependency", "progress_wait": {}},
        {"wait_kind": "other", "progress_wait": {"watch": {"work_identifiers": None}}},
        {
            "wait_kind": "dependency",
            "progress_wait": {"observed_through_revision": None},
        },
        {
            "wait_kind": "dependency",
            "progress_wait": {"observed_through_revision": "invalid-integer"},
        },
        {
            "wait_kind": "dependency",
            "progress_wait": {
                "observed_through_revision": 0,
                "watch": {
                    "work_identifiers": ["child"],
                    "consumer_requester_kinds": [["test", "child"]],
                },
            },
        },
        {
            "wait_kind": "dependency",
            "progress_wait": {
                "observed_through_revision": 0,
                "watch": {"work_identifiers": None, "consumer_requester_kinds": ["bad-json"]},
            },
        },
    )
    return (*map(encode_json, values), "{", "not-json", "null trailing")


async def test_sparse_project_matches_frozen_table_states_and_failure_order(
    tmp_path: Path,
) -> None:
    assert hashlib.sha256(logical_waits.SCHEMA.encode()).hexdigest() == (
        "c3c6fe1562919b429f737b6b75ba8f3de256952e8592dacbc19549cd916fee17"
    )
    assert logical_waits._READY == _LEGACY_READY
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        _ = await _setup(database)
        await _enqueue(database, "child")

        def compare(connection: apsw.Connection) -> None:
            for stale, cancelled in itertools.product((False, True), repeat=2):
                _ = connection.execute("DELETE FROM logical_waits WHERE work_item_id='work'")
                if stale:
                    _legacy_project(
                        connection,
                        "work",
                        '{"stage":{"dependency_work_identifiers":["child"]}}',
                    )
                _ = connection.execute(
                    "UPDATE logical_executions SET cancel_requested=? WHERE work_item_id='work'",
                    (int(cancelled),),
                )
                for descriptor in _descriptors():
                    legacy = _observe(
                        connection, partial(_legacy_project, connection, "work", descriptor)
                    )
                    current = _observe(
                        connection, partial(logical_waits.project, connection, "work", descriptor)
                    )
                    assert current == legacy, (stale, cancelled, descriptor)

        await database._connections.run_write(compare)


async def test_sparse_projection_native_statement_and_vm_cost(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    record_property: Callable[[str, object], None],
) -> None:
    """Controlled ordinary-path microbenchmark; no event-loop or provider timing."""
    counting = False
    handoffs = 0

    def wrap(original: Send) -> Send:
        async def send(controller: object, call: Callable[[], object]) -> object:
            nonlocal handoffs
            if counting:
                handoffs += 1
            return await original(controller, call)

        return send

    for controller in (apsw.aio.AnyIO, apsw.aio.Trio, apsw.aio.AsyncIO):
        monkeypatch.setattr(controller, "send", wrap(cast("Send", cast(object, controller.send))))
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        _ = await _setup(database)
        descriptor = (
            '{"stage":{"dependency_work_identifiers":[]},"wait_kind":null,"progress_wait":null}'
        )

        def measure(
            connection: apsw.Connection, project: Callable[[apsw.Connection, str, str], None]
        ) -> tuple[int, int, int, str]:
            statements = 0
            steps = 0

            def profile(event: dict[str, object]) -> None:
                nonlocal statements, steps
                statements += 1
                status = cast("dict[str, int]", event["stmt_status"])
                steps += status["SQLITE_STMTSTATUS_VM_STEP"]

            connection.trace_v2(apsw.SQLITE_TRACE_PROFILE, profile, id="sparse-wait-cost")
            try:
                for _ in range(1000):
                    project(connection, "work", descriptor)
            finally:
                connection.trace_v2(0, None, id="sparse-wait-cost")
            # Time a separate uninstrumented pass: tracing overhead differs
            # with statement count and must not inflate the CPU improvement.
            started = time.thread_time_ns()
            for _ in range(1000):
                project(connection, "work", descriptor)
            cpu_ns = time.thread_time_ns() - started
            snapshot = hashlib.sha256(repr(_snapshot(connection)).encode()).hexdigest()
            return statements, steps, cpu_ns, snapshot

        result = {}
        for name, project in (("old", _legacy_project), ("new", logical_waits.project)):
            handoffs = 0
            counting = True
            try:
                result[name] = await database._connections.run_write(measure, project)
            finally:
                counting = False
            assert handoffs == 2
            record_property(f"{name}_controller_calls", handoffs)
        old, new = result["old"], result["new"]
        assert old[0] == 6000 and new[0] == 3000
        assert new[1] < old[1]
        assert old[3] == new[3]
        for name, row in result.items():
            record_property(f"{name}_statements", row[0])
            record_property(f"{name}_vm_steps", row[1])
            record_property(f"{name}_native_cpu_ns", row[2])
        print(f"sparse wait projection (statements,VM,nativeCPU,ledger): {result}")
