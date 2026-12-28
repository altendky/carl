"""Sparse logical waits survive recovery without idle scans or lost wakeups."""

# Real SQLite fixtures inspect derived headers and their atomic watch indexes.
# pyright: reportPrivateUsage=false

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Literal

import pytest

from carl._tests.test_fair_discovery_native import _controller as _controller
from carl._tests.test_fair_discovery_native import anyio_backend as anyio_backend
from carl._tests.test_fair_storage import _seed
from carl._tests.test_logical_execution_storage import _begin, _rows, _setup
from carl._tests.test_stage_storage import (
    CAPABILITY,
    DURATION,
    NOW,
    _claim,
    _definition,
    _enqueue,
    _release_resource,
)
from carl.core.executions import LogicalExecution
from carl.core.models import JsonValue
from carl.core.resources import ResourceRequest
from carl.core.stages import StageWaitKind, WaitWork
from carl.core.work_progress import ProgressWait, WorkProgressWatch
from carl.io.execution_owner import ExecutionOwnerLease
from carl.io.logical_execution_storage import LogicalExecutionStorage
from carl.io.sqlite import Database

if TYPE_CHECKING:
    from apsw import SQLiteValue

pytestmark = pytest.mark.anyio


def _resume(baseline: int, *children: str) -> dict[str, JsonValue]:
    return {
        "wait_kind": "dependency",
        "progress_wait": {
            "observed_through_revision": baseline,
            "watch": {"work_identifiers": list(children), "consumer_requester_kinds": []},
        },
    }


async def _park(
    database: Database,
    store: LogicalExecutionStorage,
    execution: LogicalExecution,
    *,
    child: str = "child",
) -> LogicalExecution:
    return await store.checkpoint(
        execution,
        command_identifier=f"wait-{execution.revision}",
        result={"checkpoint": execution.revision},
        resume_descriptor=_resume(await database.work_progress_watermark(), child),
        now_utc_ns=NOW,
    )


async def _header(database: Database) -> list[tuple[SQLiteValue, ...]]:
    return await _rows(
        database,
        "SELECT ready.active,wait.ready FROM fair_ready ready JOIN logical_waits wait USING(work_item_id) WHERE ready.work_item_id='work'",
    )


async def test_sleeping_header_refresh_and_owner_backfill_preserve_exact_group_counts(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        _ = await _seed(
            database, "work", root="parent-root", workspace="parent-workspace", register=False
        )
        await _enqueue(database, "child")
        store = LogicalExecutionStorage(database._connections)
        await store.activate_owner("owner", 1)
        execution = await _begin(store)
        await database.enable_fair_scheduling(database._scheduler_scope(None), NOW)
        resume = _resume(await database.work_progress_watermark(), "child")
        resume["stage"] = (
            _definition(resources=(ResourceRequest(name="http"),), not_before=NOW + 10)
            .model_copy(update={"operation_identifier": execution.operation_identifier})
            .model_dump(mode="json")
        )
        _ = await store.checkpoint(
            execution,
            command_identifier="http-wait",
            result={},
            resume_descriptor=resume,
            now_utc_ns=NOW,
        )

        async def counts(expected: int) -> None:
            assert await _header(database) == [(expected, expected)]
            for table in ("fair_workspace_service", "fair_root_service"):
                assert await _rows(
                    database,
                    f'SELECT sum(ready_count) FROM {table} WHERE workspace_key=\'["workspace","parent-workspace"]\'',
                ) == [(expected,)]
            assert await _rows(
                database,
                "SELECT lane,available_at_utc_ns,ready_since_utc_ns FROM fair_ready WHERE work_item_id='work'",
            ) == [("http", NOW + 10, NOW + 10)]

        await counts(0)
        async with database._connections.writer() as connection:
            _ = await connection.execute(
                "UPDATE work_items SET priority=42,result_json='{}' WHERE id='work'"
            )
        await counts(0)
        owner = (await _rows(database, "SELECT * FROM work_scheduling WHERE work_item_id='work'"))[
            0
        ]
        async with database._connections.writer() as connection:
            _ = await connection.execute("DELETE FROM fair_ready WHERE work_item_id='work'")
            _ = await connection.execute("DELETE FROM work_scheduling WHERE work_item_id='work'")
            _ = await connection.execute("INSERT INTO work_scheduling VALUES(?,?,?,?,?)", owner)
        await counts(0)
        async with database._connections.writer() as connection:
            _ = await connection.execute("UPDATE work_items SET result_json='{}' WHERE id='child'")
        await counts(1)


async def test_progress_before_checkpoint_is_not_lost_and_adoption_preserves_sleep(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        store, execution = await _setup(database)
        await _enqueue(database, "child")
        baseline = await database.work_progress_watermark()
        async with database._connections.writer() as connection:
            _ = await connection.execute("UPDATE work_items SET result_json='{}' WHERE id='child'")
        execution = await store.checkpoint(
            execution,
            command_identifier="racing-progress",
            result={},
            resume_descriptor=_resume(baseline, "child"),
            now_utc_ns=NOW,
        )
        assert await _header(database) == [(1, 1)]
        execution = await _park(database, store, execution)
        assert await _header(database) == [(0, 0)]
        # A generic work refresh must not make the unchanged wait discoverable.
        async with database._connections.writer() as connection:
            _ = await connection.execute("UPDATE work_items SET priority=9 WHERE id='work'")
        assert await _header(database) == [(0, 0)]
        await store.activate_owner("restarted-owner", 2)
        adopted = await _begin(
            store,
            owner_identifier="restarted-owner",
            owner_epoch=2,
            token="restarted-token",
            command_identifier="adopt",
        )
        assert adopted.attempt == execution.attempt
        assert adopted.operation_identifier == execution.operation_identifier
        assert await _header(database) == [(0, 0)]
        assert await _rows(database, "SELECT child_work_id FROM logical_wait_members") == [
            ("child",)
        ]
        async with database._connections.writer() as connection:
            _ = await connection.execute("UPDATE work_items SET result_json='[1]' WHERE id='child'")
        assert await _header(database) == [(1, 1)]


async def test_all_terminal_dependencies_wait_for_real_logical_child_settlement(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        store, execution = await _setup(database)
        await _enqueue(database, "first")
        await _enqueue(database, "logical-child")
        child = await _begin(
            store,
            work_item_identifier="logical-child",
            operation_identifier="child-operation",
            token="child-token",
            command_identifier="begin-child",
        )
        stage = _definition(dependencies=("first", "logical-child")).model_copy(
            update={"operation_identifier": execution.operation_identifier}
        )
        _ = await store.checkpoint(
            execution,
            command_identifier="initial-dependencies",
            result=None,
            resume_descriptor={
                "stage": stage.model_dump(mode="json"),
                "wait_kind": "dependency",
                "progress_wait": None,
            },
            now_utc_ns=NOW,
        )
        assert await _header(database) == [(0, 0)]
        async with database._connections.writer() as connection:
            _ = await connection.execute("UPDATE work_items SET state='completed' WHERE id='first'")
        assert await _header(database) == [(0, 0)]
        _ = await store.settle(
            child,
            command_identifier="child-finished",
            outcome="completed",
            result={},
            now_utc_ns=NOW,
        )
        assert await _header(database) == [(1, 1)]
        candidates = await database.logical_work_candidates(
            capabilities=(CAPABILITY,), eligible_identifiers=("work",), now_utc_ns=NOW
        )
        assert tuple(item[0].identifier for item in candidates) == ("work",)


async def test_watch_replacement_and_result_roll_back_together(tmp_path: Path) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        store, execution = await _setup(database)
        await _enqueue(database, "child")
        await _enqueue(database, "replacement")
        execution = await _park(database, store, execution)
        before = await store.load("work")
        with pytest.raises(RuntimeError, match="late publication failure"):
            async with database._connections.writer():
                _ = await _park(database, store, execution, child="replacement")
                raise RuntimeError("late publication failure")
        assert await store.load("work") == before
        assert await _header(database) == [(0, 0)]
        assert await _rows(database, "SELECT child_work_id FROM logical_wait_members") == [
            ("child",)
        ]
        async with database._connections.writer() as connection:
            _ = await connection.execute(
                "UPDATE work_items SET result_json='{}' WHERE id='replacement'"
            )
        assert await _header(database) == [(0, 0)]
        async with database._connections.writer() as connection:
            _ = await connection.execute("UPDATE work_items SET result_json='{}' WHERE id='child'")
        assert await _header(database) == [(1, 1)]


@pytest.mark.parametrize(
    "transition", ("checkpoint", "authorize", "completed", "retry", "failed", "cancelled")
)
async def test_nonwaiting_milestones_clear_watches_and_cancel_reaches_parked_head(
    tmp_path: Path,
    transition: Literal["checkpoint", "authorize", "completed", "retry", "failed", "cancelled"],
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        store, execution = await _setup(database)
        await _enqueue(database, "child")
        execution = await _park(database, store, execution)
        assert await _header(database) == [(0, 0)]
        if transition == "checkpoint":
            _ = await store.checkpoint(
                execution,
                command_identifier="continue",
                result={},
                resume_descriptor=None,
                now_utc_ns=NOW,
            )
        elif transition == "authorize":
            _ = await store.authorize_request(
                execution,
                command_identifier="authorize",
                request_identifier="paid-request",
                budget_identifier="page",
                resume_descriptor=None,
                now_utc_ns=NOW,
            )
        else:
            if transition == "cancelled":
                _ = await database.cancel_work(
                    "work", reason="stop", caller="test", requested_at_utc_ns=NOW
                )
                assert await _header(database) == [(1, 0)]
                page = await database.logical_work_candidates(
                    capabilities=(CAPABILITY,), eligible_identifiers=("work",), now_utc_ns=NOW
                )
                assert tuple(item[0].identifier for item in page) == ("work",)
            _ = await store.settle(
                execution,
                command_identifier="settle",
                outcome=transition,
                result={},
                now_utc_ns=NOW,
            )
        for table in ("logical_waits", "logical_wait_members", "logical_wait_groups"):
            assert await _rows(database, f"SELECT count(*) FROM {table}") == [(0,)]


async def test_physically_fenced_legacy_progress_wait_imports_sparse_header(tmp_path: Path) -> None:
    path = tmp_path / "carl.sqlite3"
    async with Database.managed(path, initialize=True) as database:
        await _enqueue(database, "work")
        await _enqueue(database, "child")
        await database.register_stage(_definition(), created_at_utc_ns=NOW)
        lease = (await _claim(database)).lease
        assert lease is not None
        await database.suspend_stage(
            lease,
            WaitWork(
                continuation=_definition(identifier="after-progress"),
                wait_kind=StageWaitKind.DEPENDENCY,
                result={"paid": "checkpoint"},
                progress_wait=ProgressWait(
                    observed_through_revision=await database.work_progress_watermark(),
                    watch=WorkProgressWatch(work_identifiers=("child",)),
                ),
            ),
            now_utc_ns=NOW + 1,
        )
        await _release_resource(database, lease)
        owner = ExecutionOwnerLease.acquire(path)
        try:
            store = LogicalExecutionStorage(database._connections)
            await store.activate_owner("importer", 1)
            assert await database.recover_legacy_execution(
                owner_identity=owner,
                owner_identifier="importer",
                owner_epoch=1,
                now_utc_ns=NOW + DURATION + 1,
            ) == ("work",)
            assert await _header(database) == [(0, 0)]
            snapshot = await store.load("work")
            assert snapshot is not None and snapshot.result == {"paid": "checkpoint"}
            async with database._connections.writer() as connection:
                _ = await connection.execute(
                    "UPDATE work_items SET result_json='{}' WHERE id='child'"
                )
            assert await _header(database) == [(1, 1)]
        finally:
            owner.close()
