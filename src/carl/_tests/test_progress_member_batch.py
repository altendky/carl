"""Progress membership keeps native SQL while avoiding per-member handoffs."""

# Inspect real writer/controller boundaries and durable continuation state.
# pyright: reportPrivateUsage=false

from __future__ import annotations

import threading
from pathlib import Path
from typing import TYPE_CHECKING, cast

import apsw.aio
import pytest

from carl._tests.test_fair_discovery_native import _controller as _controller
from carl._tests.test_fair_discovery_native import anyio_backend as anyio_backend
from carl._tests.test_stage_storage import NOW, _claim, _definition, _enqueue
from carl._tests.test_work_progress_storage import _checkpoint
from carl.core.stages import StageWaitKind, WaitWork
from carl.core.work_progress import ProgressWait, WorkProgressWatch
from carl.io import work_progress
from carl.io.sqlite import Database

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

pytestmark = pytest.mark.anyio
type Send = Callable[[object, Callable[[], object]], Awaitable[object]]


@pytest.mark.parametrize("selected_count", (0, 1, 128))
async def test_member_batch_bounds_bridge_calls_and_retains_late_revision_wake(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, selected_count: int
) -> None:
    handoffs = 0
    counting = False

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
        children = tuple(f"child-{index:03}" for index in range(129))
        async with database.transaction():
            for identifier in ("parent", *children):
                await _enqueue(database, identifier)
        for work in ("parent", children[0]):
            await database.register_stage(
                _definition(work, identifier="stage-" + work, resources=()), created_at_utc_ns=NOW
            )
        child = await _claim(database, "stage-" + children[0], token="child")
        parent = await _claim(database, "stage-parent", token="parent")
        assert child.lease is not None and parent.lease is not None
        baseline = await database.work_progress_watermark()
        continuation = _definition("parent", identifier="waiting-parent", resources=())
        await database.suspend_stage(
            parent.lease,
            WaitWork(
                continuation=continuation,
                wait_kind=StageWaitKind.DEPENDENCY,
                result={"waiting": True},
                progress_wait=ProgressWait(
                    observed_through_revision=baseline,
                    watch=WorkProgressWatch(work_identifiers=children),
                ),
            ),
            now_utc_ns=NOW + 1,
        )
        # The progress source changes after preparation but before its member is
        # inserted. The bounded builder must retain that revision when it arms.
        await _checkpoint(database, child.lease, {"pages": 1})
        build = work_progress.build_identifier(parent.lease.token, continuation.identifier)
        async with database._connections.writer() as connection:
            member_statements = 0
            threads: set[int] = set()

            def trace(event: dict[str, object]) -> None:
                nonlocal member_statements
                if str(event["sql"]).startswith("INSERT OR IGNORE INTO progress_wait_members"):
                    member_statements += 1
                    threads.add(threading.get_native_id())

            await connection.trace_v2(apsw.SQLITE_TRACE_STMT, trace, id="progress-members")
            counting = True
            try:
                assert await work_progress.build_batch(
                    connection, build, selected_count, NOW + 20
                ) == (selected_count, 0)
                # Reads, revision aggregation and cursor/ticket update remain
                # bounded. Member count must not add one bridge call per row.
                assert handoffs <= 10
                assert member_statements == selected_count
                if selected_count:
                    assert len(threads) == 1 and threading.get_native_id() not in threads
            finally:
                counting = False
                await connection.trace_v2(0, None, id="progress-members")
            assert await (
                await connection.execute(
                    "SELECT count(*) FROM progress_wait_members WHERE build_id=?", (build,)
                )
            ).fetchone() == (selected_count,)
            assert await (
                await connection.execute(
                    "SELECT state,next_chunk,chunk_offset FROM progress_wait_builds WHERE id=?",
                    (build,),
                )
            ).fetchone() == ("building", selected_count // 128, selected_count % 128)
        assert (
            await _claim(database, continuation.identifier, token="before-arm", now=NOW + 21)
        ).wait_kind is StageWaitKind.DEPENDENCY
        woke = 0
        for _ in range(10):
            drained = await database.drain_progress_notifications(now_utc_ns=NOW + 22)
            woke += drained.woke
            if not drained.more:
                break
        else:
            raise AssertionError("The bounded progress backlog did not drain")
        assert woke == 1
        assert (await database.drain_progress_notifications(now_utc_ns=NOW + 23)).woke == 0
        resumed = await _claim(database, continuation.identifier, token="resumed", now=NOW + 24)
        assert resumed.lease is not None
        assert resumed.lease.work_lease.attempt == parent.lease.work_lease.attempt
        assert (
            resumed.lease.definition.operation_identifier
            == parent.lease.definition.operation_identifier
        )
