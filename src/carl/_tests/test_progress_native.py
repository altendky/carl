"""Bounded native progress batches retain writer ownership and rollback."""

# Inspect the real database/controller boundary and progress ledger.
# pyright: reportPrivateUsage=false

from __future__ import annotations

import threading
from pathlib import Path
from typing import TYPE_CHECKING, cast

import anyio
import apsw.aio
import pytest

from carl._tests.test_fair_discovery_native import _controller as _controller
from carl._tests.test_fair_discovery_native import anyio_backend as anyio_backend
from carl._tests.test_stage_storage import NOW, _enqueue
from carl._tests.test_work_progress_storage import _checkpoint, _setup_shared, _sleep
from carl.io import work_progress, work_progress_native
from carl.io.sqlite import Database

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from apsw import Connection

pytestmark = pytest.mark.anyio
type Send = Callable[[object, Callable[[], object]], Awaitable[object]]


async def _building_wait(database: Database) -> str:
    child, baseline = await _setup_shared(database, 1)
    children = ("child", *(f"child-{index:03}" for index in range(128)))
    async with database.transaction():
        for identifier in children[1:]:
            await _enqueue(database, identifier)
    waiting = await _sleep(database, "parent-00", baseline, group=False, children=children)
    await _checkpoint(database, child, {"pages": 1})
    return work_progress.build_identifier("token-parent-00", waiting)


async def _snapshot(database: Database, build: str) -> tuple[object, ...]:
    async with database._connections.reader() as connection:
        state = await (
            await connection.execute(
                "SELECT state,next_chunk,chunk_offset,max_revision,ticket,stage_id "
                "FROM progress_wait_builds WHERE id=?",
                (build,),
            )
        ).fetchone()
        members = await (
            await connection.execute(
                "SELECT child_work_id FROM progress_wait_members WHERE build_id=? "
                "ORDER BY child_work_id",
                (build,),
            )
        ).fetchall()
        clock = await (
            await connection.execute("SELECT ticket FROM progress_notification_clock")
        ).fetchone()
    assert state is not None and clock is not None
    return tuple(state), tuple(members), tuple(clock)


@pytest.mark.parametrize("phase", ("build", "drain"))
async def test_native_progress_batch_uses_one_handoff_with_real_sql(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, phase: str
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
        if phase == "build":
            identifier = await _building_wait(database)
        else:
            child, baseline = await _setup_shared(database, 1)
            await _sleep(database, "parent-00", baseline)
            await _checkpoint(database, child, {"pages": 1})
            identifier = "child"
        async with database._connections.writer() as connection:
            statements = 0
            member_statements = 0
            threads: set[int] = set()

            def trace(event: dict[str, object]) -> None:
                nonlocal statements, member_statements
                statements += 1
                member_statements += str(event["sql"]).startswith(
                    "INSERT OR IGNORE INTO progress_wait_members"
                )
                threads.add(threading.get_native_id())

            await connection.trace_v2(apsw.SQLITE_TRACE_STMT, trace, id="native-progress")
            counting = True
            try:
                result = (
                    await work_progress.build_batch(connection, identifier, 128, NOW + 20)
                    if phase == "build"
                    else await work_progress.drain_source(connection, identifier, 128, NOW + 20)
                )
                assert result == ((128, 0) if phase == "build" else (1, 1))
                assert handoffs == 1
                assert statements >= (133 if phase == "build" else 8)
                assert member_statements == (128 if phase == "build" else 0)
                assert len(threads) == 1 and threading.get_native_id() not in threads
            finally:
                counting = False
                await connection.trace_v2(0, None, id="native-progress")


async def test_native_batch_mid_callback_failure_rolls_back_members_and_ticket(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        build = await _building_wait(database)
        before = await _snapshot(database, build)
        original = work_progress_native.ticket

        def ticket(connection: Connection) -> int:
            original(connection)
            raise ValueError("injected after progress members and ticket mutations")

        monkeypatch.setattr(work_progress_native, "ticket", ticket)
        with pytest.raises(ValueError, match="injected after progress"):
            async with database._connections.writer() as connection:
                await work_progress.build_batch(connection, build, 128, NOW + 20)
        assert await _snapshot(database, build) == before


async def test_cancelled_native_batch_keeps_writer_until_mutations_are_rolled_back(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        build = await _building_wait(database)
        before = await _snapshot(database, build)
        original = work_progress_native.ticket
        started, release, finished = threading.Event(), threading.Event(), threading.Event()
        contender_started, contender_entered = anyio.Event(), anyio.Event()
        scopes: list[anyio.CancelScope] = []

        def ticket(connection: Connection) -> int:
            value = original(connection)
            started.set()
            try:
                assert release.wait(3), "Test must release its bounded native callback"
                return value
            finally:
                finished.set()

        monkeypatch.setattr(work_progress_native, "ticket", ticket)

        async def owner() -> None:
            with anyio.CancelScope() as scope:
                scopes.append(scope)
                async with database._connections.writer() as connection:
                    await work_progress.build_batch(connection, build, 128, NOW + 20)

        async def contender() -> None:
            contender_started.set()
            async with database._connections.writer():
                assert finished.is_set()
                assert await _snapshot(database, build) == before
                contender_entered.set()

        async with anyio.create_task_group() as tasks:
            try:
                tasks.start_soon(owner)
                with anyio.fail_after(3):
                    while not started.is_set():
                        await anyio.sleep(0.001)
                scopes[0].cancel()
                tasks.start_soon(contender)
                await contender_started.wait()
                await anyio.sleep(0.02)
                assert not contender_entered.is_set()
            finally:
                release.set()
            with anyio.fail_after(3):
                await contender_entered.wait()
