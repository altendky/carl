"""Native telemetry retains exact counters, retention and writer ownership."""

# Inspect private ledgers and the real SQLite controller boundary.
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
from carl._tests.test_stage_storage import NOW
from carl.io import scheduler_activity as telemetry
from carl.io import scheduler_activity_native as native
from carl.io.sqlite import Database

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from apsw import Connection, SQLiteValue

pytestmark = pytest.mark.anyio
type Send = Callable[[object, Callable[[], object]], Awaitable[object]]


async def _execution(database: Database) -> None:
    async with database._connections.writer() as connection:
        await connection.execute(
            "INSERT INTO scheduler_executions(stage_id,execution,scope,work_id,started_ns) "
            "VALUES('stage',1,'scope','work',?)",
            (NOW,),
        )


async def _ledger(database: Database) -> tuple[list[tuple[SQLiteValue, ...]], ...]:
    async with database._connections.reader() as connection:
        rows: list[list[tuple[SQLiteValue, ...]]] = []
        for sql in (
            "SELECT * FROM scheduler_executions ORDER BY stage_id,execution",
            "SELECT * FROM scheduler_rollups ORDER BY scope,minute_ns,metric,method,bucket",
            "SELECT * FROM scheduler_meta ORDER BY key",
        ):
            rows.append([tuple(row) for row in await (await connection.execute(sql)).fetchall()])
        return tuple(rows)


@pytest.mark.parametrize("operation", ("rollup", "finished"))
async def test_transition_uses_one_handoff_for_all_native_statements(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, operation: str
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
        await _execution(database)
        async with database._connections.writer() as connection:
            statements = 0
            threads: set[int] = set()

            def trace(_event: dict[str, object]) -> None:
                nonlocal statements
                statements += 1
                threads.add(threading.get_native_id())

            await connection.trace_v2(apsw.SQLITE_TRACE_STMT, trace, id="native-telemetry")
            counting = True
            try:
                if operation == "rollup":
                    await telemetry.rollup(connection, "scope", NOW + 100, "admissions")
                else:
                    await telemetry.finished(
                        connection,
                        stage="stage",
                        execution=1,
                        now=NOW + 100,
                        duration=77,
                        outcome="completed",
                    )
                assert handoffs == 1 and statements >= (3 if operation == "rollup" else 8)
                assert len(threads) == 1 and threading.get_native_id() not in threads
            finally:
                counting = False
                await connection.trace_v2(0, None, id="native-telemetry")


async def test_finished_is_idempotent_and_missing_samples_do_not_create_rollups(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        await _execution(database)
        async with database._connections.writer() as connection:
            await telemetry.finished(
                connection,
                stage="stage",
                execution=1,
                now=NOW + 100,
                duration=77,
                outcome="completed",
            )
        before = await _ledger(database)
        assert len(before[1]) == 2 and all(row[5] == 1 for row in before[1])
        async with database._connections.writer() as connection:
            for stage in ("stage", "missing"):
                await telemetry.finished(
                    connection,
                    stage=stage,
                    execution=1,
                    now=NOW + 200,
                    duration=150,
                    outcome="cancelled",
                )
        assert await _ledger(database) == before


async def test_wrappers_forward_current_bucket_minute_and_rollup_cap_policy(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(telemetry, "MINUTE_NS", 1000)
    monkeypatch.setattr(telemetry, "SCHEDULER_DURATION_BUCKETS_NS", (10, 20))
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        async with database._connections.writer() as connection:
            await telemetry.rollup(connection, "scope", 1250, "phase_runtime", duration=11)
            assert await (
                await connection.execute("SELECT minute_ns,bucket,total_ns FROM scheduler_rollups")
            ).fetchone() == (1000, 1, 11)
        monkeypatch.setattr(telemetry, "ROLLUP_ROW_CAP", 1)
        await _execution(database)
        async with database._connections.writer() as connection:
            await telemetry.finished(
                connection,
                stage="stage",
                execution=1,
                now=2250,
                duration=21,
                outcome="suspended",
            )
            # First rollup evicts both existing rows; the second remains.
            assert await (
                await connection.execute("SELECT metric,count FROM scheduler_rollups")
            ).fetchall() == [("stage_completed", 1)]
            assert await (
                await connection.execute(
                    "SELECT value FROM scheduler_meta WHERE key='retained_since'"
                )
            ).fetchone() == (3000,)


async def test_mid_transition_failure_rolls_back_execution_rollups_and_metadata(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        await _execution(database)
        before = await _ledger(database)
        original = native.started
        calls = 0

        def fail_second(connection: Connection, now: int) -> None:
            nonlocal calls
            original(connection, now)
            calls += 1
            if calls == 2:
                raise ValueError("injected after first rollup")

        monkeypatch.setattr(native, "started", fail_second)
        with pytest.raises(ValueError, match="injected"):
            async with database._connections.writer() as connection:
                await telemetry.finished(
                    connection,
                    stage="stage",
                    execution=1,
                    now=NOW + 100,
                    duration=77,
                    outcome="completed",
                )
        assert calls == 2 and await _ledger(database) == before


async def test_cancelled_transition_retains_writer_until_native_callback_drains(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        await _execution(database)
        before = await _ledger(database)
        started, release, finished = threading.Event(), threading.Event(), threading.Event()
        contender_started, contender_entered = anyio.Event(), anyio.Event()
        scopes: list[anyio.CancelScope] = []
        original_started, original_finished = native.started, native.finished

        def block(connection: Connection, now: int) -> None:
            started.set()
            assert release.wait(2), "Test must release its bounded native callback"
            original_started(connection, now)

        def tracked(connection: Connection, **kwargs: object) -> None:
            try:
                cast("Callable[..., None]", original_finished)(connection, **kwargs)
            finally:
                finished.set()

        monkeypatch.setattr(native, "started", block)
        monkeypatch.setattr(native, "finished", tracked)

        async def owner() -> None:
            with anyio.CancelScope() as scope:
                scopes.append(scope)
                async with database._connections.writer() as connection:
                    await telemetry.finished(
                        connection,
                        stage="stage",
                        execution=1,
                        now=NOW + 100,
                        duration=77,
                        outcome="completed",
                    )

        async def contender() -> None:
            contender_started.set()
            async with database._connections.writer():
                assert finished.is_set()
                assert await _ledger(database) == before
                contender_entered.set()

        async with anyio.create_task_group() as tasks:
            try:
                tasks.start_soon(owner)
                with anyio.fail_after(2):
                    while not started.is_set():
                        await anyio.sleep(0.001)
                scopes[0].cancel()
                tasks.start_soon(contender)
                await contender_started.wait()
                await anyio.sleep(0.02)
                assert not contender_entered.is_set()
            finally:
                release.set()
            with anyio.fail_after(2):
                await contender_entered.wait()
