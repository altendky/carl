"""Native admission accounting preserves scope, censoring, and writer ownership."""

# Isolated ledgers and real controllers verify accounting and rollback boundaries.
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
from carl._tests.test_stage_storage import NOW, _definition, _enqueue
from carl.io import scheduler_activity as telemetry
from carl.io import scheduler_activity_native as native
from carl.io.sqlite import Database

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from apsw import Connection, SQLiteValue

pytestmark = pytest.mark.anyio
type Send = Callable[[object, Callable[[], object]], Awaitable[object]]


async def _seed(database: Database) -> None:
    await _enqueue(database, "work")
    await database.register_stage(_definition(resources=()), created_at_utc_ns=NOW)
    await _wait(database, "scope")
    await _wait(database, "other")


async def _wait(
    database: Database, scope: str, *, reason: str = "resource", start: int = NOW
) -> None:
    async with database._connections.writer() as connection:
        _ = await connection.execute(
            "INSERT INTO scheduler_waits VALUES(?, 'work', 'stage', ?, '[\"cpu\"]', 'admission', ?, ?, ?)",
            (scope, reason, start, start, start + 1000),
        )


async def _rows(database: Database, sql: str) -> list[tuple[SQLiteValue, ...]]:
    async with database._connections.reader() as connection:
        return [tuple(row) for row in await (await connection.execute(sql)).fetchall()]


async def _ledger(database: Database) -> tuple[list[tuple[SQLiteValue, ...]], ...]:
    return tuple(
        [
            await _rows(database, sql)
            for sql in (
                "SELECT * FROM scheduler_waits ORDER BY scope,work_id",
                "SELECT * FROM scheduler_executions ORDER BY stage_id,execution",
                "SELECT * FROM scheduler_rollups ORDER BY scope,minute_ns,metric,method,bucket",
                "SELECT * FROM scheduler_meta ORDER BY key",
            )
        ]
    )


@pytest.mark.parametrize("operation", ("claimed", "close_wait"))
async def test_admission_accounting_batches_all_statements_on_database_thread(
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
        await _seed(database)
        async with database._connections.writer() as connection:
            statements: list[str] = []
            threads: set[int] = set()

            def trace(event: dict[str, object]) -> None:
                statements.append(str(event["sql"]))
                threads.add(threading.get_native_id())

            trace_v2 = cast("Callable[..., Awaitable[None]]", connection.trace_v2)
            await trace_v2(apsw.SQLITE_TRACE_STMT, trace, id="native-claim")
            counting = True
            try:
                if operation == "claimed":
                    await telemetry.claimed(
                        connection,
                        stage="stage",
                        execution=1,
                        scope="scope",
                        work="work",
                        now=NOW + 10,
                    )
                else:
                    await telemetry.close_wait(connection, "scope", "work", NOW + 10, admitted=True)
                assert handoffs == 1
                assert len(statements) >= (12 if operation == "claimed" else 5)
                assert len(threads) == 1 and threading.get_native_id() not in threads
            finally:
                counting = False
                await trace_v2(0, None, id="native-claim")


async def test_claim_closes_other_scopes_as_censored_and_duplicate_admission_still_closes_waits(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        await _seed(database)
        await _wait(database, "fairness", reason="fairness")
        async with database.transaction(), database._connections.writer() as connection:
            await telemetry.claimed(
                connection, stage="stage", execution=1, scope="scope", work="work", now=NOW + 10
            )
        assert await _rows(database, "SELECT count(*) FROM scheduler_waits") == [(0,)]
        assert await _rows(
            database,
            "SELECT scope,count,total_ns,censored FROM scheduler_rollups WHERE metric='observed_resource_wait' ORDER BY scope",
        ) == [("other", 0, 0, 1), ("scope", 1, 10, 0)]
        assert await _rows(
            database, "SELECT count,total_ns FROM scheduler_rollups WHERE metric='queue_delay'"
        ) == [(1, 10)]
        await _wait(database, "scope", start=NOW + 20)
        async with database._connections.writer() as connection:
            await telemetry.claimed(
                connection, stage="stage", execution=1, scope="scope", work="work", now=NOW + 30
            )
        assert await _rows(database, "SELECT count(*) FROM scheduler_waits") == [(0,)]
        assert await _rows(
            database, "SELECT count FROM scheduler_rollups WHERE metric='admissions'"
        ) == [(1,)]
        assert await _rows(
            database, "SELECT count,total_ns FROM scheduler_rollups WHERE metric='queue_delay'"
        ) == [(1, 10)]
        assert await _rows(database, "SELECT started_ns FROM scheduler_executions") == [(NOW + 10,)]
        assert await _rows(
            database,
            "SELECT count,total_ns FROM scheduler_rollups WHERE metric='observed_resource_wait' AND scope='scope'",
        ) == [(2, 20)]


@pytest.mark.parametrize("case", ("expired", "clock_backwards", "not_admitted", "non_resource"))
async def test_close_wait_preserves_censoring_and_nonresource_behavior(
    tmp_path: Path, case: str
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        await _enqueue(database, "work")
        await _wait(database, "scope", reason="fairness" if case == "non_resource" else "resource")
        now = (
            NOW + 1001 if case == "expired" else NOW - 1 if case == "clock_backwards" else NOW + 10
        )
        async with database._connections.writer() as connection:
            await telemetry.close_wait(
                connection, "scope", "work", now, admitted=case != "not_admitted"
            )
            await telemetry.close_wait(connection, "absent", "work", now)
        assert await _rows(database, "SELECT count(*) FROM scheduler_waits") == [(0,)]
        expected = [] if case == "non_resource" else [(0, 0, 1)]
        assert (
            await _rows(database, "SELECT count,total_ns,censored FROM scheduler_rollups")
            == expected
        )


@pytest.mark.parametrize("finished", (False, True))
async def test_claim_sample_cap_prefers_finished_rows_then_marks_active_loss(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, finished: bool
) -> None:
    monkeypatch.setattr(telemetry, "SAMPLE_ROW_CAP", 1)
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        await _enqueue(database, "work")
        async with database._connections.writer() as connection:
            _ = await connection.executemany(
                "INSERT INTO scheduler_executions VALUES(?,1,'scope','work',?,?,?)",
                [
                    (
                        f"old-{i}",
                        NOW + i,
                        NOW + 5 if finished else None,
                        "completed" if finished else None,
                    )
                    for i in range(2)
                ],
            )
            await telemetry.claimed(
                connection, stage="new", execution=1, scope="scope", work="work", now=NOW + 10
            )
        assert await _rows(database, "SELECT stage_id FROM scheduler_executions") == (
            [("new",)] if finished else []
        )
        assert await _rows(
            database,
            "SELECT key,value FROM scheduler_meta WHERE key IN ('dropped_samples','active_loss_at') ORDER BY key",
        ) == [
            ("active_loss_at", 0 if finished else NOW + 10),
            ("dropped_samples", 0 if finished else 3),
        ]


async def test_native_claim_failure_rolls_back_waits_execution_and_rollups(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        await _seed(database)
        before = await _ledger(database)
        original = native.rollup
        calls = 0

        def fail(connection: Connection, *args: object, **kwargs: object) -> None:
            nonlocal calls
            cast("Callable[..., None]", original)(connection, *args, **kwargs)
            calls += 1
            if calls == 4:
                raise OSError("injected after claim queue accounting")

        monkeypatch.setattr(native, "rollup", fail)
        with pytest.raises(OSError, match="injected after claim"):
            async with database._connections.writer() as connection:
                await telemetry.claimed(
                    connection, stage="stage", execution=1, scope="scope", work="work", now=NOW + 10
                )
        assert calls == 4 and await _ledger(database) == before


async def test_cancelled_claim_callback_drains_before_writer_transfer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        await _seed(database)
        before = await _ledger(database)
        started, release, finished = threading.Event(), threading.Event(), threading.Event()
        contender_started, contender_entered = anyio.Event(), anyio.Event()
        scopes: list[anyio.CancelScope] = []
        original = native.claimed

        def block(connection: Connection, **kwargs: object) -> None:
            try:
                cast("Callable[..., None]", original)(connection, **kwargs)
                started.set()
                assert release.wait(2), "Test must release its bounded native callback"
            finally:
                finished.set()

        monkeypatch.setattr(native, "claimed", block)

        async def owner() -> None:
            with anyio.CancelScope() as scope:
                scopes.append(scope)
                async with database._connections.writer() as connection:
                    await telemetry.claimed(
                        connection,
                        stage="stage",
                        execution=1,
                        scope="scope",
                        work="work",
                        now=NOW + 10,
                    )

        async def contender() -> None:
            contender_started.set()
            async with database.transaction():
                assert finished.is_set()
                assert await _ledger(database) == before
                contender_entered.set()

        async with anyio.create_task_group() as tasks:
            try:
                _ = tasks.start_soon(owner)
                with anyio.fail_after(2):
                    while not started.is_set():
                        await anyio.sleep(0.001)
                scopes[0].cancel()
                _ = tasks.start_soon(contender)
                await contender_started.wait()
                await anyio.sleep(0.02)
                assert not contender_entered.is_set()
            finally:
                release.set()
            with anyio.fail_after(2):
                await contender_entered.wait()
