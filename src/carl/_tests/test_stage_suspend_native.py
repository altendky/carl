"""Suspension batches its durable tail without weakening publication rollback."""

# Offline ledgers and controller boundaries verify publication and cleanup.
# pyright: reportPrivateUsage=false

from __future__ import annotations

import threading
from pathlib import Path
from typing import TYPE_CHECKING, cast

import anyio
import apsw
import apsw.aio
import pytest

from carl._tests.test_fair_discovery_native import _controller as _controller
from carl._tests.test_fair_discovery_native import anyio_backend as anyio_backend
from carl._tests.test_resident_storage import _claim as _resident_claim
from carl._tests.test_resident_storage import _resident, _stage
from carl._tests.test_stage_storage import NOW, _claim, _definition, _enqueue
from carl.core.models import NamedInput, NamedOutput, RecordDraft
from carl.core.stages import StageLease, StageWaitKind, WaitWork
from carl.io import stage_suspend
from carl.io.sqlite import Database

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from apsw import Connection, SQLiteValue

pytestmark = pytest.mark.anyio
type Send = Callable[[object, Callable[[], object]], Awaitable[object]]


async def _lease(database: Database, *, resident: bool = False) -> StageLease:
    await _enqueue(database, "work")
    if resident:
        _ = await _stage(database, network=True)
        owner = await _resident(database)
        assert owner is not None
        result = await _resident_claim(database, owner)
    else:
        await database.register_stage(_definition(), created_at_utc_ns=NOW)
        result = await _claim(database)
    assert result.lease is not None
    return result.lease


def _checkpoint() -> RecordDraft:
    return RecordDraft(
        identifier="checkpoint",
        kind=("test", "checkpoint"),
        schema_version=1,
        value={"step": "saved"},
    )


def _wait(lease: StageLease, *, same_stage: bool = False) -> WaitWork:
    continuation = (
        lease.definition
        if same_stage
        else _definition(
            identifier="next-stage",
            not_before=NOW + 100,
            inputs=(NamedInput(name=("checkpoint",), object_identifier="checkpoint"),),
        ).model_copy(
            update={"resident_session_identifier": lease.definition.resident_session_identifier}
        )
    )
    return WaitWork(
        continuation=continuation,
        wait_kind=StageWaitKind.TIME,
        result={"stage": "checkpoint_saved"},
    )


async def _rows(database: Database, sql: str) -> list[tuple[SQLiteValue, ...]]:
    async with database._connections.reader() as connection:
        cursor = await connection.execute(sql)
        return [tuple(row) for row in await cursor.fetchall()]


async def _snapshot(database: Database) -> dict[str, list[tuple[SQLiteValue, ...]]]:
    tables = (
        "work_items",
        "work_stages",
        "stage_attempts",
        "stage_events",
        "operations",
        "objects",
        "records",
        "operation_inputs",
        "operation_outputs",
        "network_activities",
        "network_activity_events",
        "resident_sessions",
        "resource_permits",
        "scheduler_executions",
        "scheduler_rollups",
    )
    return {table: await _rows(database, f"SELECT * FROM {table}") for table in tables}


async def test_public_suspension_tail_uses_one_controller_handoff_on_database_thread(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    counting = False
    handoffs = 0
    threads: list[int] = []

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
        lease = await _lease(database)
        checkpoint = database.publish_leased_operation_checkpoint
        suspend = stage_suspend.suspend

        async def published(**kwargs: object) -> None:
            nonlocal counting
            await cast("Callable[..., Awaitable[None]]", checkpoint)(**kwargs)
            counting = True

        def tail(connection: Connection, **kwargs: object) -> None:
            nonlocal counting
            threads.append(threading.get_native_id())
            try:
                cast("Callable[..., None]", suspend)(connection, **kwargs)
            finally:
                counting = False

        monkeypatch.setattr(database, "publish_leased_operation_checkpoint", published)
        monkeypatch.setattr(stage_suspend, "suspend", tail)
        await database.suspend_stage(
            lease, _wait(lease), now_utc_ns=NOW + 1, records=(_checkpoint(),)
        )
        assert handoffs == 1
        assert len(threads) == 1 and threads[0] != threading.get_native_id()
        assert await _rows(database, "SELECT state FROM work_stages WHERE id='next-stage'") == [
            ("pending",)
        ]


@pytest.mark.parametrize("same_stage", (False, True))
async def test_suspension_retains_resident_and_physical_permits_and_finishes_network(
    tmp_path: Path, same_stage: bool
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        lease = await _lease(database, resident=True)
        assert lease.network_admission is not None
        resident_before = await _rows(database, "SELECT state FROM resident_sessions")
        wait = _wait(lease, same_stage=same_stage)
        await database.suspend_stage(
            lease,
            wait,
            now_utc_ns=NOW + 1,
            records=(_checkpoint(),),
            outputs=(NamedOutput(name=("checkpoint",), object_identifier="checkpoint"),),
            phase_duration_ns=12,
        )
        assert await _rows(
            database, "SELECT state,attempt,lease_expires_at_utc_ns FROM work_items"
        ) == [("leased", 1, NOW + 1)]
        assert await _rows(database, "SELECT state,attempt FROM stage_attempts") == [("active", 1)]
        assert await _rows(database, "SELECT state FROM operations") == [("started",)]
        assert await _rows(database, "SELECT state FROM resident_sessions") == resident_before
        assert await _rows(database, "SELECT active_stage_token FROM resident_sessions") == [
            (None,)
        ]
        assert await _rows(database, "SELECT state FROM resource_permits ORDER BY token") == [
            ("held",),
            ("held",),
        ]
        assert await _rows(
            database,
            "SELECT state,admission_token,permit_expires_at_utc_ns,ended_at_utc_ns,result_json FROM network_activities",
        ) == [("completed", None, None, NOW + 1, '{"kind":"stage_suspended"}')]
        assert await _rows(
            database,
            "SELECT event_kind,recorded_at_utc_ns,data_json FROM network_activity_events WHERE event_kind='completed'",
        ) == [("completed", NOW + 1, '{"kind":"stage_suspended"}')]
        assert await _rows(database, "SELECT ended_ns,outcome FROM scheduler_executions") == [
            (NOW + 1, "suspended")
        ]
        assert await _rows(
            database,
            "SELECT count,total_ns FROM scheduler_rollups WHERE metric='phase_runtime' AND method='monotonic'",
        ) == [(1, 12)]
        stage_rows = await _rows(
            database,
            "SELECT id,state,eligible_at_utc_ns,wait_kind,wait_entered_at_utc_ns,token FROM work_stages ORDER BY id",
        )
        if same_stage:
            assert stage_rows == [("stage", "pending", NOW + 1, "time", NOW + 1, None)]
            assert await _rows(
                database, "SELECT count(*) FROM stage_events WHERE event_kind='registered'"
            ) == [(1,)]
        else:
            assert stage_rows == [
                ("next-stage", "pending", NOW + 100, "time", NOW + 1, None),
                ("stage", "completed", NOW + 100, None, None, None),
            ]
            assert await _rows(database, "SELECT * FROM stage_inputs") == [
                ("next-stage", '["checkpoint"]', "checkpoint")
            ]
            assert await _rows(
                database, "SELECT stage_id,event_kind FROM stage_events ORDER BY rowid DESC LIMIT 2"
            ) == [("stage", "suspended"), ("next-stage", "registered")]
        assert not await database.validate_stage(lease, now_utc_ns=NOW + 2)


@pytest.mark.parametrize("conflict", ("definition", "dependency"))
async def test_real_continuation_failure_rolls_back_checkpoint_and_transition(
    tmp_path: Path, conflict: str
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        lease = await _lease(database, resident=True)
        wait = _wait(lease)
        if conflict == "definition":
            await _enqueue(database, "other-work")
            await database.register_stage(
                _definition("other-work", identifier="next-stage"), created_at_utc_ns=NOW
            )
        else:
            wait = wait.model_copy(
                update={
                    "continuation": wait.continuation.model_copy(
                        update={
                            "dependency_work_identifiers": ("missing-work",),
                        }
                    ),
                }
            )
        before = await _snapshot(database)
        with pytest.raises(ValueError if conflict == "definition" else apsw.ConstraintError):
            await database.suspend_stage(
                lease,
                wait,
                now_utc_ns=NOW + 1,
                records=(_checkpoint(),),
                outputs=(NamedOutput(name=("checkpoint",), object_identifier="checkpoint"),),
            )
        assert await _snapshot(database) == before


async def test_late_native_failure_rolls_back_checkpoint_and_all_tail_mutations(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        lease = await _lease(database, resident=True)
        before = await _snapshot(database)
        suspend = stage_suspend.suspend

        def fail(connection: Connection, **kwargs: object) -> None:
            cast("Callable[..., None]", suspend)(connection, **kwargs)
            raise OSError("injected after suspension tail")

        monkeypatch.setattr(stage_suspend, "suspend", fail)
        with pytest.raises(OSError, match="injected after suspension tail"):
            await database.suspend_stage(
                lease,
                _wait(lease),
                now_utc_ns=NOW + 1,
                records=(_checkpoint(),),
                outputs=(NamedOutput(name=("checkpoint",), object_identifier="checkpoint"),),
            )
        assert await _snapshot(database) == before
        assert await database.validate_stage(lease, now_utc_ns=NOW + 2)


async def test_cancelled_native_tail_finishes_before_rollback_and_competing_writer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        lease = await _lease(database)
        before = await _snapshot(database)
        started, release, finished = threading.Event(), threading.Event(), threading.Event()
        contender_started, contender_entered = anyio.Event(), anyio.Event()
        scopes: list[anyio.CancelScope] = []
        suspend = stage_suspend.suspend

        def block(connection: Connection, **kwargs: object) -> None:
            try:
                cast("Callable[..., None]", suspend)(connection, **kwargs)
                started.set()
                assert release.wait(2), "Test must release its bounded native callback"
            finally:
                finished.set()

        monkeypatch.setattr(stage_suspend, "suspend", block)

        async def owner() -> None:
            with anyio.CancelScope() as scope:
                scopes.append(scope)
                await database.suspend_stage(
                    lease, _wait(lease), now_utc_ns=NOW + 1, records=(_checkpoint(),)
                )

        async def contender() -> None:
            contender_started.set()
            async with database.transaction():
                assert finished.is_set()
                assert await _snapshot(database) == before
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
