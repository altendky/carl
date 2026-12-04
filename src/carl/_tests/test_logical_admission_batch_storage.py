"""Bounded admission batches preserve durable claims, receipts, and cancellation."""

# Isolated real SQLite transactions prove receipt and physical writer boundaries.
# pyright: reportPrivateUsage=false

from __future__ import annotations

import hashlib
import json
import threading
from collections.abc import Awaitable, Callable
from contextlib import closing
from dataclasses import FrozenInstanceError
from pathlib import Path
from typing import TYPE_CHECKING, cast

import anyio
import apsw
import apsw.aio
import pytest

from carl._tests.test_fair_discovery_native import _controller as _controller
from carl._tests.test_fair_discovery_native import anyio_backend as anyio_backend
from carl._tests.test_stage_storage import COMPONENT, NOW, _enqueue
from carl._tests.test_worker import _provenance
from carl.core.executions import ExecutionFenceError
from carl.core.json import encode_json
from carl.io import db
from carl.io import logical_execution_storage as storage
from carl.io.sqlite import Database

if TYPE_CHECKING:
    from carl.core.models import JsonValue

pytestmark = pytest.mark.anyio
type Send = Callable[[object, Callable[[], object]], Awaitable[object]]


def _prepare(
    store: storage.LogicalExecutionStorage,
    index: int,
    *,
    invocation: dict[str, JsonValue] | None = None,
    operation: str | None = None,
    owner: str = "owner",
    epoch: int = 1,
    suffix: str = "",
) -> storage.PreparedBeginAttempt:
    return store.prepare_begin_attempt(
        work_item_identifier=f"work-{index}",
        operation_identifier=operation or f"operation-{index}",
        token=f"token-{index}{suffix}",
        owner_identifier=owner,
        owner_epoch=epoch,
        command_identifier=f"begin-{index}{suffix}",
        component=COMPONENT,
        provenance=_provenance(),
        now_utc_ns=NOW,
        invocation=invocation,
    )


async def _setup(
    database: Database, count: int = 8
) -> tuple[storage.LogicalExecutionStorage, tuple[storage.PreparedBeginAttempt, ...]]:
    store = storage.LogicalExecutionStorage(database._connections)
    await store.initialize()
    await store.activate_owner("owner", 1)
    for index in range(count):
        await _enqueue(database, f"work-{index}")
    return store, tuple(_prepare(store, index) for index in range(count))


def _claims(connection: apsw.Connection) -> tuple[int, int, int]:
    values: list[int] = []
    for statement in (
        "SELECT count(*) FROM logical_executions",
        "SELECT count(*) FROM logical_execution_commands",
        "SELECT count(*) FROM work_events WHERE event_kind='claimed'",
    ):
        row = connection.execute(statement).fetchone()
        assert row is not None and isinstance(row[0], int)
        values.append(row[0])
    return values[0], values[1], values[2]


async def test_eight_admissions_use_one_writer_and_two_controller_calls_then_replay(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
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
        store, prepared = await _setup(database)
        counting = True
        try:
            admitted = await store.begin_attempt_batch(prepared)
        finally:
            counting = False
        assert handoffs == 2
        assert tuple(row.execution.work_item_identifier for row in admitted) == tuple(
            attempt.work for attempt in prepared
        )
        assert all(
            row.outage_attempts == () and row.retry_budget_start_attempt == 0 for row in admitted
        )
        assert await database._connections.run_read(_claims) == (8, 8, 8)
        assert await store.begin_attempt_batch(prepared) == admitted
        assert await database._connections.run_read(_claims) == (8, 8, 8)


async def test_batch_acknowledges_all_claims_only_after_commit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    started, release = threading.Event(), threading.Event()
    acknowledged = anyio.Event()
    finish = db._finish_write
    path = tmp_path / "carl.sqlite3"
    async with Database.managed(path, initialize=True) as database:
        store, prepared = await _setup(database)

        def delayed_finish(
            connection: apsw.Connection, state: db._WriteState, error: BaseException | None
        ) -> None:
            started.set()
            assert release.wait(3)
            finish(connection, state, error)

        monkeypatch.setattr(db, "_finish_write", delayed_finish)

        async def admit() -> None:
            assert len(await store.begin_attempt_batch(prepared)) == 8
            acknowledged.set()

        async with anyio.create_task_group() as tasks:
            try:
                tasks.start_soon(admit)
                with anyio.fail_after(2):
                    while not started.is_set():
                        await anyio.sleep(0.001)
                with closing(
                    apsw.Connection(str(path), flags=apsw.SQLITE_OPEN_READONLY)
                ) as observer:
                    assert _claims(observer) == (0, 0, 0)
                assert not acknowledged.is_set()
            finally:
                release.set()
        assert acknowledged.is_set()
        assert await database._connections.run_read(_claims) == (8, 8, 8)


async def test_middle_fence_rolls_back_whole_batch_and_exact_serial_fallback(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        store, prepared = await _setup(database)
        async with database._connections.writer() as connection:
            _ = await connection.execute(
                "UPDATE work_items SET state='cancelled' WHERE id='work-3'"
            )
        with pytest.raises(ExecutionFenceError, match="eligible pending"):
            await store.begin_attempt_batch(prepared)
        assert await database._connections.run_read(_claims) == (0, 0, 0)
        for attempt in prepared[:3]:
            assert (await store.begin_attempt_batch((attempt,)))[0].execution.attempt == 1
        with pytest.raises(ExecutionFenceError, match="eligible pending"):
            await store.begin_attempt_batch((prepared[3],))
        assert await database._connections.run_read(_claims) == (3, 3, 3)


async def test_unexpected_sql_failure_propagates_and_rolls_back_prefix(tmp_path: Path) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        store, prepared = await _setup(database)
        collision = _prepare(store, 1, operation=prepared[0].operation)
        with pytest.raises(apsw.ConstraintError):
            await store.begin_attempt_batch((prepared[0], collision))
        assert await database._connections.run_read(_claims) == (0, 0, 0)
        assert not database._connections._closed


async def test_batch_retains_epoch_fences_and_checkpointed_takeover(tmp_path: Path) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        store, prepared = await _setup(database, count=2)
        original = await store.begin_attempt_batch(prepared)
        checkpointed = await store.checkpoint(
            original[0].execution,
            command_identifier="checkpoint",
            result={"saved": "evidence"},
            resume_descriptor={"next": "resume"},
            now_utc_ns=NOW,
        )
        await store.activate_owner("next-owner", 2)
        with pytest.raises(ExecutionFenceError, match="epoch"):
            await store.begin_attempt_batch(prepared)
        takeover = tuple(
            _prepare(store, index, owner="next-owner", epoch=2, suffix="-adopt")
            for index in range(2)
        )
        adopted = await store.begin_attempt_batch(takeover)
        assert tuple(row.execution.attempt for row in adopted) == (1, 1)
        assert tuple(row.execution.revision for row in adopted) == (
            checkpointed.revision + 1,
            original[1].execution.revision + 1,
        )
        snapshot = await store.load("work-0")
        assert snapshot is not None and snapshot.execution == adopted[0].execution
        assert snapshot.result == {"saved": "evidence"}
        assert snapshot.resume_descriptor == {"next": "resume"}


async def test_cancelled_batch_drains_and_rolls_back_before_writer_transfer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    started, release, finished = threading.Event(), threading.Event(), threading.Event()
    entered = anyio.Event()
    scopes: list[anyio.CancelScope] = []
    begin = storage._begin_prepared
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        store, prepared = await _setup(database)

        def blocked_begin(
            connection: apsw.Connection, attempt: storage.PreparedBeginAttempt
        ) -> storage.LogicalExecution:
            result = begin(connection, attempt)
            if attempt.work == "work-3":
                try:
                    started.set()
                    assert release.wait(3)
                finally:
                    finished.set()
            return result

        monkeypatch.setattr(storage, "_begin_prepared", blocked_begin)

        async def owner() -> None:
            with anyio.CancelScope() as scope:
                scopes.append(scope)
                _ = await store.begin_attempt_batch(prepared)
                pytest.fail("Cancelled batch acknowledged claims")

        async def contender() -> None:
            async with database._connections.writer() as connection:
                assert finished.is_set()
                assert await connection.async_run(
                    _claims, cast("apsw.Connection", cast(object, connection))
                ) == (0, 0, 0)
                entered.set()

        async with anyio.create_task_group() as tasks:
            try:
                tasks.start_soon(owner)
                with anyio.fail_after(2):
                    while not started.is_set():
                        await anyio.sleep(0.001)
                scopes[0].cancel()
                tasks.start_soon(contender)
                await anyio.sleep(0.02)
                assert not entered.is_set()
            finally:
                release.set()
        assert entered.is_set() and not database._connections._closed


async def test_preparation_detaches_json_and_preserves_original_command_fingerprint(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        store, _ = await _setup(database, count=1)
        invocation: dict[str, JsonValue] = {"mutable": {"original": True}}
        prepared = _prepare(store, 0, invocation=invocation)
        intent = {
            "kind": "begin",
            "work": "work-0",
            "operation": "operation-0",
            "token": "token-0",
            "owner": "owner",
            "epoch": 1,
            "component": list(COMPONENT.identifier.parts),
            "schema": COMPONENT.output_schema_version,
            "provenance": _provenance().as_json(),
            "invocation": invocation,
        }
        expected = hashlib.sha256(
            json.dumps(intent, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
        ).hexdigest()
        assert prepared.fingerprint == expected
        invocation["mutable"] = "changed"
        assert json.loads(prepared.invocation_json) == {"mutable": {"original": True}}
        with pytest.raises(FrozenInstanceError):
            prepared.__setattr__("now", NOW + 1)
        admitted = (await store.begin_attempt_batch((prepared,)))[0]
        assert (await database.operation(admitted.execution.operation_identifier))[
            "invocation"
        ] == {"mutable": {"original": True}}


async def test_retry_metadata_is_read_after_begin_without_charging_request_budgets(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        store, prepared = await _setup(database, count=1)
        async with database._connections.writer() as connection:
            for index, value in enumerate(
                (
                    {"attempt": 1},
                    {"attempt": 3, "reason": {"kind": "connectivity_outage"}},
                    {"attempt": "bad", "reason": {"kind": "connectivity_outage"}},
                    {"attempt": 5, "retry_budget_start_attempt": 4},
                    {"attempt": 2, "retry_budget_start_attempt": 2},
                )
            ):
                _ = await connection.execute(
                    "INSERT INTO work_events(id,work_item_id,event_kind,recorded_at_utc_ns,data_json) VALUES(?,'work-0','released',?,?)",
                    (f"event-{index}", NOW, encode_json(value)),
                )
        admitted = (await store.begin_attempt_batch(prepared))[0]
        assert admitted.outage_attempts == (3, 5, 2)
        assert admitted.retry_budget_start_attempt == 4
        async with database._connections.reader() as connection:
            assert await (
                await connection.execute("SELECT count(*) FROM logical_request_authorizations")
            ).fetchall() == [(0,)]
            assert await (
                await connection.execute("SELECT count(*) FROM logical_request_budgets")
            ).fetchall() == [(0,)]


async def test_batch_remains_inside_callers_outer_transaction(tmp_path: Path) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        store, prepared = await _setup(database)
        with pytest.raises(ValueError, match="outer rollback"):
            async with database.transaction():
                assert len(await store.begin_attempt_batch(prepared)) == 8
                raise ValueError("outer rollback")
        assert await database._connections.run_read(_claims) == (0, 0, 0)


async def test_empty_oversize_and_duplicate_batches_do_not_reach_writer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        store, prepared = await _setup(database, count=9)

        async def forbidden(*_args: object, **_kwargs: object) -> object:
            pytest.fail("Invalid or empty admission batch reached writer")

        monkeypatch.setattr(database._connections, "run_write", forbidden)
        assert await store.begin_attempt_batch(()) == ()
        with pytest.raises(ValueError, match="at most eight"):
            await store.begin_attempt_batch(prepared)
        with pytest.raises(ValueError, match="unique work"):
            await store.begin_attempt_batch((prepared[0], prepared[0]))
