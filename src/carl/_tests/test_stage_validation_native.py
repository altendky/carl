"""Publication validation keeps all fences while batching controller handoffs."""

# Inspect publication fences and the real native controller boundary.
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
from carl._tests.test_resident_storage import _claim as _resident_claim
from carl._tests.test_resident_storage import _resident, _stage
from carl._tests.test_stage_storage import NOW, _claim, _definition, _enqueue
from carl.core.residents import ResidentLease
from carl.core.resources import ResourceRequest
from carl.core.stages import StageLease
from carl.core.work import WorkCancellationRequestedError
from carl.io import lease_fences_native as native
from carl.io.sqlite import Database, LeaseLostError

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from apsw import Connection

pytestmark = pytest.mark.anyio
type Send = Callable[[object, Callable[[], object]], Awaitable[object]]


async def _lease(database: Database, *, network: bool = False) -> StageLease:
    await _enqueue(database, "work")
    await database.register_stage(
        _definition(
            network=network, resources=(ResourceRequest(name="http" if network else "cpu"),)
        ),
        created_at_utc_ns=NOW,
    )
    lease = (await _claim(database)).lease
    assert lease is not None
    return lease


@pytest.mark.parametrize("network", (False, True))
async def test_public_validation_batches_fences_on_native_thread(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, network: bool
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
        lease = await _lease(database, network=network)
        async with database._connections.writer() as connection:
            statements: list[str] = []
            threads: set[int] = set()

            def trace(event: dict[str, object]) -> None:
                statements.append(str(event["sql"]))
                threads.add(threading.get_native_id())

            await connection.trace_v2(apsw.SQLITE_TRACE_STMT, trace, id="native-validation")
            counting = True
            try:
                assert await database.validate_stage(lease, now_utc_ns=NOW + 1)
                # One batch, the public permit execute/fetch pair, both
                # reader snapshot checks, and optional network execute/fetch.
                assert handoffs == (7 if network else 5)
                assert len(statements) == (9 if network else 8)
                assert any("WITH RECURSIVE descendants" in sql for sql in statements)
                assert len(threads) == 1 and threading.get_native_id() not in threads
            finally:
                counting = False
                await connection.trace_v2(0, None, id="native-validation")


@pytest.mark.parametrize(
    "case",
    (
        "stage_token",
        "stage_execution",
        "stage_worker",
        "stage_scope",
        "stage_definition",
        "stage_expiry",
        "work_expiry",
        "work_owner",
        "work_attempt",
        "operation_binding",
        "operation_state",
        "resource_expiry",
        "resource_owner",
        "network_expiry",
        "network_token",
    ),
)
async def test_public_validation_rejects_every_changed_fence(tmp_path: Path, case: str) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        lease = await _lease(database, network=True)
        async with database._connections.writer() as connection:
            if case == "stage_token":
                lease = lease.model_copy(update={"token": "wrong"})
            elif case == "stage_execution":
                lease = lease.model_copy(update={"execution": lease.execution + 1})
            elif case == "stage_worker":
                lease = lease.model_copy(
                    update={
                        "work_lease": lease.work_lease.model_copy(
                            update={"worker_identifier": "wrong"}
                        )
                    }
                )
            elif case == "stage_scope":
                lease = lease.model_copy(update={"coordination_scope": "wrong"})
            elif case == "stage_definition":
                lease = lease.model_copy(
                    update={
                        "definition": lease.definition.model_copy(
                            update={"payload": {"forged": True}}
                        )
                    }
                )
            else:
                updates = {
                    "stage_expiry": (
                        "UPDATE work_stages SET lease_expires_at_utc_ns=?",
                        (NOW + 1,),
                    ),
                    "work_expiry": (
                        "UPDATE work_items SET lease_expires_at_utc_ns=? WHERE id='work'",
                        (NOW + 1,),
                    ),
                    "work_owner": ("UPDATE work_items SET lease_owner='other' WHERE id='work'", ()),
                    "work_attempt": ("UPDATE work_items SET attempt=attempt+1 WHERE id='work'", ()),
                    "operation_binding": ("UPDATE work_operations SET lease_token='other'", ()),
                    "operation_state": ("UPDATE operations SET state='completed'", ()),
                    "resource_expiry": (
                        "UPDATE resource_permits SET expires_at_utc_ns=?",
                        (NOW + 1,),
                    ),
                    "resource_owner": ("UPDATE resource_permits SET owner='other'", ()),
                    "network_expiry": (
                        "UPDATE network_activities SET permit_expires_at_utc_ns=?",
                        (NOW + 1,),
                    ),
                    "network_token": ("UPDATE network_activities SET admission_token='other'", ()),
                }
                sql, parameters = updates[case]
                await connection.execute(sql, parameters)
            assert not await database.validate_stage(lease, now_utc_ns=NOW + 1)


@pytest.mark.parametrize("case", ("active", "expired", "own_cancelling", "wrong_owner"))
async def test_shared_fences_preserve_cancellation_and_missing_lease_precedence(
    tmp_path: Path, case: str
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        lease = await _lease(database)
        for identifier in ("child", "grandchild"):
            await _enqueue(database, identifier)
        async with database._connections.writer() as connection:
            await connection.executemany(
                "INSERT INTO work_dependencies VALUES (?,?)",
                (("work", "child"), ("child", "grandchild"), ("grandchild", "child")),
            )
            await connection.execute(
                "UPDATE work_items SET state='cancelled' WHERE id='grandchild'"
            )
            if case in {"expired", "own_cancelling"}:
                await connection.execute(
                    "UPDATE work_items SET lease_expires_at_utc_ns=? WHERE id='work'", (NOW,)
                )
            if case == "own_cancelling":
                await connection.execute("UPDATE work_items SET state='cancelling' WHERE id='work'")
            if case == "wrong_owner":
                await connection.execute(
                    "UPDATE work_items SET lease_owner='other' WHERE id='work'"
                )
            assert await database._has_cancelled_work_dependencies(connection, "work")
            exception = (
                WorkCancellationRequestedError
                if case in {"active", "own_cancelling"}
                else LeaseLostError
            )
            message = (
                "work"
                if exception is WorkCancellationRequestedError
                else "The work lease is missing, expired, or owned by another worker"
            )
            with pytest.raises(exception, match=message):
                await database._require_active_lease(
                    connection,
                    work_item_identifier="work",
                    lease_token=lease.token,
                    worker_identifier=lease.work_lease.worker_identifier,
                    now_utc_ns=NOW,
                )
            assert not await database.validate_stage(lease, now_utc_ns=NOW)


@pytest.mark.parametrize("veto", ("resident", "resource", "none"))
async def test_public_resident_and_resource_hooks_retain_order_and_veto(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, veto: str
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        await _enqueue(database, "work")
        await _stage(database, network=True)
        resident = await _resident(database)
        assert resident is not None
        lease = (await _resident_claim(database, resident)).lease
        assert lease is not None and lease.resource_lease is not None
        calls: list[str] = []
        resident_validation = database.validate_resident_session
        resource_validation = database.validate_resource_permit
        work_validation = native.work_operation

        async def validate_resident(current: ResidentLease, *, now_utc_ns: int) -> bool:
            calls.append("resident")
            return veto != "resident" and await resident_validation(current, now_utc_ns=now_utc_ns)

        async def validate_resource(*, token: str, owner: str, now_utc_ns: int) -> bool:
            stage_permit = token == lease.token
            calls.append("stage_resource" if stage_permit else "resident_resource")
            return not (veto == "resource" and stage_permit) and await resource_validation(
                token=token, owner=owner, now_utc_ns=now_utc_ns
            )

        def validate_work(connection: Connection, current: StageLease, now: int) -> bool:
            calls.append("work")
            return work_validation(connection, current, now)

        monkeypatch.setattr(database, "validate_resident_session", validate_resident)
        monkeypatch.setattr(database, "validate_resource_permit", validate_resource)
        monkeypatch.setattr(native, "work_operation", validate_work)
        async with database._connections.writer() as connection:

            def trace(event: dict[str, object]) -> None:
                if "FROM network_activities" in str(event["sql"]):
                    calls.append("network")

            await connection.trace_v2(apsw.SQLITE_TRACE_STMT, trace, id="validation-hook-order")
            try:
                assert await database.validate_stage(lease, now_utc_ns=NOW) is (veto == "none")
            finally:
                await connection.trace_v2(0, None, id="validation-hook-order")
        assert calls == (
            ["resident"]
            if veto == "resident"
            else ["resident", "resident_resource", "work", "stage_resource"]
            + (["network"] if veto == "none" else [])
        )


async def test_public_validation_hook_still_fences_stage_publication(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        lease = await _lease(database)

        async def deny(_lease: StageLease, *, now_utc_ns: int) -> bool:
            return False

        monkeypatch.setattr(database, "validate_stage", deny)
        with pytest.raises(LeaseLostError, match="no longer owns"):
            await database.complete_stage(lease, now_utc_ns=NOW)
        assert (await database.work("work"))["state"] == "leased"
        async with database._connections.reader() as connection:
            assert await (await connection.execute("SELECT state FROM work_stages")).fetchone() == (
                "running",
            )


async def test_native_validation_failure_rolls_back_joined_writer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        lease = await _lease(database)
        before = await database.work("work")

        def fail(_connection: Connection, **_kwargs: object) -> bool:
            raise OSError("injected validation failure")

        monkeypatch.setattr(native, "bound_operation", fail)
        with pytest.raises(OSError, match="injected validation failure"):
            async with database._connections.writer() as connection:
                await connection.execute("UPDATE work_items SET result_json='{}' WHERE id='work'")
                await database.validate_stage(lease, now_utc_ns=NOW)
        assert await database.work("work") == before


async def test_cancelled_validation_drains_native_callback_before_writer_release(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        lease = await _lease(database)
        before = await database.work("work")
        started, release, finished = threading.Event(), threading.Event(), threading.Event()
        contender_started, contender_entered = anyio.Event(), anyio.Event()
        scopes: list[anyio.CancelScope] = []
        active_lease, publication_fences = native.active_lease, native.publication_fences

        def block(connection: Connection, **kwargs: object) -> object:
            started.set()
            assert release.wait(2), "Test must release its bounded native callback"
            return cast("Callable[..., object]", active_lease)(connection, **kwargs)

        def tracked(connection: Connection, current: StageLease, now: int) -> bool:
            try:
                return publication_fences(connection, current, now)
            finally:
                finished.set()

        monkeypatch.setattr(native, "active_lease", block)
        monkeypatch.setattr(native, "publication_fences", tracked)

        async def owner() -> None:
            with anyio.CancelScope() as scope:
                scopes.append(scope)
                async with database._connections.writer() as connection:
                    await connection.execute(
                        "UPDATE work_items SET result_json='{}' WHERE id='work'"
                    )
                    await database.validate_stage(lease, now_utc_ns=NOW)

        async def contender() -> None:
            contender_started.set()
            async with database._connections.writer():
                assert finished.is_set()
                assert await database.work("work") == before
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
