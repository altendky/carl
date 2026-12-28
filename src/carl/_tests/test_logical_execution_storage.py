"""Logical milestones retain ownership and evidence without per-phase ledgers."""

# Private databases and pool hooks prove the new storage boundary.
# pyright: reportPrivateUsage=false

from __future__ import annotations

import threading
from collections.abc import Awaitable, Callable
from dataclasses import replace
from pathlib import Path
from typing import TYPE_CHECKING, cast

import anyio
import apsw.aio
import pytest

from carl._tests.test_checkpoint_publication_native import _snapshot
from carl._tests.test_fair_discovery_native import _controller as _controller
from carl._tests.test_fair_discovery_native import anyio_backend as anyio_backend
from carl._tests.test_stage_storage import COMPONENT, NOW, _enqueue
from carl._tests.test_worker import _provenance
from carl.core.executions import (
    ExecutionCancelled,
    ExecutionFenceError,
    LogicalExecution,
    LogicalExecutionSnapshot,
    RequestBudgetExceeded,
)
from carl.core.models import BytesDraft, NamedInput, NamedOutput, RecordDraft
from carl.core.work import SchedulingScope, SchedulingScopeKind, WorkDefinition, WorkRequester
from carl.core.worker import FollowOnWork
from carl.io import checkpoint_publication, logical_execution_storage
from carl.io.logical_execution_storage import LogicalExecutionStorage, PublishedMilestone
from carl.io.sqlite import Database
from carl.io.stage_publication import ChildOperationDraft

if TYPE_CHECKING:
    from apsw import Connection, SQLiteValue

pytestmark = pytest.mark.anyio
type Send = Callable[[object, Callable[[], object]], Awaitable[object]]


async def _begin(store: LogicalExecutionStorage, **kwargs: object) -> LogicalExecution:
    options: dict[str, object] = {
        "work_item_identifier": "work",
        "operation_identifier": "operation",
        "token": "token",
        "owner_identifier": "owner",
        "owner_epoch": 1,
        "command_identifier": "begin",
        "component": COMPONENT,
        "provenance": _provenance(),
        "now_utc_ns": NOW,
    }
    options.update(kwargs)
    return await cast("Callable[..., Awaitable[LogicalExecution]]", store.begin_attempt)(**options)


async def _loaded(store: LogicalExecutionStorage) -> LogicalExecutionSnapshot:
    snapshot = await store.load("work")
    assert snapshot is not None
    return snapshot


async def _setup(database: Database) -> tuple[LogicalExecutionStorage, LogicalExecution]:
    store = LogicalExecutionStorage(database._connections)
    await store.initialize()
    await store.activate_owner("owner", 1)
    await _enqueue(database, "work")
    return store, await _begin(store)


async def _rows(database: Database, sql: str) -> list[tuple[SQLiteValue, ...]]:
    async with database._connections.reader() as connection:
        return [tuple(row) for row in await (await connection.execute(sql)).fetchall()]


def _record(identifier: str = "record") -> RecordDraft:
    return RecordDraft(
        identifier=identifier, kind=("test", "capture"), schema_version=1, value={"n": 1}
    )


def _child(identifier: str = "child", *, error: bool = False) -> ChildOperationDraft:
    return ChildOperationDraft(
        identifier=identifier,
        component=COMPONENT,
        configuration={"child": identifier},
        inputs=(),
        records=(_record(f"{identifier}-record"),),
        artifacts=(),
        outputs=(NamedOutput(name=("record",), object_identifier=f"{identifier}-record"),),
        result={"record": f"{identifier}-record"},
        started_at_utc="2027-01-15T08:00:00+00:00",
        ended_at_utc="2027-01-15T08:00:01+00:00",
        duration_ns=1_000_000_000,
        error={"failed": True} if error else None,
    )


def _follow(identifier: str = "follow", *, identity: str | None = None) -> FollowOnWork:
    return FollowOnWork(
        definition=WorkDefinition(
            identifier=identifier,
            kind=("test", "follow"),
            payload_schema_version=1,
            payload={"identifier": identifier},
            deduplication_identity=(identity or identifier,),
            not_before_utc_ns=0,
            scopes=(
                SchedulingScope(kind=SchedulingScopeKind.OVERALL, identity=()),
                SchedulingScope(kind=SchedulingScopeKind.WORK_KIND, identity=("test", "follow")),
            ),
        ),
        requester=WorkRequester(
            request_identifier=f"request-{identifier}",
            kind=("test", "follow"),
            identifier=identifier,
            context={},
            parent_work_identifier="work",
        ),
        event_identifier=f"enqueue-{identifier}",
    )


async def _intake_snapshot(database: Database) -> dict[str, list[tuple[SQLiteValue, ...]]]:
    snapshot = await _snapshot(database)
    for table in (
        "logical_executions",
        "logical_execution_commands",
        "logical_request_authorizations",
        "logical_request_budgets",
        "work_operations",
        "work_requests",
        "work_events",
        "work_scopes",
    ):
        snapshot[table] = await _rows(database, f"SELECT * FROM {table}")
    return snapshot


async def test_milestones_publish_atomically_without_legacy_stage_ownership(tmp_path: Path) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        store, execution = await _setup(database)
        assert await _rows(database, "PRAGMA synchronous") == [(2,)]
        assert (await database.work("work"))["state"] == "leased"
        assert await _rows(
            database, "SELECT lease_owner,lease_token,lease_expires_at_utc_ns FROM work_items"
        ) == [(None, None, None)]
        authorized = await store.authorize_request(
            execution,
            command_identifier="authorize",
            request_identifier="http-1",
            budget_identifier="page",
            resume_descriptor={"stage": "http-1"},
            now_utc_ns=NOW,
        )
        assert authorized.newly_authorized and authorized.ordinal == 1
        execution = await store.checkpoint(
            authorized.execution,
            command_identifier="capture",
            result={"body": "body"},
            resume_descriptor={"stage": "parse"},
            records=(_record(),),
            artifacts=(
                BytesDraft(
                    identifier="body",
                    kind=("test", "raw"),
                    media_type="text/plain",
                    representation={},
                    content=b"raw response",
                ),
            ),
            outputs=(NamedOutput(name=("raw",), object_identifier="body"),),
            now_utc_ns=NOW + 1,
        )
        snapshot = await store.load("work")
        assert snapshot is not None and snapshot.resume_descriptor == {"stage": "parse"}
        assert snapshot.result == {"body": "body"} and snapshot.execution == execution
        assert await _rows(
            database,
            "SELECT operation_id,work_item_id,attempt,lease_token,worker_identifier FROM work_operations",
        ) == [("operation", "work", 1, "token", "owner")]
        execution = await store.settle(
            execution,
            command_identifier="finish",
            outcome="completed",
            result={"count": 1},
            now_utc_ns=NOW + 2,
        )
        assert execution.revision == 3
        assert (await database.work("work"))["state"] == "completed"
        assert (await database.operation("operation"))["state"] == "completed"
        for table in (
            "work_stages",
            "stage_attempts",
            "stage_events",
            "resource_permits",
            "fair_admissions",
        ):
            assert await _rows(database, f"SELECT count(*) FROM {table}") == [(0,)]


async def test_restart_adopts_checkpoint_and_uncertain_authorization_under_new_epoch(
    tmp_path: Path,
) -> None:
    path = tmp_path / "carl.sqlite3"
    async with Database.managed(path, initialize=True) as database:
        store, initial = await _setup(database)
        authorization = await store.authorize_request(
            initial,
            command_identifier="authorize",
            request_identifier="http-1",
            budget_identifier="page",
            resume_descriptor={"stage": "http-1"},
            now_utc_ns=NOW,
        )
    async with Database.managed(path) as database:
        store = LogicalExecutionStorage(database._connections)
        snapshot = await store.load("work")
        assert snapshot is not None and snapshot.resume_descriptor == {"stage": "http-1"}
        assert snapshot.execution == authorization.execution
        await store.activate_owner("next-owner", 2)
        with pytest.raises(ExecutionFenceError, match="epoch"):
            _ = await store.authorize_request(
                authorization.execution,
                command_identifier="stale",
                request_identifier="http-2",
                budget_identifier="page",
                now_utc_ns=NOW,
            )
        adopted = await _begin(
            store,
            owner_identifier="next-owner",
            owner_epoch=2,
            token="new-token",
            command_identifier="adopt",
        )
        assert adopted.attempt == 1 and adopted.revision == authorization.execution.revision + 1
        repeated = await store.authorize_request(
            adopted,
            command_identifier="uncertain",
            request_identifier="http-1",
            budget_identifier="page",
            resume_descriptor={"stage": "different"},
            now_utc_ns=NOW,
        )
        assert not repeated.newly_authorized and repeated.ordinal == 1
        assert (await _loaded(store)).resume_descriptor == {"stage": "http-1"}
        assert await _rows(database, "SELECT count(*) FROM operations") == [(1,)]
        assert await _rows(
            database, "SELECT attempt,lease_token,worker_identifier FROM work_operations"
        ) == [(1, "new-token", "next-owner")]


async def test_replay_requires_original_revision_and_unchanged_intent(tmp_path: Path) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        store, original = await _setup(database)

        async def capture(*, command_identifier: str = "capture", n: int = 1) -> LogicalExecution:
            return await store.checkpoint(
                original,
                command_identifier=command_identifier,
                result={"n": n},
                resume_descriptor={"next": "parse"},
                records=(_record(),),
                now_utc_ns=NOW,
            )

        captured = await capture()
        before = await _snapshot(database)
        assert await capture() == captured
        assert await _snapshot(database) == before
        with pytest.raises(ValueError, match="intent"):
            _ = await capture(n=2)
        with pytest.raises(ExecutionFenceError, match="revision"):
            _ = await capture(command_identifier="stale")
        finished = await store.settle(
            captured, command_identifier="finish", outcome="completed", result=None, now_utc_ns=NOW
        )
        assert (
            await store.settle(
                captured,
                command_identifier="finish",
                outcome="completed",
                result=None,
                now_utc_ns=NOW + 1,
            )
            == finished
        )
        assert await _rows(database, "SELECT count(*) FROM records") == [(1,)]


async def test_seven_attempt_budget_duplicate_dispatch_and_overflow_are_durable(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        store, execution = await _setup(database)
        initial = execution
        first = await store.authorize_request(
            initial,
            command_identifier="authorize-0",
            request_identifier="request-0",
            budget_identifier="page",
            now_utc_ns=NOW,
        )
        replay = await store.authorize_request(
            initial,
            command_identifier="authorize-0",
            request_identifier="request-0",
            budget_identifier="page",
            now_utc_ns=NOW + 1,
        )
        assert not replay.newly_authorized and replay.execution == first.execution
        execution = first.execution
        duplicate = await store.authorize_request(
            execution,
            command_identifier="duplicate",
            request_identifier="request-0",
            budget_identifier="page",
            now_utc_ns=NOW,
        )
        assert not duplicate.newly_authorized and duplicate.execution == execution
        for n in range(1, 7):
            charged = await store.authorize_request(
                execution,
                command_identifier=f"authorize-{n}",
                request_identifier=f"request-{n}",
                budget_identifier="page",
                now_utc_ns=NOW,
            )
            assert charged.ordinal == n + 1
            execution = charged.execution
        before = await _snapshot(database)
        with pytest.raises(RequestBudgetExceeded):
            _ = await store.authorize_request(
                execution,
                command_identifier="overflow",
                request_identifier="request-7",
                budget_identifier="page",
                now_utc_ns=NOW,
            )
        with pytest.raises(ValueError, match="maximum"):
            _ = await store.authorize_request(
                execution,
                command_identifier="changed-maximum",
                request_identifier="request-7",
                budget_identifier="page",
                maximum_attempts=6,
                now_utc_ns=NOW,
            )
        assert await _snapshot(database) == before
        assert await _rows(database, "SELECT authorized_count FROM logical_request_budgets") == [
            (7,)
        ]
        assert await _rows(database, "SELECT count(*) FROM logical_request_authorizations") == [
            (7,)
        ]


async def test_cancellation_rejects_results_and_authorization_but_can_settle(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        store, execution = await _setup(database)
        assert await store.request_cancellation("work")
        before = await _snapshot(database)
        with pytest.raises(ExecutionCancelled):
            _ = await store.authorize_request(
                execution,
                command_identifier="request",
                request_identifier="request",
                budget_identifier="page",
                now_utc_ns=NOW,
            )
        with pytest.raises(ExecutionCancelled):
            _ = await store.checkpoint(
                execution,
                command_identifier="capture",
                result={},
                resume_descriptor=None,
                records=(_record(),),
                now_utc_ns=NOW,
            )
        with pytest.raises(ExecutionCancelled):
            _ = await store.settle(
                execution,
                command_identifier="finish",
                outcome="completed",
                result={},
                now_utc_ns=NOW,
            )
        assert await _snapshot(database) == before
        _ = await store.settle(
            execution,
            command_identifier="cancelled",
            outcome="cancelled",
            result=None,
            now_utc_ns=NOW,
        )
        assert (await database.work("work"))["state"] == "cancelled"
        assert not await store.request_cancellation("work")


async def test_late_failure_rolls_back_evidence_progress_and_revision(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        store, execution = await _setup(database)
        before = await _snapshot(database)
        publish = checkpoint_publication.publish_objects

        def fail(connection: Connection, **kwargs: object) -> None:
            cast("Callable[..., None]", publish)(connection, **kwargs)
            raise OSError("late failure")

        monkeypatch.setattr(checkpoint_publication, "publish_objects", fail)
        with pytest.raises(OSError, match="late failure"):
            _ = await store.checkpoint(
                execution,
                command_identifier="capture",
                result={},
                resume_descriptor=None,
                records=(_record(),),
                now_utc_ns=NOW,
            )
        assert await _snapshot(database) == before
        assert (await _loaded(store)).execution == execution
        assert await _rows(database, "SELECT count(*) FROM logical_execution_commands") == [(1,)]


async def test_cancelled_callback_drains_before_writer_transfers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        store, execution = await _setup(database)
        before = await _snapshot(database)
        started, release, finished = threading.Event(), threading.Event(), threading.Event()
        entered = anyio.Event()
        scopes: list[anyio.CancelScope] = []
        publish = logical_execution_storage.publish

        def block(
            connection: Connection, execution: LogicalExecution, **kwargs: object
        ) -> PublishedMilestone:
            try:
                result = cast("Callable[..., PublishedMilestone]", publish)(
                    connection, execution, **kwargs
                )
                started.set()
                assert release.wait(2)
                return result
            finally:
                finished.set()

        monkeypatch.setattr(logical_execution_storage, "publish", block)

        async def owner() -> None:
            with anyio.CancelScope() as scope:
                scopes.append(scope)
                _ = await store.checkpoint(
                    execution,
                    command_identifier="capture",
                    result={},
                    resume_descriptor=None,
                    records=(_record(),),
                    now_utc_ns=NOW,
                )

        async def contender() -> None:
            async with database.transaction():
                assert finished.is_set()
                assert await _snapshot(database) == before
                assert (await _loaded(store)).execution == execution
                entered.set()

        async with anyio.create_task_group() as tasks:
            try:
                _ = tasks.start_soon(owner)
                with anyio.fail_after(2):
                    while not started.is_set():
                        await anyio.sleep(0.001)
                scopes[0].cancel()
                _ = tasks.start_soon(contender)
                await anyio.sleep(0.02)
                assert not entered.is_set()
            finally:
                release.set()
            with anyio.fail_after(2):
                await entered.wait()


async def test_retry_creates_new_attempt_only_after_deadline_and_epoch_never_regresses(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        store, execution = await _setup(database)
        with pytest.raises(ExecutionFenceError, match="active execution"):
            _ = await _begin(store, token="other", command_identifier="duplicate")
        with pytest.raises(ExecutionFenceError, match="newer epoch"):
            await store.activate_owner("different", 1)
        _ = await store.settle(
            execution,
            command_identifier="retry",
            outcome="retry",
            result={"retry": True},
            error={"timeout": True},
            retry_at_utc_ns=NOW + 10,
            now_utc_ns=NOW,
        )
        with pytest.raises(ExecutionFenceError, match="eligible"):
            _ = await _begin(
                store,
                operation_identifier="next-operation",
                command_identifier="next",
                token="next-token",
            )
        retried = await _begin(
            store,
            operation_identifier="next-operation",
            command_identifier="next",
            token="next-token",
            now_utc_ns=NOW + 10,
        )
        assert retried.attempt == 2 and retried.revision == 0
        assert await _rows(database, "SELECT count(*) FROM work_operations") == [(2,)]


async def test_each_prepared_milestone_uses_one_native_handoff_on_database_thread(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    counting = False
    handoffs = 0
    threads: list[int] = []

    def wrap_send(original: Send) -> Send:
        async def send(controller: object, call: Callable[[], object]) -> object:
            nonlocal handoffs
            if counting:
                handoffs += 1
            return await original(controller, call)

        return send

    def wrap_callback(original: Callable[..., object]) -> Callable[..., object]:
        def callback(*args: object, **kwargs: object) -> object:
            threads.append(threading.get_native_id())
            return original(*args, **kwargs)

        return callback

    for controller in (apsw.aio.AnyIO, apsw.aio.Trio, apsw.aio.AsyncIO):
        monkeypatch.setattr(
            controller, "send", wrap_send(cast("Send", cast(object, controller.send)))
        )
    for name in ("begin_attempt", "authorize_request", "publish"):
        monkeypatch.setattr(
            logical_execution_storage, name, wrap_callback(getattr(logical_execution_storage, name))
        )
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        store = LogicalExecutionStorage(database._connections)
        await store.initialize()
        await store.activate_owner("owner", 1)
        await _enqueue(database, "work")
        async with database.transaction():
            counting = True
            execution = await _begin(store)
            # SAVEPOINT and the callback share one handoff; RELEASE is separate.
            assert handoffs == 2
            authorization = await store.authorize_request(
                execution,
                command_identifier="authorize",
                request_identifier="request",
                budget_identifier="page",
                now_utc_ns=NOW,
            )
            assert handoffs == 4
            execution = await store.checkpoint(
                authorization.execution,
                command_identifier="capture",
                result={},
                resume_descriptor={"stage": "parse"},
                records=(_record(),),
                children=(_child(),),
                now_utc_ns=NOW,
            )
            assert handoffs == 6
            _ = await store.settle(
                execution,
                command_identifier="finish",
                outcome="completed",
                result={},
                now_utc_ns=NOW,
            )
            assert handoffs == 8
            counting = False
        assert len(threads) == 4 and len(set(threads)) == 1
        assert threads[0] != threading.get_native_id()


@pytest.mark.parametrize("target", ("binding", "operation", "work"))
async def test_diverged_ownership_cannot_publish_or_charge(tmp_path: Path, target: str) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        store, execution = await _setup(database)
        async with database._connections.writer() as connection:
            sql = {
                "binding": "UPDATE work_operations SET lease_token='changed'",
                "operation": "UPDATE operations SET state='failed'",
                "work": "UPDATE work_items SET state='terminal_failure'",
            }[target]
            _ = await connection.execute(sql)
        before = await _snapshot(database)
        with pytest.raises(ExecutionFenceError):
            _ = await store.checkpoint(
                execution,
                command_identifier="capture",
                result={},
                resume_descriptor=None,
                records=(_record(),),
                now_utc_ns=NOW,
            )
        with pytest.raises(ExecutionFenceError):
            _ = await store.authorize_request(
                execution,
                command_identifier="request",
                request_identifier="request",
                budget_identifier="page",
                now_utc_ns=NOW,
            )
        assert await _snapshot(database) == before


@pytest.mark.parametrize("complete", (False, True))
async def test_child_operations_publish_before_parent_with_evidence_and_replay(
    tmp_path: Path, complete: bool
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        store, execution = await _setup(database)
        first = _child()
        second = replace(
            _child("failed-child", error=True),
            inputs=(NamedInput(name=("prior",), object_identifier="child-record"),),
        )

        async def publish(
            *, children: tuple[ChildOperationDraft, ...] = (first, second)
        ) -> LogicalExecution:
            kwargs = dict(
                command_identifier="children",
                result={"record": "failed-child-record"},
                inputs=(NamedInput(name=("child",), object_identifier="failed-child-record"),),
                children=children,
                child_provenance=_provenance(),
                child_invocation={"runtime": "current"},
                now_utc_ns=NOW,
            )
            call = store.settle if complete else store.checkpoint
            if complete:
                return await cast("Callable[..., Awaitable[LogicalExecution]]", call)(
                    execution, outcome="completed", **kwargs
                )
            return await cast("Callable[..., Awaitable[LogicalExecution]]", call)(
                execution, resume_descriptor={"next": "parse"}, **kwargs
            )

        updated = await publish()
        before = await _intake_snapshot(database)
        assert await publish() == updated
        assert await _intake_snapshot(database) == before
        with pytest.raises(ValueError, match="intent"):
            _ = await publish(children=(replace(first, result={"different": True}), second))
        assert await _rows(
            database, "SELECT id,state,error_json FROM operations WHERE id<>'operation' ORDER BY id"
        ) == [("child", "completed", None), ("failed-child", "failed", '{"failed":true}')]
        child = await database.operation("child")
        assert child["configuration"] == {"child": "child"}
        assert child["invocation"] == {"runtime": "current"}
        assert child["code_provenance"] == _provenance().as_json()
        assert await _rows(
            database, "SELECT operation_id,object_id FROM operation_inputs ORDER BY operation_id"
        ) == [("failed-child", "child-record"), ("operation", "failed-child-record")]


async def test_late_child_failure_rolls_back_parent_children_and_progress(tmp_path: Path) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        store, execution = await _setup(database)
        before = await _intake_snapshot(database)
        invalid = replace(
            _child("late-child"),
            outputs=(NamedOutput(name=("missing",), object_identifier="missing"),),
        )
        with pytest.raises(apsw.ConstraintError, match="FOREIGN KEY"):
            _ = await store.checkpoint(
                execution,
                command_identifier="children",
                result={},
                resume_descriptor=None,
                children=(_child(), invalid),
                records=(_record(),),
                now_utc_ns=NOW,
            )
        assert await _intake_snapshot(database) == before


async def test_cancelled_settlement_keeps_received_parent_and_child_evidence(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        store, execution = await _setup(database)
        assert await store.request_cancellation("work")
        _ = await store.settle(
            execution,
            command_identifier="cancelled",
            outcome="cancelled",
            result={"raw": "record"},
            children=(_child(),),
            records=(_record(),),
            now_utc_ns=NOW,
        )
        assert await _rows(database, "SELECT count(*) FROM records") == [(2,)]
        assert (await _loaded(store)).state == "cancelled"
        assert (await _loaded(store)).result == {"raw": "record"}


async def test_follow_on_intake_deduplicates_and_replay_does_not_enqueue_again(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        base, execution = await _setup(database)
        calls = 0

        async def intake(submission: FollowOnWork, now: int) -> object:
            nonlocal calls
            calls += 1
            return await database.enqueue_work(
                submission.definition,
                submission.requester,
                event_identifier=submission.event_identifier,
                enqueued_at_utc_ns=now,
                holdoff_decisions=submission.holdoff_decisions,
            )

        store = LogicalExecutionStorage(database._connections, intake=intake)
        submissions = (
            _follow("follow-a", identity="shared"),
            _follow("follow-b", identity="shared"),
        )

        async def complete(
            follow_on_work: tuple[FollowOnWork, ...] = submissions,
        ) -> LogicalExecution:
            return await store.settle(
                execution,
                command_identifier="finish",
                outcome="completed",
                result={},
                children=(_child(),),
                follow_on_work=follow_on_work,
                now_utc_ns=NOW,
            )

        final = await complete()
        assert calls == 2
        assert await _rows(database, "SELECT id FROM work_items ORDER BY id") == [
            ("follow-a",),
            ("work",),
        ]
        assert await _rows(
            database,
            "SELECT id,work_item_id FROM work_requests WHERE id<>'request-work' ORDER BY id",
        ) == [("request-follow-a", "follow-a"), ("request-follow-b", "follow-a")]
        before = await _intake_snapshot(database)
        assert await complete() == final
        assert calls == 2 and await _intake_snapshot(database) == before
        with pytest.raises(ValueError, match="intent"):
            _ = await complete((_follow(),))
        assert await base.load("work") == await store.load("work")


async def test_intake_failure_rolls_back_native_milestone_and_prior_follow_ons(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        _, execution = await _setup(database)
        calls = 0

        async def intake(submission: FollowOnWork, now: int) -> object:
            nonlocal calls
            calls += 1
            result = await database.enqueue_work(
                submission.definition,
                submission.requester,
                event_identifier=submission.event_identifier,
                enqueued_at_utc_ns=now,
                holdoff_decisions=submission.holdoff_decisions,
            )
            if calls == 2:
                raise OSError("late intake failure")
            return result

        store = LogicalExecutionStorage(database._connections, intake=intake)
        before = await _intake_snapshot(database)
        with pytest.raises(OSError, match="late intake failure"):
            _ = await store.settle(
                execution,
                command_identifier="finish",
                outcome="completed",
                result={},
                records=(_record(),),
                children=(_child(),),
                follow_on_work=(_follow("a"), _follow("b")),
                now_utc_ns=NOW,
            )
        assert calls == 2
        assert await _intake_snapshot(database) == before


async def test_follow_on_bounds_and_missing_callback_fail_before_publication(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        store, execution = await _setup(database)
        before = await _intake_snapshot(database)
        for submissions, message in (
            ((_follow(),), "callback"),
            (tuple(_follow(str(n)) for n in range(33)), "bound"),
            (
                (
                    _follow().model_copy(
                        update={
                            "definition": _follow().definition.model_copy(
                                update={"payload": "x" * 1_048_576}
                            )
                        }
                    ),
                ),
                "bound",
            ),
        ):
            with pytest.raises(ValueError, match=message):
                _ = await store.settle(
                    execution,
                    command_identifier="finish",
                    outcome="completed",
                    result={},
                    children=(_child(),),
                    follow_on_work=submissions,
                    now_utc_ns=NOW,
                )
        assert await _intake_snapshot(database) == before


async def test_bounded_active_recovery_and_next_epoch(tmp_path: Path) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        store = LogicalExecutionStorage(database._connections)
        await store.initialize()
        assert await store.next_epoch() == 1
        await store.activate_owner("owner", 1)
        assert await store.next_epoch() == 2
        for identifier in ("a", "b", "c"):
            await _enqueue(database, identifier)
            execution = await _begin(
                store,
                work_item_identifier=identifier,
                operation_identifier=f"op-{identifier}",
                token=f"token-{identifier}",
                command_identifier=f"begin-{identifier}",
            )
            if identifier == "b":
                _ = await store.settle(
                    execution,
                    command_identifier="finish",
                    outcome="completed",
                    result={},
                    now_utc_ns=NOW,
                )
        assert await store.request_cancellation("a")
        page = await store.active_snapshots(limit=1)
        assert (
            len(page) == 1
            and page[0].execution.work_item_identifier == "a"
            and page[0].cancel_requested
        )
        page = await store.active_snapshots(after_work_item_identifier="a", limit=1)
        assert len(page) == 1 and page[0].execution.work_item_identifier == "c"
        assert await store.active_snapshots(after_work_item_identifier="c") == ()
        with pytest.raises(ValueError, match="limits"):
            _ = await store.active_snapshots(limit=257)
        await store.activate_owner("next", 5)
        assert await store.next_epoch() == 6


async def test_cancellation_during_async_intake_rolls_back_evidence_and_follow_on(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        _, execution = await _setup(database)
        started, finished = anyio.Event(), anyio.Event()
        scopes: list[anyio.CancelScope] = []

        async def intake(submission: FollowOnWork, now: int) -> object:
            _ = await database.enqueue_work(
                submission.definition,
                submission.requester,
                event_identifier=submission.event_identifier,
                enqueued_at_utc_ns=now,
                holdoff_decisions=submission.holdoff_decisions,
            )
            started.set()
            await anyio.sleep_forever()

        store = LogicalExecutionStorage(database._connections, intake=intake)
        before = await _intake_snapshot(database)

        async def owner() -> None:
            with anyio.CancelScope() as scope:
                scopes.append(scope)
                _ = await store.settle(
                    execution,
                    command_identifier="finish",
                    outcome="completed",
                    result={},
                    children=(_child(),),
                    follow_on_work=(_follow(),),
                    now_utc_ns=NOW,
                )
            finished.set()

        async with anyio.create_task_group() as tasks:
            _ = tasks.start_soon(owner)
            with anyio.fail_after(2):
                await started.wait()
            scopes[0].cancel()
            with anyio.fail_after(2):
                await finished.wait()
            async with database.transaction():
                assert await _intake_snapshot(database) == before


async def test_caller_request_policy_can_allow_more_than_seven_attempts(tmp_path: Path) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        store, execution = await _setup(database)
        for n in range(8):
            authorization = await store.authorize_request(
                execution,
                command_identifier=f"auth-{n}",
                request_identifier=f"request-{n}",
                budget_identifier="custom",
                maximum_attempts=8,
                now_utc_ns=NOW,
            )
            assert authorization.ordinal == n + 1
            execution = authorization.execution
        with pytest.raises(RequestBudgetExceeded):
            _ = await store.authorize_request(
                execution,
                command_identifier="overflow",
                request_identifier="overflow",
                budget_identifier="custom",
                maximum_attempts=8,
                now_utc_ns=NOW,
            )
