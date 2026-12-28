"""Functional phase continuations retain only durable request/evidence milestones."""

# Private databases verify the sparse write graph and restart ownership boundary.
# pyright: reportPrivateUsage=false

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, cast

import anyio
import pytest

from carl._tests.test_stage_storage import COMPONENT, NOW, _enqueue, _scalar
from carl._tests.test_worker import _provenance
from carl.core.executions import ExecutionFenceError, LogicalExecution
from carl.core.fair_scheduling import SchedulingContext
from carl.core.json import encode_json
from carl.core.models import BytesDraft, NamedOutput, RecordDraft, StrictModel
from carl.core.resources import ResourceRequest
from carl.core.stages import StageAttemptContext, StageDefinition, StageWaitKind, WaitWork
from carl.core.work import SchedulingScope, SchedulingScopeKind, WorkDefinition, WorkRequester
from carl.core.worker import CompletedWork, FollowOnWork
from carl.io.execution_owner import ExecutionOwnerLease
from carl.io.local_resources import current_local_execution
from carl.io.logical_execution_storage import LogicalExecutionStorage
from carl.io.logical_runner import LogicalRunner
from carl.io.logical_scheduler import LogicalScheduler, LogicalTask
from carl.io.sqlite import Database
from carl.io.stage_publication import ChildOperationDraft, StageHandlerResult, StagePublication
from carl.io.stage_workers import StageHandlerRegistry, TypedStageHandler

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

pytestmark = pytest.mark.anyio
KIND = ("test", "logical", "phase")


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


class _Payload(StrictModel):
    step: int


async def _begin(store: LogicalExecutionStorage, epoch: int = 1) -> LogicalExecution:
    await store.activate_owner("owner", epoch)
    return await store.begin_attempt(
        work_item_identifier="work",
        operation_identifier="operation",
        token=f"token-{epoch}",
        owner_identifier="owner",
        owner_epoch=epoch,
        command_identifier=f"begin-{epoch}",
        component=COMPONENT,
        provenance=_provenance(),
        now_utc_ns=NOW,
    )


def _stage(step: int, resource: str = "cpu") -> StageDefinition:
    return StageDefinition(
        identifier=f"phase-{step}",
        work_item_identifier="work",
        operation_identifier="operation",
        kind=KIND,
        payload={"step": step},
        resources=(ResourceRequest(name=resource),),
    )


def _registry(
    database: Database, pure_steps: int, captures: list[int], *, uncertain: bool = False
) -> StageHandlerRegistry:
    async def phase(payload: _Payload, context: StageAttemptContext) -> WaitWork | CompletedWork:
        assert context.work_item_identifier == "work" and context.attempt == 1
        if payload.step < pure_steps:
            return WaitWork(
                continuation=_stage(
                    payload.step + 1, "http" if payload.step + 1 == pure_steps else "cpu"
                ),
                wait_kind=StageWaitKind.RESOURCE,
                result={"prepared": payload.step},
            )
        if payload.step == pure_steps:
            captures.append(1)
            if uncertain:
                raise OSError("interrupted before raw evidence checkpoint")
            return WaitWork(
                continuation=_stage(payload.step + 1),
                wait_kind=StageWaitKind.RESOURCE,
                artifacts=(
                    BytesDraft(
                        identifier="raw",
                        kind=("test", "raw"),
                        media_type="text/plain",
                        representation={},
                        content=b"paid response",
                    ),
                ),
                outputs=(NamedOutput(name=("raw",), object_identifier="raw"),),
                result={"raw": "raw"},
            )
        _, body = await database.get_artifact("raw")
        assert body == b"paid response"
        return CompletedWork(
            records=(
                RecordDraft(
                    identifier="parsed",
                    kind=("test", "parsed"),
                    schema_version=1,
                    value={"bytes": len(body)},
                ),
            ),
            outputs=(NamedOutput(name=("parsed",), object_identifier="parsed"),),
            result={"bytes": len(body)},
        )

    return StageHandlerRegistry((), (TypedStageHandler(KIND, 1, _Payload, phase),))


@pytest.mark.parametrize("pure_steps", (1, 32))
async def test_pure_phases_do_not_add_durable_transitions(tmp_path: Path, pure_steps: int) -> None:
    path = tmp_path / "carl.sqlite3"
    owner: ExecutionOwnerLease | None = None
    try:
        async with Database.managed(path, initialize=True) as database:
            owner = ExecutionOwnerLease.acquire(path)
            await _enqueue(database, "work")
            store = LogicalExecutionStorage(database._connections)
            await store.initialize()
            execution = await _begin(store)
            captures: list[int] = []
            runner = LogicalRunner(
                store,
                _registry(database, pure_steps, captures),
                execution,
                _stage(0),
                SchedulingContext(root_request_identifier="root"),
                owner,
                NOW,
                utc_now_ns=lambda: NOW,
            )
            scheduler = LogicalScheduler({"cpu": 2, "http": 2}, utc_now_ns=lambda: NOW)
            scheduler.submit(runner.scheduled())
            async with scheduler.managed():
                with anyio.fail_after(3):
                    await scheduler.wait_idle()
            assert captures == [1]
            assert runner.execution.revision == 3
            assert await _scalar(database, "SELECT count(*) FROM logical_execution_commands") == 4
            assert (await database.work("work"))["state"] == "completed"
            assert (await database.get_record("parsed"))[2] == {"bytes": 13}
            for table in (
                "work_stages",
                "stage_attempts",
                "stage_events",
                "resource_permits",
                "fair_admissions",
            ):
                assert await _scalar(database, f"SELECT count(*) FROM {table}") == 0
    finally:
        if owner is not None:
            owner.close()


async def test_future_continuation_does_not_age_before_eligibility(tmp_path: Path) -> None:
    path = tmp_path / "carl.sqlite3"
    owner: ExecutionOwnerLease | None = None
    deadline = NOW + 60_000_000_000
    try:
        async with Database.managed(path, initialize=True) as database:
            owner = ExecutionOwnerLease.acquire(path)
            await _enqueue(database, "work")
            store = LogicalExecutionStorage(database._connections)
            await store.initialize()

            async def phase(_: _Payload, _context: StageAttemptContext) -> WaitWork:
                return WaitWork(
                    continuation=_stage(1).model_copy(update={"not_before_utc_ns": deadline}),
                    wait_kind=StageWaitKind.TIME,
                    result={"state": "waiting"},
                )

            runner = LogicalRunner(
                store,
                StageHandlerRegistry((), (TypedStageHandler(KIND, 1, _Payload, phase),)),
                await _begin(store),
                _stage(0),
                SchedulingContext(root_request_identifier="root"),
                owner,
                NOW,
                utc_now_ns=lambda: NOW,
            )
            continuation = await runner.run_phase()
            assert continuation is not None
            assert continuation.not_before_utc_ns == deadline
            assert continuation.ready_since_utc_ns == deadline
            assert runner.ready_since_utc_ns == NOW
    finally:
        if owner is not None:
            owner.close()


async def test_transform_runs_after_resource_release_and_can_force_durable_phase(
    tmp_path: Path,
) -> None:
    path = tmp_path / "carl.sqlite3"
    owner: ExecutionOwnerLease | None = None
    try:
        async with Database.managed(path, initialize=True) as database:
            owner = ExecutionOwnerLease.acquire(path)
            await _enqueue(database, "work")
            store = LogicalExecutionStorage(database._connections)
            await store.initialize()
            scheduler = LogicalScheduler({"cpu": 1, "http": 1}, utc_now_ns=lambda: NOW)
            transformed: list[int] = []

            async def transform(
                stage: StageDefinition, result: StageHandlerResult
            ) -> StageHandlerResult:
                assert current_local_execution() is None and scheduler.occupied == {}
                transformed.append(_Payload.model_validate_json(encode_json(stage.payload)).step)
                return result

            runner = LogicalRunner(
                store,
                _registry(database, 1, []),
                await _begin(store),
                _stage(0),
                SchedulingContext(root_request_identifier="root"),
                owner,
                NOW,
                utc_now_ns=lambda: NOW,
                result_transform=transform,
                durable_phase=lambda stage: stage.identifier == "phase-0",
            )
            scheduler.submit(runner.scheduled())
            async with scheduler.managed():
                with anyio.fail_after(3):
                    await scheduler.wait_idle()
            assert transformed == [0, 1, 2]
            assert await _scalar(database, "SELECT count(*) FROM logical_execution_commands") == 5
            assert runner.progress_result == {"bytes": 13}
    finally:
        if owner is not None:
            owner.close()


@pytest.mark.parametrize("explicit", (False, True))
async def test_worker_shutdown_parks_attempt_and_explicit_cancel_settles(
    tmp_path: Path, explicit: bool
) -> None:
    path = tmp_path / "carl.sqlite3"
    owner: ExecutionOwnerLease | None = None
    started = anyio.Event()
    try:
        async with Database.managed(path, initialize=True) as database:
            owner = ExecutionOwnerLease.acquire(path)
            await _enqueue(database, "work")
            store = LogicalExecutionStorage(database._connections)
            await store.initialize()

            async def wait(_: _Payload, _context: StageAttemptContext) -> CompletedWork:
                started.set()
                await anyio.sleep_forever()
                raise AssertionError("Unreachable")

            registry = StageHandlerRegistry((), (TypedStageHandler(KIND, 1, _Payload, wait),))
            runner = LogicalRunner(
                store,
                registry,
                await _begin(store),
                _stage(0),
                SchedulingContext(root_request_identifier="root"),
                owner,
                NOW,
                utc_now_ns=lambda: NOW,
            )
            scheduler = LogicalScheduler({"cpu": 1}, utc_now_ns=lambda: NOW)
            scheduler.submit(runner.scheduled())
            async with scheduler.managed():
                with anyio.fail_after(2):
                    await started.wait()
                if explicit:
                    await scheduler.cancel("work")
                    with anyio.fail_after(2):
                        await scheduler.wait_idle()
            assert scheduler.occupied == {}
            snapshot = await store.load("work")
            assert snapshot is not None
            assert snapshot.state == ("cancelled" if explicit else "active")
            assert (await database.work("work"))["state"] == ("cancelled" if explicit else "leased")
    finally:
        if owner is not None:
            owner.close()


async def test_restart_uses_raw_checkpoint_without_another_paid_capture(tmp_path: Path) -> None:
    path = tmp_path / "carl.sqlite3"
    captures: list[int] = []
    owner: ExecutionOwnerLease | None = None
    try:
        async with Database.managed(path, initialize=True) as database:
            owner = ExecutionOwnerLease.acquire(path)
            await _enqueue(database, "work")
            store = LogicalExecutionStorage(database._connections)
            await store.initialize()
            runner = LogicalRunner(
                store,
                _registry(database, 1, captures),
                await _begin(store),
                _stage(0),
                SchedulingContext(root_request_identifier="root"),
                owner,
                NOW,
                utc_now_ns=lambda: NOW,
            )
            assert await runner.run_phase() is not None
            assert await runner.run_phase() is not None
            snapshot = await store.load("work")
            assert snapshot is not None and snapshot.result == {"raw": "raw"}
    finally:
        if owner is not None:
            owner.close()
    owner = ExecutionOwnerLease.acquire(path)
    try:
        async with Database.managed(path) as database:
            store = LogicalExecutionStorage(database._connections)
            execution = await _begin(store, 2)
            snapshot = await store.load("work")
            assert snapshot is not None
            runner = LogicalRunner(
                store,
                _registry(database, 1, captures),
                execution,
                LogicalRunner.resume_stage(snapshot),
                SchedulingContext(root_request_identifier="root"),
                owner,
                NOW,
                utc_now_ns=lambda: NOW,
            )
            scheduler = LogicalScheduler({"cpu": 1, "http": 1}, utc_now_ns=lambda: NOW)
            scheduler.submit(runner.scheduled())
            async with scheduler.managed():
                with anyio.fail_after(3):
                    await scheduler.wait_idle()
            assert captures == [1]
            assert (await database.work("work"))["attempt"] == 1
            assert await _scalar(database, "SELECT count(*) FROM operations") == 1
            assert (
                await _scalar(database, "SELECT count(*) FROM logical_request_authorizations") == 1
            )
    finally:
        owner.close()


async def test_uncertain_authorization_never_redispatches_on_takeover(tmp_path: Path) -> None:
    path = tmp_path / "carl.sqlite3"
    captures: list[int] = []
    owner: ExecutionOwnerLease | None = None
    try:
        async with Database.managed(path, initialize=True) as database:
            owner = ExecutionOwnerLease.acquire(path)
            await _enqueue(database, "work")
            store = LogicalExecutionStorage(database._connections)
            await store.initialize()
            runner = LogicalRunner(
                store,
                _registry(database, 0, captures, uncertain=True),
                await _begin(store),
                _stage(0, "http"),
                SchedulingContext(root_request_identifier="root"),
                owner,
                NOW,
                utc_now_ns=lambda: NOW,
            )
            with pytest.raises(OSError, match="interrupted before raw"):
                _ = await runner.run_phase()
            execution = await _begin(store, 2)
            snapshot = await store.load("work")
            assert snapshot is not None
            runner = LogicalRunner(
                store,
                _registry(database, 0, captures),
                execution,
                LogicalRunner.resume_stage(snapshot),
                SchedulingContext(root_request_identifier="root"),
                owner,
                NOW,
                utc_now_ns=lambda: NOW,
            )
            with pytest.raises(ExecutionFenceError, match="uncertain outcome"):
                _ = await runner.run_phase()
            assert captures == [1]
            assert (
                await _scalar(database, "SELECT authorized_count FROM logical_request_budgets") == 1
            )
    finally:
        if owner is not None:
            owner.close()


@pytest.mark.parametrize("cancel", (False, True))
async def test_blocked_publication_frees_vector_but_keeps_inflight_work_bounded(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, cancel: bool
) -> None:
    path = tmp_path / "carl.sqlite3"
    owner: ExecutionOwnerLease | None = None
    entered, release, other_ran = anyio.Event(), anyio.Event(), anyio.Event()
    try:
        async with Database.managed(path, initialize=True) as database:
            owner = ExecutionOwnerLease.acquire(path)
            await _enqueue(database, "work")
            store = LogicalExecutionStorage(database._connections)
            await store.initialize()
            captures: list[int] = []
            runner = LogicalRunner(
                store,
                _registry(database, 0, captures),
                await _begin(store),
                _stage(0, "http"),
                SchedulingContext(root_request_identifier="root"),
                owner,
                NOW,
                utc_now_ns=lambda: NOW,
            )
            checkpoint = store.checkpoint

            async def blocked(*args: object, **kwargs: object) -> LogicalExecution:
                entered.set()
                await release.wait()
                return await cast("Callable[..., Awaitable[LogicalExecution]]", checkpoint)(
                    *args, **kwargs
                )

            monkeypatch.setattr(store, "checkpoint", blocked)
            scheduler = LogicalScheduler(
                {"cpu": 1, "http": 1}, maximum_running=2, utc_now_ns=lambda: NOW
            )
            scheduler.submit(runner.scheduled())
            async with scheduler.managed():
                with anyio.fail_after(2):
                    await entered.wait()
                assert scheduler.occupied == {} and scheduler.running_count == 1

                async def other() -> None:
                    other_ran.set()

                scheduler.submit(
                    LogicalTask(
                        "other",
                        (ResourceRequest(name="http"),),
                        SchedulingContext(root_request_identifier="other"),
                        other,
                        NOW,
                    )
                )
                with anyio.fail_after(2):
                    await other_ran.wait()
                if cancel:
                    assert await store.request_cancellation("work")
                    await scheduler.cancel("work")
                release.set()
                with anyio.fail_after(3):
                    await scheduler.wait_idle()
                assert captures == [1]
                assert (await database.work("work"))["state"] == (
                    "cancelled" if cancel else "completed"
                )
                assert (await database.get_artifact("raw"))[1] == b"paid response"
    finally:
        release.set()
        if owner is not None:
            owner.close()


async def test_composite_handler_children_and_follow_on_use_atomic_milestone(
    tmp_path: Path,
) -> None:
    path = tmp_path / "carl.sqlite3"
    owner: ExecutionOwnerLease | None = None
    try:
        async with Database.managed(path, initialize=True) as database:
            owner = ExecutionOwnerLease.acquire(path)
            await _enqueue(database, "work")

            async def intake(submission: FollowOnWork, now: int) -> object:
                return await database.enqueue_work(
                    submission.definition,
                    submission.requester,
                    event_identifier=submission.event_identifier,
                    enqueued_at_utc_ns=now,
                )

            store = LogicalExecutionStorage(database._connections, intake=intake)
            await store.initialize()
            execution = await _begin(store)
            follow = FollowOnWork(
                definition=WorkDefinition(
                    identifier="follow",
                    kind=("test", "follow"),
                    payload_schema_version=1,
                    payload={},
                    deduplication_identity=("follow",),
                    not_before_utc_ns=0,
                    scopes=(
                        SchedulingScope(kind=SchedulingScopeKind.OVERALL, identity=()),
                        SchedulingScope(
                            kind=SchedulingScopeKind.WORK_KIND, identity=("test", "follow")
                        ),
                    ),
                ),
                requester=WorkRequester(
                    request_identifier="follow-request",
                    kind=("test",),
                    identifier="work",
                    context={},
                ),
                event_identifier="follow-event",
            )
            child = ChildOperationDraft(
                identifier="child",
                component=COMPONENT,
                configuration={},
                inputs=(),
                records=(
                    RecordDraft(
                        identifier="child-record",
                        kind=("test", "child"),
                        schema_version=1,
                        value={"retained": True},
                    ),
                ),
                artifacts=(),
                outputs=(NamedOutput(name=("child",), object_identifier="child-record"),),
                result={"retained": True},
                started_at_utc="2026-01-01T00:00:00+00:00",
                ended_at_utc="2026-01-01T00:00:01+00:00",
                duration_ns=1_000_000_000,
            )

            async def phase(_payload: _Payload, _context: StageAttemptContext) -> StagePublication:
                return StagePublication(
                    CompletedWork(result={"done": True}, follow_on_work=(follow,)), (child,)
                )

            registry = StageHandlerRegistry((), (TypedStageHandler(KIND, 1, _Payload, phase),))
            provenance = _provenance().model_copy(update={"commit_hash": "a" * 40})
            runner = LogicalRunner(
                store,
                registry,
                execution,
                _stage(0),
                SchedulingContext(root_request_identifier="root"),
                owner,
                NOW,
                utc_now_ns=lambda: NOW,
                child_provenance=provenance,
                child_invocation={"current": True},
            )
            scheduler = LogicalScheduler({"cpu": 1}, utc_now_ns=lambda: NOW)
            scheduler.submit(runner.scheduled())
            async with scheduler.managed():
                with anyio.fail_after(3):
                    await scheduler.wait_idle()
            assert (await database.work("work"))["state"] == "completed"
            assert (await database.work("follow"))["state"] == "pending"
            assert (await database.get_record("child-record"))[2] == {"retained": True}
            operation = await database.operation("child")
            assert operation["code_provenance"] == provenance.as_json()
            assert operation["invocation"] == {"current": True}
            assert await _scalar(database, "SELECT count(*) FROM logical_execution_commands") == 2
    finally:
        if owner is not None:
            owner.close()
