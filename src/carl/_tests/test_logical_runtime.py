"""The production logical inbox runs bounded fanout and resumes durable work."""

# Integration assertions inspect the private fixture's durable write graph.
# pyright: reportPrivateUsage=false

from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from time import time_ns
from typing import cast
from uuid import uuid4

import anyio
import httpx
import pytest

from carl._tests.test_stage_storage import COMPONENT, NOW, _enqueue, _scalar
from carl._tests.test_worker import _provenance
from carl.core.benchmark import BenchmarkConfig, BenchmarkScenario
from carl.core.executions import LogicalExecution
from carl.core.facebook_images import COLLECT_IMAGE_WORK_KIND
from carl.core.fair_scheduling import FairLane, SchedulingContext
from carl.core.models import BytesDraft, StrictModel
from carl.core.resources import ResourceRequest
from carl.core.stages import StageAttemptContext, StageDefinition, StageWaitKind, WaitWork
from carl.core.work import (
    SchedulingScope,
    SchedulingScopeKind,
    WorkCapability,
    WorkDefinition,
    WorkRequester,
)
from carl.core.work_progress import ProgressWait, WorkProgressWatch
from carl.core.worker import CompletedWork
from carl.io.connectivity import ConnectivityMonitor
from carl.io.execution_owner import ExecutionOwnerLease
from carl.io.logical_execution_storage import PreparedBeginAttempt
from carl.io.logical_phase import LogicalPhaseHooks, current_resident_identity
from carl.io.logical_residents import LogicalResidentPool
from carl.io.logical_runner import LogicalRunner
from carl.io.logical_runtime import LogicalRuntime, _Entry
from carl.io.logical_scheduler import LogicalScheduler
from carl.io.network_activity import network_activity_definition
from carl.io.resource_permits import current_resource_manager
from carl.io.scheduler_benchmark import (
    _directories,
    _images,
    _png,
    _State,
    _terminal,
    _verify_images,
)
from carl.io.scheduler_benchmark import (
    _enqueue as _enqueue_images,
)
from carl.io.sqlite import Database
from carl.io.stage_policy import StagePolicy
from carl.io.stage_workers import StageHandlerRegistry, TypedStageHandler, WorkStageAdapter
from carl.work_runtime import RuntimeComposition, managed_worker_pool

pytestmark = pytest.mark.anyio
KIND = ("test", "logical_stage_work")


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


class _Payload(StrictModel):
    role: str = "parent"


@dataclass
class _Client:
    closed: bool = False

    def retained_bytes(self) -> int:
        return 8

    def is_closed(self) -> bool:
        return self.closed


def _stage(work: WorkDefinition, identifier: str, operation: str) -> StageDefinition:
    return StageDefinition(
        identifier=identifier,
        work_item_identifier=work.identifier,
        operation_identifier=operation,
        kind=KIND,
        payload=work.payload,
    )


@asynccontextmanager
async def _running(
    database: Database,
    registry: StageHandlerRegistry,
    owner: ExecutionOwnerLease,
    *,
    frontier: int = 2,
    poll: float = 0.01,
    clock: Callable[[], int] | None = None,
) -> AsyncGenerator[LogicalRuntime]:
    manager = current_resource_manager()
    assert manager is not None
    now = (lambda: NOW) if clock is None else clock
    await database.enable_fair_scheduling(
        scope=manager.scope,
        now_utc_ns=now(),
        initial_resources=tuple(
            (adapter.capability, adapter.initial_resources or (ResourceRequest(name="cpu"),))
            for adapter in registry.adapters
        ),
        resident_capabilities=(),
        resident_state_bytes=4 * 1024 * 1024,
    )
    scheduler = LogicalScheduler(
        manager.capacities,
        maximum_ready=frontier,
        maximum_running=frontier,
        utc_now_ns=now,
    )
    residents = LogicalResidentPool(scheduler, current_resident_identity, utc_now_ns=now)
    runtime = LogicalRuntime(
        database,
        registry,
        scheduler,
        residents,
        owner,
        _provenance(),
        {},
        StagePolicy(ConnectivityMonitor(database, lambda: str(uuid4()), time_ns)),
        poll_seconds=poll,
        utc_now_ns=now,
    )
    try:
        async with residents.managed(), scheduler.managed(), anyio.create_task_group() as tasks:
            _ = tasks.start_soon(runtime.policy.run)
            _ = tasks.start_soon(runtime.run)
            try:
                yield runtime
            finally:
                tasks.cancel_scope.cancel()
    finally:
        with anyio.CancelScope(shield=True):
            await runtime.aclose()


async def test_default_worker_pool_runs_real_facebook_image_handlers(tmp_path: Path) -> None:
    config = BenchmarkConfig(
        scenario=BenchmarkScenario.HTTP_IMAGES,
        items=2,
        image_width=16,
        image_height=16,
        chunk_delay_ms=0,
    )
    directories = _directories(tmp_path)
    directories.data.mkdir()
    body = await anyio.to_thread.run_sync(_png, config)
    state = _State(config, tmp_path, body, _provenance())
    state.http_gate.set()
    async with Database.managed(directories.database_file, initialize=True) as database:
        definitions = [
            work
            for work in await _images(database, state, 4)
            if work.kind == COLLECT_IMAGE_WORK_KIND
        ]
        await _enqueue_images(database, state, definitions)
        composition = RuntimeComposition(
            directories, state.stateless, state.probe, state.now, state.coordinators
        )
        async with managed_worker_pool(
            database, Path(__file__).resolve().parents[3], composition=composition
        ):
            with anyio.fail_after(8):
                rows = await _terminal(database, tuple(work.identifier for work in definitions))
        await _verify_images(database, state, rows)
        assert all(row["state"] == "completed" for row in rows)
        assert sum(state.calls.values()) == state.closed_http == 2
        assert state.active_http == 0
        assert await _scalar(database, "SELECT count(*) FROM work_stages") == 0
        assert await _scalar(database, "SELECT count(*) FROM resource_permits") == 0
        assert await _scalar(database, "SELECT count(*) FROM logical_request_authorizations") == 2


@pytest.mark.parametrize("initial_dependency", (False, True))
async def test_dependency_parking_frees_tiny_frontier_for_children(
    tmp_path: Path, initial_dependency: bool
) -> None:
    path = tmp_path / "carl.sqlite3"
    owner: ExecutionOwnerLease | None = None
    phases: list[tuple[str, str]] = []
    try:
        async with Database.managed(path, initialize=True) as database:
            owner = ExecutionOwnerLease.acquire(path)
            for identifier in ("parent-a", "parent-b", "parent-c"):
                await _enqueue(database, identifier, payload={"role": "parent"})
            if initial_dependency:
                for identifier in ("parent-a", "parent-b", "parent-c"):
                    await _enqueue(database, f"child-{identifier}", payload={"role": "child"})

            async def phase(
                payload: _Payload, context: StageAttemptContext
            ) -> WaitWork | CompletedWork:
                phases.append((context.work_item_identifier, payload.role))
                if payload.role == "parent" and not initial_dependency:
                    child = f"child-{context.work_item_identifier}"
                    await _enqueue(database, child, payload={"role": "child"})
                    return WaitWork(
                        continuation=StageDefinition(
                            identifier=str(uuid4()),
                            work_item_identifier=context.work_item_identifier,
                            operation_identifier=context.operation_identifier,
                            kind=KIND,
                            payload={"role": "resume"},
                            dependency_work_identifiers=(child,),
                        ),
                        wait_kind=StageWaitKind.DEPENDENCY,
                        progress_wait=ProgressWait(
                            observed_through_revision=await database.work_progress_watermark(),
                            watch=WorkProgressWatch(work_identifiers=(child,)),
                        ),
                        result={"waiting": child},
                    )
                if payload.role == "resume" or (payload.role == "parent" and initial_dependency):
                    assert (await database.work(f"child-{context.work_item_identifier}"))[
                        "state"
                    ] == "completed"
                return CompletedWork(result={"state": "completed", "role": payload.role})

            def initial(work: WorkDefinition, identifier: str, operation: str) -> StageDefinition:
                stage = _stage(work, identifier, operation)
                if initial_dependency and work.identifier.startswith("parent-"):
                    return stage.model_copy(
                        update={"dependency_work_identifiers": (f"child-{work.identifier}",)}
                    )
                return stage

            registry = StageHandlerRegistry(
                (
                    WorkStageAdapter(
                        WorkCapability(kind=KIND, payload_schema_version=1), COMPONENT, initial
                    ),
                ),
                (TypedStageHandler(KIND, 1, _Payload, phase),),
            )
            async with _running(
                database,
                registry,
                owner,
                frontier=1 if initial_dependency else 2,
                poll=30,
            ) as runtime:
                with anyio.fail_after(8):
                    rows = await _terminal(database, ("parent-a", "parent-b", "parent-c"))
                assert all(row["state"] == "completed" and row["attempt"] == 1 for row in rows)
                assert runtime.owner_epoch == 1
                assert len(phases) == (6 if initial_dependency else 9)
            assert await _scalar(database, "SELECT count(*) FROM logical_execution_commands") == 15
            assert await _scalar(database, "SELECT count(*) FROM work_stages") == 0
    finally:
        if owner is not None:
            owner.close()


@pytest.mark.parametrize("cancel", (False, True))
@pytest.mark.parametrize("resident", (False, True))
async def test_restart_resumes_checkpoint_after_physical_shutdown(
    tmp_path: Path, cancel: bool, resident: bool
) -> None:
    path = tmp_path / "carl.sqlite3"
    owner: ExecutionOwnerLease | None = None
    entered = anyio.Event()
    resume = False
    captures: list[str] = []
    clients: list[_Client] = []
    runtime: LogicalRuntime | None = None

    @asynccontextmanager
    async def factory(_incarnation: str) -> AsyncGenerator[_Client]:
        client = _Client()
        clients.append(client)
        try:
            yield client
        finally:
            client.closed = True

    def initial(work: WorkDefinition, identifier: str, operation: str) -> StageDefinition:
        return _stage(work, identifier, operation).model_copy(
            update={
                "resources": (ResourceRequest(name="http"),) if resident else (),
                "resident_session_identifier": "session" if resident else None,
            }
        )

    try:
        async with Database.managed(path, initialize=True) as database:
            owner = ExecutionOwnerLease.acquire(path)
            await _enqueue(database, "work", payload={"role": "capture"})

            async def phase(
                payload: _Payload, context: StageAttemptContext
            ) -> WaitWork | CompletedWork:
                if payload.role == "capture":
                    if resident:
                        assert runtime is not None
                        _ = await runtime.residents.get_or_open("session", factory)
                    captures.append(context.operation_identifier)
                    return WaitWork(
                        continuation=StageDefinition(
                            identifier="publish",
                            work_item_identifier="work",
                            operation_identifier=context.operation_identifier,
                            kind=KIND,
                            payload={"role": "publish"},
                            resources=(ResourceRequest(name="cpu"),),
                            resident_session_identifier="session" if resident else None,
                        ),
                        wait_kind=StageWaitKind.RESOURCE,
                        artifacts=(
                            BytesDraft(
                                identifier="raw",
                                kind=("test",),
                                media_type="text/plain",
                                representation={},
                                content=b"retained response",
                            ),
                        ),
                        result={"state": "captured"},
                    )
                entered.set()
                if resident:
                    assert runtime is not None
                    assert (runtime.residents.peek("session") is None) == resume
                if not resume:
                    await anyio.sleep_forever()
                assert (await database.get_artifact("raw"))[1] == b"retained response"
                return CompletedWork(result={"state": "completed"})

            registry = StageHandlerRegistry(
                (
                    WorkStageAdapter(
                        WorkCapability(kind=KIND, payload_schema_version=1), COMPONENT, initial
                    ),
                ),
                (TypedStageHandler(KIND, 1, _Payload, phase),),
            )
            async with _running(database, registry, owner) as runtime:
                with anyio.fail_after(4):
                    await entered.wait()
                snapshot = await runtime.storage.load("work")
                assert snapshot is not None and snapshot.state == "active"
                operation = snapshot.execution.operation_identifier
                if cancel:
                    _ = await database.cancel_work(
                        "work", reason="test", caller="fixture", requested_at_utc_ns=time_ns()
                    )
                    with anyio.fail_after(4):
                        rows = await _terminal(database, ("work",))
                    assert rows[0]["state"] == "cancelled"
            assert len(captures) == 1
            assert all(client.closed for client in clients)
            if cancel:
                assert (await database.get_artifact("raw"))[1] == b"retained response"
                return
            resume = True
            async with _running(database, registry, owner) as runtime:
                with anyio.fail_after(4):
                    rows = await _terminal(database, ("work",))
                assert rows[0]["state"] == "completed" and rows[0]["attempt"] == 1
                snapshot = await runtime.storage.load("work")
                assert snapshot is not None and snapshot.execution.operation_identifier == operation
                assert runtime.owner_epoch == 2
            assert len(captures) == 1
            assert await _scalar(database, "SELECT count(*) FROM resource_permits") == 0
    finally:
        if owner is not None:
            owner.close()


@pytest.mark.parametrize("command", ("begin_attempt", "begin_attempt_batch", "checkpoint"))
async def test_intake_cancellation_race_keeps_other_work_running(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, command: str
) -> None:
    path = tmp_path / "carl.sqlite3"
    owner: ExecutionOwnerLease | None = None
    try:
        async with Database.managed(path, initialize=True) as database:
            owner = ExecutionOwnerLease.acquire(path)
            await _enqueue(database, "a-cancel")
            await _enqueue(database, "b-keep")

            async def complete(_: _Payload, _context: StageAttemptContext) -> CompletedWork:
                return CompletedWork(result={"state": "completed"})

            def initial(work: WorkDefinition, identifier: str, operation: str) -> StageDefinition:
                stage = _stage(work, identifier, operation)
                if command in {"begin_attempt", "checkpoint"} and work.identifier == "a-cancel":
                    return stage.model_copy(update={"dependency_work_identifiers": ("b-keep",)})
                return stage

            registry = StageHandlerRegistry(
                (
                    WorkStageAdapter(
                        WorkCapability(kind=KIND, payload_schema_version=1), COMPONENT, initial
                    ),
                ),
                (TypedStageHandler(KIND, 1, _Payload, complete),),
            )
            async with _running(database, registry, owner) as runtime:
                original = cast(
                    "Callable[..., Awaitable[object]]", getattr(runtime.storage, command)
                )
                cancelled = False

                async def racing(*args: object, **kwargs: object) -> object:
                    nonlocal cancelled
                    if command == "begin_attempt_batch":
                        identifiers = tuple(
                            item.work for item in cast("tuple[PreparedBeginAttempt, ...]", args[0])
                        )
                    else:
                        identifiers = (
                            kwargs.get("work_item_identifier")
                            if command == "begin_attempt"
                            else cast("LogicalExecution", args[0]).work_item_identifier,
                        )
                    if "a-cancel" in identifiers and not cancelled:
                        cancelled = True
                        _ = await database.cancel_work(
                            "a-cancel",
                            reason="racing intake",
                            caller="fixture",
                            requested_at_utc_ns=NOW,
                        )
                    return await original(*args, **kwargs)

                monkeypatch.setattr(runtime.storage, command, racing)
                with anyio.fail_after(4):
                    rows = await _terminal(database, ("a-cancel", "b-keep"))
                assert [row["state"] for row in rows] == ["cancelled", "completed"]
                assert cancelled
    finally:
        if owner is not None:
            owner.close()


async def test_long_resident_wait_returns_capacity_and_reopens_after_deadline(
    tmp_path: Path,
) -> None:
    path = tmp_path / "carl.sqlite3"
    owner: ExecutionOwnerLease | None = None
    now = NOW
    clients: list[_Client] = []
    incarnations: list[str] = []
    parked = anyio.Event()
    runtime: LogicalRuntime | None = None

    @asynccontextmanager
    async def factory(incarnation: str) -> AsyncGenerator[_Client]:
        client = _Client()
        clients.append(client)
        incarnations.append(incarnation)
        try:
            yield client
        finally:
            client.closed = True
            parked.set()

    def initial(work: WorkDefinition, identifier: str, operation: str) -> StageDefinition:
        return _stage(work, identifier, operation).model_copy(
            update={
                "resources": (ResourceRequest(name="http"),),
                "resident_session_identifier": "session",
            }
        )

    try:
        async with Database.managed(
            path, initialize=True, resource_capacities={"resident_sessions": 1}
        ) as database:
            owner = ExecutionOwnerLease.acquire(path)
            await _enqueue(database, "work", payload={"role": "capture"})

            async def phase(
                payload: _Payload, context: StageAttemptContext
            ) -> WaitWork | CompletedWork:
                assert runtime is not None
                _ = await runtime.residents.get_or_open("session", factory)
                if payload.role == "capture":
                    return WaitWork(
                        continuation=StageDefinition(
                            identifier="resume",
                            work_item_identifier="work",
                            operation_identifier=context.operation_identifier,
                            kind=KIND,
                            payload={"role": "resume"},
                            resources=(ResourceRequest(name="http"),),
                            resident_session_identifier="session",
                            not_before_utc_ns=NOW + 1_000_000_000,
                        ),
                        wait_kind=StageWaitKind.TIME,
                        artifacts=(
                            BytesDraft(
                                identifier="raw",
                                kind=("test",),
                                media_type="text/plain",
                                representation={},
                                content=b"paid capture",
                            ),
                        ),
                        result={"state": "waiting"},
                    )
                assert (await database.get_artifact("raw"))[1] == b"paid capture"
                return CompletedWork(result={"state": "completed"})

            registry = StageHandlerRegistry(
                (
                    WorkStageAdapter(
                        WorkCapability(kind=KIND, payload_schema_version=1), COMPONENT, initial
                    ),
                ),
                (TypedStageHandler(KIND, 1, _Payload, phase),),
            )
            async with _running(database, registry, owner, clock=lambda: now) as runtime:
                runtime.residents.maximum_idle_ns = 10_000_000
                with anyio.fail_after(4):
                    await parked.wait()
                assert len(clients) == 1 and clients[0].closed
                assert runtime.scheduler.occupied.get("resident_sessions", 0) == 0
                await anyio.sleep(0.03)
                assert len(clients) == 1
                now = NOW + 1_000_000_000
                with anyio.fail_after(4):
                    rows = await _terminal(database, ("work",))
                assert rows[0]["state"] == "completed"
            assert len(clients) == 2 and all(client.closed for client in clients)
            assert len(set(incarnations)) == 2
            assert await _scalar(database, "SELECT count(*) FROM work_stages") == 0
    finally:
        if owner is not None:
            owner.close()


async def test_full_frontier_rotates_paid_continuation_for_new_workspace_http(
    tmp_path: Path,
) -> None:
    path = tmp_path / "carl.sqlite3"
    owner: ExecutionOwnerLease | None = None
    held, release = anyio.Event(), anyio.Event()
    captures: list[str] = []
    http_kind = ("test", "logical", "http")

    async def enqueue(database: Database, identifier: str, role: str, workspace: str) -> None:
        kind = KIND if role == "hold" else http_kind
        work = WorkDefinition(
            identifier=identifier,
            kind=kind,
            payload_schema_version=1,
            payload={"role": role},
            deduplication_identity=(identifier,),
            not_before_utc_ns=0,
            scopes=(
                SchedulingScope(kind=SchedulingScopeKind.OVERALL, identity=()),
                SchedulingScope(kind=SchedulingScopeKind.WORK_KIND, identity=kind),
            ),
        )
        _ = await database.enqueue_work(
            work,
            WorkRequester(
                request_identifier=f"request-{identifier}",
                kind=("test",),
                identifier=identifier,
                context={},
                scheduling=SchedulingContext(
                    root_request_identifier=workspace, workspace_identifier=workspace
                ),
            ),
            event_identifier=f"enqueue-{identifier}",
            enqueued_at_utc_ns=NOW,
        )

    def initial(work: WorkDefinition, identifier: str, operation: str) -> StageDefinition:
        stage = _stage(work, identifier, operation)
        if work.kind == KIND:
            return stage.model_copy(update={"resources": (ResourceRequest(name="cpu"),)})
        return stage.model_copy(
            update={
                "resources": (ResourceRequest(name="http"),),
                "network_activity": network_activity_definition(
                    identifier=f"network-{work.identifier}",
                    kind=http_kind,
                    operation_identifier=operation,
                    network_session_identifier=work.identifier,
                    network_path=("test",),
                ),
            }
        )

    try:
        async with Database.managed(
            path, initialize=True, resource_capacities={"cpu": 1}
        ) as database:
            owner = ExecutionOwnerLease.acquire(path)
            await enqueue(database, "holder", "hold", "A")
            await enqueue(database, "paid", "capture", "A")

            async def phase(
                payload: _Payload, context: StageAttemptContext
            ) -> WaitWork | CompletedWork:
                if payload.role == "hold":
                    held.set()
                    await release.wait()
                    return CompletedWork(result={"state": "completed"})
                if payload.role == "publish":
                    assert (await database.get_artifact("paid-raw"))[1] == b"paid capture"
                    return CompletedWork(result={"state": "completed"})
                charge = await database.charge_stage_request(
                    context,
                    request_identity=("fixture", context.work_item_identifier),
                    maximum_attempts=1,
                    now_utc_ns=NOW,
                )
                assert charge is not None and charge.newly_charged
                async with httpx.AsyncClient(
                    transport=httpx.MockTransport(
                        lambda _request: httpx.Response(200, content=b"paid capture")
                    )
                ) as client:
                    body = (await client.get("https://fixture.invalid/image")).content
                captures.append(context.work_item_identifier)
                artifact = BytesDraft(
                    identifier=f"{context.work_item_identifier}-raw",
                    kind=("test",),
                    media_type="text/plain",
                    representation={},
                    content=body,
                )
                if context.work_item_identifier == "paid":
                    return WaitWork(
                        continuation=StageDefinition(
                            identifier="publish-paid",
                            work_item_identifier="paid",
                            operation_identifier=context.operation_identifier,
                            kind=KIND,
                            payload={"role": "publish"},
                            resources=(ResourceRequest(name="cpu"),),
                        ),
                        wait_kind=StageWaitKind.RESOURCE,
                        artifacts=(artifact,),
                        result={"state": "captured"},
                    )
                return CompletedWork(result={"state": "completed"}, artifacts=(artifact,))

            registry = StageHandlerRegistry(
                (
                    WorkStageAdapter(
                        WorkCapability(kind=KIND, payload_schema_version=1),
                        COMPONENT,
                        initial,
                        (ResourceRequest(name="cpu"),),
                    ),
                    WorkStageAdapter(
                        WorkCapability(kind=http_kind, payload_schema_version=1),
                        COMPONENT,
                        initial,
                        (ResourceRequest(name="http"),),
                    ),
                ),
                (TypedStageHandler(KIND, 1, _Payload, phase),),
            )
            async with _running(database, registry, owner, frontier=2) as runtime:
                with anyio.fail_after(4):
                    await held.wait()
                    while not any(
                        task.identifier == "paid"
                        and task.resources == (ResourceRequest(name="cpu"),)
                        for task in runtime.scheduler.ready_tasks
                    ):
                        await anyio.sleep(0.01)
                await enqueue(database, "late", "capture", "B")
                with anyio.fail_after(4):
                    while (await database.work("late"))["state"] != "completed":
                        await anyio.sleep(0.01)
                assert not release.is_set()
                assert captures == ["paid", "late"]
                assert (await database.get_artifact("paid-raw"))[1] == b"paid capture"
                release.set()
                with anyio.fail_after(4):
                    rows = await _terminal(database, ("paid", "holder"))
                assert all(row["state"] == "completed" for row in rows)
                assert len(runtime.entries) <= 2
            assert captures == ["paid", "late"]
            assert (
                await _scalar(database, "SELECT count(*) FROM logical_request_authorizations") == 2
            )
    finally:
        release.set()
        if owner is not None:
            owner.close()


async def test_ready_eviction_keeps_uncertain_request_descriptor_and_receipt(
    tmp_path: Path,
) -> None:
    path = tmp_path / "carl.sqlite3"
    owner: ExecutionOwnerLease | None = None
    try:
        async with Database.managed(path, initialize=True) as database:
            owner = ExecutionOwnerLease.acquire(path)
            await _enqueue(database, "work")
            manager = current_resource_manager()
            assert manager is not None
            scheduler = LogicalScheduler(manager.capacities, maximum_ready=1)
            residents = LogicalResidentPool(scheduler, current_resident_identity)
            registry = StageHandlerRegistry((), ())
            runtime = LogicalRuntime(
                database,
                registry,
                scheduler,
                residents,
                owner,
                _provenance(),
                {},
                StagePolicy(ConnectivityMonitor(database, lambda: str(uuid4()), lambda: NOW)),
                utc_now_ns=lambda: NOW,
            )
            runtime.owner_epoch = 1
            await runtime.storage.activate_owner(runtime.owner_identifier, 1)
            execution = await runtime.storage.begin_attempt(
                work_item_identifier="work",
                operation_identifier="operation",
                token="token",
                owner_identifier=runtime.owner_identifier,
                owner_epoch=1,
                command_identifier="begin",
                component=COMPONENT,
                provenance=_provenance(),
                now_utc_ns=NOW,
            )
            stage = StageDefinition(
                identifier="capture",
                work_item_identifier="work",
                operation_identifier="operation",
                kind=KIND,
                payload={},
                resources=(ResourceRequest(name="http"),),
            )
            descriptor = {
                "stage": stage.model_dump(mode="json"),
                "logical_request": {
                    "request": "paid-intent",
                    "budget": "one-request",
                    "maximum": 1,
                },
            }
            authorization = await runtime.storage.authorize_request(
                execution,
                command_identifier="authorize",
                request_identifier="paid-intent",
                budget_identifier="one-request",
                maximum_attempts=1,
                resume_descriptor=descriptor,
                now_utc_ns=NOW,
            )
            runner = LogicalRunner(
                runtime.storage,
                registry,
                authorization.execution,
                stage,
                SchedulingContext(root_request_identifier="A", workspace_identifier="A"),
                owner,
                NOW,
            )
            entry = _Entry(await database.work_definition("work"), runner, LogicalPhaseHooks())
            runtime.entries["work"] = entry
            scheduler.submit(runtime._scheduled(entry))
            assert await runtime._rotate_ready(
                (ResourceRequest(name="cpu"),),
                SchedulingContext(root_request_identifier="B", workspace_identifier="B"),
            )
            snapshot = await runtime.storage.load("work")
            assert snapshot is not None and snapshot.state == "active"
            assert snapshot.execution == authorization.execution
            assert snapshot.resume_descriptor == descriptor
            assert await _scalar(database, "SELECT count(*) FROM logical_execution_commands") == 2
            assert (
                await _scalar(database, "SELECT count(*) FROM logical_request_authorizations") == 1
            )
            assert (await database.work("work"))["state"] == "leased"
    finally:
        if owner is not None:
            owner.close()


@pytest.mark.parametrize("frontier", (1, 2))
async def test_full_frontier_intake_representation_includes_not_yet_submitted_entry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, frontier: int
) -> None:
    path = tmp_path / "carl.sqlite3"
    captured: list[dict[str, object]] = []

    async def candidates(_database: Database, **options: object) -> tuple[()]:
        captured.append(options)
        return ()

    monkeypatch.setattr(Database, "logical_work_candidates", candidates)
    owner: ExecutionOwnerLease | None = None
    try:
        async with Database.managed(path, initialize=True) as database:
            owner = ExecutionOwnerLease.acquire(path)
            await _enqueue(database, "work")
            manager = current_resource_manager()
            assert manager is not None
            scheduler = LogicalScheduler(manager.capacities, maximum_ready=frontier)
            residents = LogicalResidentPool(scheduler, current_resident_identity)
            registry = StageHandlerRegistry((), ())
            runtime = LogicalRuntime(
                database,
                registry,
                scheduler,
                residents,
                owner,
                _provenance(),
                {},
                StagePolicy(ConnectivityMonitor(database, lambda: str(uuid4()), lambda: NOW)),
                utc_now_ns=lambda: NOW,
            )
            runtime.owner_epoch = 1
            await runtime.storage.activate_owner(runtime.owner_identifier, 1)
            execution = await runtime.storage.begin_attempt(
                work_item_identifier="work",
                operation_identifier="operation",
                token="token",
                owner_identifier=runtime.owner_identifier,
                owner_epoch=1,
                command_identifier="begin",
                component=COMPONENT,
                provenance=_provenance(),
                now_utc_ns=NOW,
            )
            scheduling = SchedulingContext(root_request_identifier="root", workspace_identifier="A")
            stage = StageDefinition(
                identifier="phase",
                work_item_identifier="work",
                operation_identifier="operation",
                kind=KIND,
                payload={},
                resources=(ResourceRequest(name="http"),),
            )
            runner = LogicalRunner(
                runtime.storage, registry, execution, stage, scheduling, owner, NOW
            )
            runtime.entries["work"] = _Entry(
                await database.work_definition("work"), runner, LogicalPhaseHooks()
            )
            # A checkpoint/publication await can leave an entry temporarily
            # outside both scheduler collections. Rotation still counts it.
            assert not scheduler.ready_tasks and not scheduler.running_tasks
            await runtime._prepare_admission()
            assert len(captured) == 1
            assert captured[0]["rotation_only"] is (frontier == 1)
            assert captured[0]["represented_groups"] == (
                ((FairLane.HTTP, scheduling),) if frontier == 1 else ()
            )
            assert captured[0]["limit"] == (8 if frontier == 1 else 1)
    finally:
        if owner is not None:
            owner.close()
