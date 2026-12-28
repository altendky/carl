"""Durable progress waits are exercised through the actual production runtime."""

# Fenced fixture publication and bounded ownership inspection are intentional.
# pyright: reportPrivateUsage=false

from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import cast, override
from uuid import uuid4

import anyio
import pytest

from carl import work_runtime
from carl._tests.test_pipeline import _application, _request
from carl._tests.test_production_fairness import _context, _Harness
from carl._tests.test_stage_execution import _COMPONENT
from carl._tests.test_worker import _provenance
from carl.coordinator_stages import build_coordinator_stage_registry
from carl.core.executions import LogicalExecution, LogicalExecutionSnapshot
from carl.core.models import JsonValue, NamedOutput, RecordDraft, StrictModel
from carl.core.pipeline import SEARCH_PIPELINE_WORK_KIND
from carl.core.resources import ResourceRequest
from carl.core.stages import StageAttemptContext, WaitWork
from carl.core.work import SchedulingScope, SchedulingScopeKind, WorkDefinition, WorkRequester
from carl.core.work_progress import WorkProgressWatch
from carl.core.worker import AttemptContext, CompletedWork, RetryWork, WorkOutcome
from carl.io.local_resources import current_local_execution
from carl.io.logical_execution_storage import LogicalExecutionStorage
from carl.io.logical_runtime import LogicalRuntime
from carl.io.sqlite import Database
from carl.io.stage_publication import ChildOperationDraft, StageHandlerResult, StagePublication
from carl.io.stage_workers import StageHandler, StageHandlerRegistry
from carl.io.worker import TypedWorkHandler, WorkHandlerRegistry

pytestmark = pytest.mark.anyio


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


class _Parent(StrictModel):
    children: tuple[str, ...]
    required_revision: int = 0


@dataclass(frozen=True)
class _AsPublication(StageHandler):
    kind: tuple[str, ...]
    schema_version: int
    original: StageHandler

    @override
    async def execute(self, payload: JsonValue, context: StageAttemptContext) -> StageHandlerResult:
        allocation = current_local_execution()
        assert allocation is not None and allocation.requests == (ResourceRequest(name="cpu"),)
        result = await self.original.execute(payload, context)
        if not isinstance(result, WaitWork):
            return result
        witness = RecordDraft(
            identifier="large-watch-witness",
            kind=("test", "progress", "witness"),
            schema_version=1,
            value={"captured": True},
        )
        return StagePublication(
            result,
            (
                ChildOperationDraft(
                    identifier="large-watch-publication",
                    component=_COMPONENT,
                    configuration=None,
                    inputs=(),
                    records=(witness,),
                    artifacts=(),
                    outputs=(NamedOutput(name=("witness",), object_identifier=witness.identifier),),
                    result={"captured": True},
                    started_at_utc="2026-11-02T00:00:00+00:00",
                    ended_at_utc="2026-11-02T00:00:00+00:00",
                    duration_ns=0,
                ),
            ),
        )


@dataclass
class _ProgressRuntime:
    database: Database
    child: _Harness = field(default_factory=_Harness)
    calls: dict[str, list[AttemptContext]] = field(default_factory=dict)
    after_read: Callable[[str], Awaitable[None]] | None = None
    runtime: LogicalRuntime | None = None

    async def parent(self, payload: _Parent, context: AttemptContext) -> WorkOutcome:
        self.calls.setdefault(context.work_item_identifier, []).append(context)
        rows = await self.database.work_progress(payload.children)
        if payload.required_revision:
            ready = all(
                isinstance(row["result"], dict)
                and cast(dict[str, JsonValue], row["result"]).get("revision", 0)
                == payload.required_revision
                for row in rows
            )
        else:
            ready = all(
                row["state"] in {"completed", "terminal_failure", "cancelled"} for row in rows
            )
        if ready:
            record = RecordDraft(
                identifier=f"result-{context.work_item_identifier}",
                kind=("test", "progress", "completed"),
                schema_version=1,
                value={"parent": context.work_item_identifier},
            )
            return CompletedWork(
                records=(record,),
                outputs=(NamedOutput(name=("completed",), object_identifier=record.identifier),),
                result={"state": "completed"},
            )
        if self.after_read is not None:
            await self.after_read(context.work_item_identifier)
        return RetryWork(
            delay_ns=2_000_000_000,
            reason={"kind": "pipeline_continuation"},
            progress_watch=WorkProgressWatch(work_identifiers=payload.children),
            result={"state": "waiting"},
        )

    def install(self, monkeypatch: pytest.MonkeyPatch, directory: Path) -> None:
        self.child.install(monkeypatch, directory)
        monkeypatch.setattr(work_runtime, "build_coordinator_stage_registry", self.registry)
        original = LogicalRuntime._reconcile

        async def reconcile(runtime: LogicalRuntime) -> None:
            self.runtime = runtime
            await original(runtime)

        monkeypatch.setattr(LogicalRuntime, "_reconcile", reconcile)

    async def begin_source(self, identifier: str) -> LogicalExecution:
        assert self.runtime is not None
        snapshot = await self.runtime.storage.load(identifier)
        if (
            snapshot is not None
            and snapshot.state == "active"
            and (
                snapshot.execution.owner_identifier,
                snapshot.execution.owner_epoch,
            )
            == (self.runtime.owner_identifier, self.runtime.owner_epoch)
        ):
            return snapshot.execution
        return await self.runtime.storage.begin_attempt(
            work_item_identifier=identifier,
            operation_identifier=f"operation-{identifier}"
            if snapshot is None
            else snapshot.execution.operation_identifier,
            token=str(uuid4()),
            owner_identifier=self.runtime.owner_identifier,
            owner_epoch=self.runtime.owner_epoch,
            command_identifier=str(uuid4()),
            component=_COMPONENT,
            provenance=_provenance(),
            now_utc_ns=self.child.clock(),
        )

    async def finish_source(self, identifier: str) -> None:
        execution = await self.begin_source(identifier)
        assert self.runtime is not None
        _ = await self.runtime.storage.settle(
            execution,
            command_identifier=str(uuid4()),
            outcome="completed",
            result={"state": "completed"},
            now_utc_ns=self.child.clock(),
        )

    def registry(self, database: Database, legacy: WorkHandlerRegistry) -> StageHandlerRegistry:
        replacement = WorkHandlerRegistry(
            tuple(
                TypedWorkHandler(handler.capability, handler.component, _Parent, self.parent)
                if handler.capability.kind == SEARCH_PIPELINE_WORK_KIND
                else handler
                for handler in legacy.handlers
            )
        )
        return build_coordinator_stage_registry(database, replacement, utc_now_ns=self.child.clock)

    async def enqueue_parent(
        self, identifier: str, *children: str, required_revision: int = 0, root: str | None = None
    ) -> WorkDefinition:
        definition = WorkDefinition(
            identifier=identifier,
            kind=SEARCH_PIPELINE_WORK_KIND,
            payload_schema_version=1,
            payload=_Parent(children=children, required_revision=required_revision).model_dump(
                mode="json"
            ),
            deduplication_identity=(identifier,),
            not_before_utc_ns=0,
            scopes=(
                SchedulingScope(kind=SchedulingScopeKind.OVERALL, identity=()),
                SchedulingScope(
                    kind=SchedulingScopeKind.WORK_KIND, identity=SEARCH_PIPELINE_WORK_KIND
                ),
            ),
        )
        _ = await self.database.enqueue_work(
            definition,
            WorkRequester(
                request_identifier=str(uuid4()),
                kind=("test", "progress", "parent"),
                identifier=identifier,
                context={},
                scheduling=_context(f"workspace-{root or identifier}", root or identifier),
            ),
            event_identifier=str(uuid4()),
            enqueued_at_utc_ns=self.child.clock(),
        )
        return definition


async def _sleeping(database: Database, identifier: str) -> LogicalExecutionSnapshot:
    store = LogicalExecutionStorage(database._connections)
    with anyio.fail_after(15):
        while True:
            snapshot = await store.load(identifier)
            if (
                snapshot is not None
                and isinstance(snapshot.resume_descriptor, dict)
                and snapshot.resume_descriptor.get("wait_kind") == "dependency"
            ):
                return snapshot
            await anyio.sleep(0.01)


async def _terminal(database: Database, identifier: str) -> dict[str, JsonValue]:
    with anyio.fail_after(15):
        while True:
            row = (await database.work_progress((identifier,)))[0]
            if row["state"] not in {"pending", "leased", "cancelling"}:
                return row
            await anyio.sleep(0.01)


def _passes(monkeypatch: pytest.MonkeyPatch, count: int = 4) -> anyio.Event:
    reached = anyio.Event()
    observed = 0
    original = LogicalRuntime._reconcile

    async def recover(dispatcher: LogicalRuntime) -> None:
        nonlocal observed
        await original(dispatcher)
        observed += 1
        if observed >= count:
            reached.set()

    monkeypatch.setattr(LogicalRuntime, "_reconcile", recover)
    return reached


async def test_child_finishing_between_read_and_watch_registration_is_not_lost(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        harness = _ProgressRuntime(database)
        harness.install(monkeypatch, tmp_path)
        _ = await harness.child.enqueue(database, "child", _context("child", "child"))
        _ = await harness.enqueue_parent("parent", "child")
        read, release = anyio.Event(), anyio.Event()

        async def after_read(_identifier: str) -> None:
            read.set()
            await release.wait()

        harness.after_read = after_read
        async with work_runtime.managed_worker_pool(
            database, tmp_path, eligible_identifiers=("parent",)
        ):
            with anyio.fail_after(15):
                await read.wait()
                await harness.finish_source("child")
                release.set()
            assert (await _terminal(database, "parent"))["state"] == "completed"
            calls = harness.calls["parent"]
            assert len(calls) == 2
            assert {context.attempt for context in calls} == {1}
            assert len({context.operation_identifier for context in calls}) == 1
            async with database._connections.reader() as connection:
                assert await (
                    await connection.execute(
                        "SELECT count(*) FROM objects WHERE id='result-parent'"
                    )
                ).fetchone() == (1,)


async def test_unchanged_dependency_does_not_reexecute_or_hold_resources(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        harness = _ProgressRuntime(database)
        harness.install(monkeypatch, tmp_path)
        _ = await harness.child.enqueue(database, "child", _context("child", "child"))
        _ = await harness.enqueue_parent("parent", "child")
        async with work_runtime.managed_worker_pool(
            database, tmp_path, eligible_identifiers=("parent",)
        ):
            snapshot = await _sleeping(database, "parent")
            assert harness.runtime is not None
            async with database._connections.reader() as connection:
                before = await (
                    await connection.execute("SELECT count(*) FROM logical_execution_commands")
                ).fetchone()
            calls = len(harness.calls["parent"])
            passes = _passes(monkeypatch)
            harness.child.clock.advance(60)
            with anyio.fail_after(10):
                await passes.wait()
            assert len(harness.calls["parent"]) == calls == 1
            assert await harness.runtime.storage.load("parent") == snapshot
            async with database._connections.reader() as connection:
                assert (
                    await (
                        await connection.execute("SELECT count(*) FROM logical_execution_commands")
                    ).fetchone()
                    == before
                )
                assert await (
                    await connection.execute("SELECT count(*) FROM resource_permits")
                ).fetchone() == (0,)
            assert harness.runtime.scheduler.occupied == {}
            assert (await database.work("parent"))["attempt"] == 1


async def test_shared_child_wakes_both_canonical_consumer_roots(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        harness = _ProgressRuntime(database)
        harness.install(monkeypatch, tmp_path)
        _ = await harness.child.enqueue(database, "shared", _context("workspace-A", "A"))
        _ = await harness.enqueue_parent("parent-A", "shared", root="A")
        _ = await harness.enqueue_parent("parent-B", "shared", root="B")
        async with work_runtime.managed_worker_pool(
            database, tmp_path, eligible_identifiers=("parent-A", "parent-B")
        ):
            _ = await _sleeping(database, "parent-A")
            _ = await _sleeping(database, "parent-B")
            await harness.finish_source("shared")
            for identifier in ("parent-A", "parent-B"):
                assert (await _terminal(database, identifier))["state"] == "completed"
                assert len(harness.calls[identifier]) == 2
                assert {context.attempt for context in harness.calls[identifier]} == {1}
            assert (await database.work_scheduling("shared")).root_request_identifier == "A"
            assert harness.runtime is not None
            shared = await harness.runtime.storage.load("shared")
            assert shared is not None and shared.execution.attempt == 1


async def test_coalesced_duplicate_checkpoints_wake_once_while_source_stays_leased(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        harness = _ProgressRuntime(database)
        harness.install(monkeypatch, tmp_path)
        _ = await harness.child.enqueue(database, "source", _context("source", "source"))
        _ = await harness.enqueue_parent("parent", "source", required_revision=2)
        async with work_runtime.managed_worker_pool(
            database, tmp_path, eligible_identifiers=("parent",)
        ):
            _ = await _sleeping(database, "parent")
            execution = await harness.begin_source("source")
            assert harness.runtime is not None
            store = harness.runtime.storage
            assert harness.runtime.scheduler.occupied == {}
            blocked, release = anyio.Event(), anyio.Event()
            original = LogicalRuntime._admit

            async def paused_progress(runtime: LogicalRuntime) -> None:
                blocked.set()
                await release.wait()
                await original(runtime)

            monkeypatch.setattr(LogicalRuntime, "_admit", paused_progress)
            with anyio.fail_after(10):
                await blocked.wait()

            async def checkpoint(revision: int) -> None:
                nonlocal execution
                execution = await store.checkpoint(
                    execution,
                    command_identifier=str(uuid4()),
                    result={"revision": revision},
                    resume_descriptor=None,
                    now_utc_ns=harness.child.clock(),
                )

            await checkpoint(1)
            await checkpoint(2)
            revision = await database.work_progress_watermark()
            await checkpoint(2)
            assert await database.work_progress_watermark() == revision
            release.set()
            assert (await _terminal(database, "parent"))["state"] == "completed"
            assert len(harness.calls["parent"]) == 2
            assert (await database.work("source"))["state"] == "leased"
            assert (await database.operation(execution.operation_identifier))["state"] == "started"
            await harness.finish_source("source")


async def test_large_publication_watch_releases_cpu_before_atomic_watch_publication(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(
        tmp_path / "carl.sqlite3", initialize=True, resource_capacities={"cpu": 1}
    ) as database:
        harness = _ProgressRuntime(database)
        harness.install(monkeypatch, tmp_path)
        sources = tuple(f"source-{index:03}" for index in range(300))
        for start in range(0, len(sources), 128):
            async with database.transaction():
                for identifier in sources[start : start + 128]:
                    _ = await harness.child.enqueue(
                        database,
                        identifier,
                        _context("sources", "sources"),
                        kind=("test", "unsupported_source"),
                    )
        _ = await harness.enqueue_parent("parent", *sources)
        original_registry = harness.registry

        def publication_registry(
            database: Database, legacy: WorkHandlerRegistry
        ) -> StageHandlerRegistry:
            registry = original_registry(database, legacy)
            return StageHandlerRegistry(
                tuple(
                    replace(
                        adapter,
                        initial_stage=lambda work, identifier, operation, original=adapter.initial_stage: (
                            original(work, identifier, operation).model_copy(
                                update={"resources": (ResourceRequest(name="cpu"),)}
                            )
                        ),
                        initial_resources=(ResourceRequest(name="cpu"),),
                    )
                    for adapter in registry.adapters
                ),
                tuple(
                    _AsPublication(handler.kind, handler.schema_version, handler)
                    for handler in registry.handlers
                ),
            )

        monkeypatch.setattr(work_runtime, "build_coordinator_stage_registry", publication_registry)
        building, release = anyio.Event(), anyio.Event()
        original_checkpoint = LogicalExecutionStorage.checkpoint

        async def pause_publication(
            store: LogicalExecutionStorage, execution: LogicalExecution, **kwargs: object
        ) -> LogicalExecution:
            published = await cast(
                "Callable[..., Awaitable[LogicalExecution]]", original_checkpoint
            )(store, execution, **kwargs)
            if execution.work_item_identifier == "parent":
                building.set()
                await release.wait()
            return published

        monkeypatch.setattr(LogicalExecutionStorage, "checkpoint", pause_publication)
        async with work_runtime.managed_worker_pool(
            database, tmp_path, eligible_identifiers=("parent",)
        ):
            try:
                with anyio.fail_after(20):
                    await building.wait()
                assert harness.runtime is not None
                assert harness.runtime.scheduler.occupied == {}
                assert len(harness.calls["parent"]) == 1
                assert (await database.get_record("large-watch-witness"))[2] == {"captured": True}
                assert (await database.operation("large-watch-publication"))["state"] == "completed"
                snapshot = await _sleeping(database, "parent")
                assert isinstance(snapshot.resume_descriptor, dict)
                wait = snapshot.resume_descriptor["progress_wait"]
                assert isinstance(wait, dict)
                watch = wait["watch"]
                assert isinstance(watch, dict) and watch["work_identifiers"] == list(sources)
            finally:
                release.set()
            passes = _passes(monkeypatch)
            with anyio.fail_after(10):
                await passes.wait()
            assert len(harness.calls["parent"]) == 1
            assert harness.runtime.scheduler.occupied == {}


async def test_cancelled_consumer_stays_dead_and_restart_recovers_missed_progress(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "carl.sqlite3"
    async with Database.managed(path, initialize=True) as database:
        harness = _ProgressRuntime(database)
        harness.install(monkeypatch, tmp_path)
        _ = await harness.child.enqueue(database, "shared", _context("child", "child"))
        _ = await harness.enqueue_parent("cancelled", "shared")
        _ = await harness.enqueue_parent("survivor", "shared")
        async with work_runtime.managed_worker_pool(
            database, tmp_path, eligible_identifiers=("cancelled", "survivor")
        ):
            _ = await _sleeping(database, "cancelled")
            _ = await _sleeping(database, "survivor")
        _ = await database.cancel_work(
            "cancelled",
            reason="fixture cancel",
            caller="test",
            requested_at_utc_ns=harness.child.clock(),
            include_descendants=False,
        )
        await harness.finish_source("shared")
        original_operation = harness.calls["survivor"][0].operation_identifier
        original_cancelled_calls = len(harness.calls["cancelled"])
    async with Database.managed(path) as database:
        harness.database = database
        async with work_runtime.managed_worker_pool(
            database, tmp_path, eligible_identifiers=("cancelled", "survivor")
        ):
            assert (await _terminal(database, "survivor"))["state"] == "completed"
            assert (await database.work("cancelled"))["state"] == "cancelled"
            assert len(harness.calls["cancelled"]) == original_cancelled_calls
            assert {context.attempt for context in harness.calls["survivor"]} == {1}
            assert {context.operation_identifier for context in harness.calls["survivor"]} == {
                original_operation
            }


def _occurrences(count: int) -> tuple[RecordDraft, ...]:
    return tuple(
        RecordDraft(
            identifier=f"occurrence-{index}",
            kind=("carl", "facebook", "search_listing_occurrence"),
            schema_version=1,
            value={
                "listing_identifier": str(1_000_000_000 + index),
                "search_run_identifier": "run",
                "page_ordinal": 1,
                "edge_index": index,
                "original": {"marketplace_listing_title": f"Scope {index}"},
            },
        )
        for index in range(count)
    )


async def _selected(database: Database, identifier: str, count: int) -> dict[str, JsonValue]:
    with anyio.fail_after(20):
        while True:
            result = (await database.work_progress((identifier,)))[0]["result"]
            if isinstance(result, dict):
                result = cast(dict[str, JsonValue], result)
                if result.get("selected_listings") == count:
                    return result
            await anyio.sleep(0.01)


def _capture_runtime(monkeypatch: pytest.MonkeyPatch) -> list[LogicalRuntime]:
    active: list[LogicalRuntime] = []
    original = LogicalRuntime._reconcile

    async def reconcile(runtime: LogicalRuntime) -> None:
        if not active or active[-1] is not runtime:
            active.append(runtime)
        await original(runtime)

    monkeypatch.setattr(LogicalRuntime, "_reconcile", reconcile)
    return active


async def _begin_search_source(
    database: Database, *, runtime: LogicalRuntime | None = None
) -> tuple[LogicalExecutionStorage, LogicalExecution]:
    identifier = "source"
    kind = ("carl", "facebook", "work", "collect_search")
    await database.enqueue_work(
        WorkDefinition(
            identifier=identifier,
            kind=kind,
            payload_schema_version=1,
            payload={},
            deduplication_identity=(identifier,),
            not_before_utc_ns=0,
            scopes=(
                SchedulingScope(kind=SchedulingScopeKind.OVERALL, identity=()),
                SchedulingScope(kind=SchedulingScopeKind.WORK_KIND, identity=kind),
            ),
        ),
        WorkRequester(
            request_identifier=str(uuid4()), kind=("test",), identifier=identifier, context={}
        ),
        event_identifier=str(uuid4()),
        enqueued_at_utc_ns=0,
    )
    store = LogicalExecutionStorage(database._connections) if runtime is None else runtime.storage
    if runtime is None:
        await store.activate_owner("source-fixture", 1)
    execution = await store.begin_attempt(
        work_item_identifier=identifier,
        operation_identifier="operation-source",
        token=str(uuid4()),
        owner_identifier="source-fixture" if runtime is None else runtime.owner_identifier,
        owner_epoch=1 if runtime is None else runtime.owner_epoch,
        command_identifier=str(uuid4()),
        component=_COMPONENT,
        provenance=_provenance(),
        now_utc_ns=0,
    )
    return store, execution


async def _source_checkpoint(
    store: LogicalExecutionStorage, execution: LogicalExecution, records: tuple[RecordDraft, ...]
) -> LogicalExecution:
    return await store.checkpoint(
        execution,
        command_identifier=str(uuid4()),
        result={"state": "collecting"},
        resume_descriptor=None,
        records=records,
        outputs=tuple(
            NamedOutput(name=("record", record.identifier), object_identifier=record.identifier)
            for record in records
        ),
        now_utc_ns=0,
    )


async def test_partial_page_checkpoint_wakes_actual_pipeline_before_search_terminal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        fixture = _Harness()
        fixture.install(monkeypatch, tmp_path)
        active = _capture_runtime(monkeypatch)
        # The source request exists before the consumer subscribes. Its paused
        # logical attempt is created under the running owner's actual epoch.
        source_store, source = await _begin_search_source(database)
        application = _application(database, tmp_path)
        requested = await application.request_search_pipeline(
            _request("source", stop_after="details")
        )
        async with work_runtime.managed_worker_pool(
            database, tmp_path, eligible_identifiers=(requested.work_identifier,)
        ):
            _ = await _sleeping(database, requested.work_identifier)
            runtime = active[-1]
            source = await runtime.storage.begin_attempt(
                work_item_identifier="source",
                operation_identifier=source.operation_identifier,
                token=str(uuid4()),
                owner_identifier=runtime.owner_identifier,
                owner_epoch=runtime.owner_epoch,
                command_identifier=str(uuid4()),
                component=_COMPONENT,
                provenance=_provenance(),
                now_utc_ns=fixture.clock(),
            )
            assert runtime.scheduler.occupied == {}
            _ = await _source_checkpoint(source_store, source, _occurrences(1))
            _ = await _selected(database, requested.work_identifier, 1)
            assert (await database.work("source"))["state"] == "leased"
            assert (await database.operation(source.operation_identifier))["state"] == "started"
            assert (await database.work(requested.work_identifier))["attempt"] == 1


async def test_retained_more_than_fifty_cards_continue_without_a_future_source_event(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        fixture = _Harness()
        fixture.install(monkeypatch, tmp_path)
        active = _capture_runtime(monkeypatch)
        source_store, source = await _begin_search_source(database)
        _ = await _source_checkpoint(source_store, source, _occurrences(61))
        application = _application(database, tmp_path)
        requested = await application.request_search_pipeline(
            _request(
                "source", stop_after="details", maximum_items=100, maximum_inflight_listings=100
            )
        )
        async with work_runtime.managed_worker_pool(
            database, tmp_path, eligible_identifiers=(requested.work_identifier,)
        ):
            result = await _selected(database, requested.work_identifier, 61)
            assert result["candidates_examined"] == 61
            assert (await database.work("source"))["state"] == "leased"
            assert (await database.work(requested.work_identifier))["attempt"] == 1
            _ = await _sleeping(database, requested.work_identifier)
            assert active[-1].scheduler.occupied == {}
