"""One bounded execution owner over a sparse durable request inbox."""

# The runtime owns these database integrations and shared exception formatting.
# pyright: reportPrivateUsage=false

from __future__ import annotations

from collections import Counter
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field, replace
from time import time_ns
from typing import TYPE_CHECKING, cast
from uuid import uuid4

import anyio

from carl.core.acquisition_identity import acquisition_resource_identity_json
from carl.core.executions import ExecutionCancelled, ExecutionFenceError
from carl.core.fair_scheduling import SchedulingContext
from carl.core.json import encode_json
from carl.core.models import CodeProvenance, JsonValue
from carl.core.resources import ResourceRequest
from carl.core.stages import StageAttemptContext, StageDefinition, StageWaitKind
from carl.core.travel_data import TRAVEL_DATA_SETUP_WORK_KIND
from carl.core.work import WorkCancellationRequestedError, WorkCapability, WorkDefinition
from carl.core.work_progress import ProgressWait
from carl.core.worker import FollowOnWork, TerminalFailureWork
from carl.io.connectivity import work_retry_budget
from carl.io.fair_offer import lane_for
from carl.io.local_resources import PhysicalCleanupUncertain, physical_cleanup_uncertain
from carl.io.logical_execution_storage import LogicalExecutionStorage
from carl.io.logical_phase import LogicalPhaseHooks
from carl.io.logical_residents import LogicalResidentPool
from carl.io.logical_runner import LogicalRunner
from carl.io.logical_scheduler import SESSION_POOL_RESOURCE, LogicalScheduler, LogicalTask
from carl.io.logical_status import LogicalStatusPublisher
from carl.io.resident_sessions import ResidentStateLimitExceeded
from carl.io.resource_permits import ResourceLeaseLost
from carl.io.stage_policy import StagePolicy, invalid_initial_stage
from carl.io.stage_publication import StageHandlerResult, StagePublication
from carl.io.stage_workers import StageHandler, StageHandlerRegistry
from carl.io.worker import _exception_shape

if TYPE_CHECKING:
    from apsw import Connection

    from carl.core.executions import LogicalExecution, LogicalExecutionSnapshot
    from carl.io.execution_owner import ExecutionOwnerLease
    from carl.io.logical_execution_storage import PreparedBeginAttempt
    from carl.io.sqlite import Database


@dataclass(slots=True)
class _SafeHandler:
    handler: StageHandler
    database: Database
    residents: LogicalResidentPool
    kind: tuple[str, ...] = field(init=False)
    schema_version: int = field(init=False)

    def __post_init__(self) -> None:
        self.kind = self.handler.kind
        self.schema_version = self.handler.schema_version

    async def execute(self, payload: JsonValue, context: StageAttemptContext) -> StageHandlerResult:
        try:
            result = await self.handler.execute(payload, context)
        except WorkCancellationRequestedError as error:
            raise ExecutionCancelled(str(error)) from error
        except (ExecutionFenceError, ResourceLeaseLost, PhysicalCleanupUncertain):
            raise
        except Exception as error:
            if physical_cleanup_uncertain(error):
                raise
            (checkpoint,) = await self.database.work_progress((context.work_item_identifier,))
            return TerminalFailureWork(
                error={
                    "kind": "unhandled_handler_error",
                    "stage": "handler",
                    "type": type(error).__name__,
                    "exception": _exception_shape(error),
                },
                result=checkpoint["result"],
            )
        session = context.resident_session_identifier
        if session is not None:
            try:
                self.residents.check_retained(session)
            except ResidentStateLimitExceeded:
                # The paid response has already returned. Keep all received
                # evidence in the terminal milestone before closing the client.
                outcome = result.outcome if isinstance(result, StagePublication) else result
                failure = TerminalFailureWork(
                    error={"kind": "resident_state_limit_exceeded"},
                    result=outcome.result,
                    records=outcome.records,
                    artifacts=outcome.artifacts,
                    inputs=outcome.inputs,
                    outputs=outcome.outputs,
                )
                return (
                    StagePublication(failure, result.children)
                    if isinstance(result, StagePublication)
                    else failure
                )
        return result


@dataclass(slots=True)
class _Entry:
    work: WorkDefinition
    runner: LogicalRunner
    hooks: LogicalPhaseHooks
    dependency_ready: bool = False
    sessions: set[str] = field(default_factory=set)
    acquisition_key: tuple[tuple[str, ...], str] | None = None


@dataclass(frozen=True, slots=True)
class _PendingAdmission:
    work: WorkDefinition
    scheduling: SchedulingContext
    snapshot: LogicalExecutionSnapshot | None
    definition: StageDefinition
    command: PreparedBeginAttempt
    acquisition_key: tuple[tuple[str, ...], str] | None


def _updates(
    connection: Connection,
    identifiers: tuple[str, ...],
    waits: tuple[tuple[str, ProgressWait], ...],
    dependencies: tuple[tuple[str, tuple[str, ...]], ...],
) -> tuple[tuple[str, ...], tuple[str, ...], tuple[str, ...]]:
    """One bounded reader handoff for cancellation and in-memory subscriptions."""
    cancelled = tuple(
        cast(str, row[0])
        for row in connection.execute(
            """SELECT work_item_id FROM work_cancellation_requests
               WHERE work_item_id IN (SELECT value FROM json_each(?))""",
            (encode_json(list(identifiers)),),
        )
    )
    woke: list[str] = []
    for identifier, wait in waits:
        # Exact identifiers cover ordinary fan-ins. Consumer groups cover work
        # created after the subscription was built, including shared children.
        row = connection.execute(
            """SELECT 1 FROM work_progress_revisions p
               WHERE p.revision>? AND (
                   p.work_id IN (SELECT value FROM json_each(?)) OR
                   p.work_id IN (
                       SELECT child_work_id FROM work_consumer_edges
                       WHERE parent_work_id=? AND kind_json IN
                           (SELECT json(value) FROM json_each(?)))) LIMIT 1""",
            (
                wait.observed_through_revision,
                encode_json(list(wait.watch.work_identifiers)),
                identifier,
                encode_json([list(kind) for kind in wait.watch.consumer_requester_kinds]),
            ),
        ).fetchone()
        if row is not None:
            woke.append(identifier)
    ready: list[str] = []
    for identifier, required in dependencies:
        row = connection.execute(
            """SELECT count(*) FROM work_items WHERE id IN
               (SELECT value FROM json_each(?)) AND state IN
               ('completed','terminal_failure','cancelled')""",
            (encode_json(list(required)),),
        ).fetchone()
        assert row is not None
        if row[0] == len(required):
            ready.append(identifier)
    return cancelled, tuple(woke), tuple(ready)


def _dependency_deadlines(connection: Connection) -> tuple[tuple[str, int], ...]:
    """Recover only sparse active dependency headers after an owner restart."""
    return tuple(
        (cast(str, row[0]), cast(int, row[1]))
        for row in connection.execute(
            """SELECT wait.work_item_id,
                json_extract(execution.resume_json,'$.stage.dependency_wait_deadline_utc_ns')
            FROM logical_waits wait JOIN logical_executions execution USING(work_item_id)
            WHERE wait.ready=0 AND execution.state='active'
                AND json_type(execution.resume_json,'$.stage.dependency_wait_deadline_utc_ns')='integer'"""
        )
    )


def _wake_dependency_deadlines(connection: Connection, work: tuple[str, ...], now: int) -> None:
    # Readiness is advisory derived metadata; execution ownership, terminal
    # dependencies, and the continuation's own deadline remain fenced at intake.
    connection.execute(
        """UPDATE logical_waits SET ready=1 WHERE ready=0
        AND work_item_id IN (SELECT value FROM json_each(?))
        AND EXISTS(SELECT 1 FROM logical_executions execution
            WHERE execution.work_item_id=logical_waits.work_item_id AND execution.state='active'
                AND json_extract(execution.resume_json,'$.stage.dependency_wait_deadline_utc_ns')<=?)""",
        (encode_json(list(work)), now),
    )


@dataclass
class LogicalRuntime:
    database: Database
    registry: StageHandlerRegistry
    scheduler: LogicalScheduler
    residents: LogicalResidentPool
    owner_identity: ExecutionOwnerLease
    provenance: CodeProvenance
    invocation: dict[str, JsonValue]
    policy: StagePolicy
    durable_phase: Callable[[StageDefinition], bool] | None = None
    dataset_terminal: Callable[[str, str, str], Awaitable[None]] | None = None
    phase_available: Callable[[StageDefinition], bool] | None = None
    # Stages whose network requests are limited by the session pool.
    pooled_stage_kinds: frozenset[tuple[str, ...]] = frozenset()
    eligible_identifiers: tuple[str, ...] | None = None
    utc_now_ns: Callable[[], int] = time_ns
    poll_seconds: float = 0.25
    storage: LogicalExecutionStorage = field(init=False)
    owner_identifier: str = field(default_factory=lambda: str(uuid4()))
    owner_epoch: int = field(default=0, init=False)
    entries: dict[str, _Entry] = field(default_factory=dict, init=False)
    completed_phases: int = field(default=0, init=False)
    _wake: anyio.Event = field(default_factory=anyio.Event, init=False)
    _registry: StageHandlerRegistry = field(init=False)
    _status: LogicalStatusPublisher = field(init=False)
    _datasets: set[str] = field(default_factory=set, init=False)
    _parked_ready: dict[str, int] = field(default_factory=dict, init=False)
    _dependency_deadlines: dict[str, int] = field(default_factory=dict, init=False)
    _intake_phase: int = field(default=0, init=False)
    _acquisitions: dict[tuple[tuple[str, ...], str], str] = field(default_factory=dict, init=False)

    def __post_init__(self) -> None:
        self.scheduler.capacities["dataset_workflows"] = 1
        self.scheduler.on_resources_released = self._physical_resources_released
        self.storage = LogicalExecutionStorage(
            self.database._connections,
            intake=self._intake,
        )
        self._registry = StageHandlerRegistry(
            self.registry.adapters,
            tuple(
                _SafeHandler(handler, self.database, self.residents)
                for handler in self.registry.handlers
            ),
        )
        self._status = LogicalStatusPublisher(self.database._connections)

    async def _intake(self, follow_on: FollowOnWork, now: int) -> object:
        return await self.database.enqueue_work(
            follow_on.definition,
            event_identifier=follow_on.event_identifier,
            enqueued_at_utc_ns=now,
            requester=follow_on.requester,
            holdoff_decisions=follow_on.holdoff_decisions,
        )

    @asynccontextmanager
    async def _scope(
        self, entry: _Entry, runner: LogicalRunner, definition: StageDefinition
    ) -> AsyncGenerator[None]:
        session = definition.resident_session_identifier
        if session is not None:
            self.residents.phase_started(
                runner.execution.work_item_identifier,
                runner.execution.operation_identifier,
                session,
            )
        try:
            async with entry.hooks.scope(runner, definition):
                yield
        finally:
            if session is not None:
                _ = self.residents.phase_finished(
                    runner.execution.work_item_identifier,
                    runner.execution.operation_identifier,
                    session,
                    made_progress=True,
                    now_utc_ns=self.utc_now_ns(),
                )

    def _reserve_resident(self, entry: _Entry) -> bool:
        session = entry.runner.definition.resident_session_identifier
        if session is None:
            return True
        reserved = self.residents.register(
            entry.work.identifier, entry.runner.execution.operation_identifier, session
        )
        if reserved:
            entry.sessions.add(session)
        return reserved

    def _blocked(self, entry: _Entry) -> bool:
        runner = entry.runner
        wait = runner.pending_wait
        return (
            (bool(runner.definition.dependency_work_identifiers) and not entry.dependency_ready)
            or (wait is not None and wait.wait_kind == StageWaitKind.DEPENDENCY)
            or (
                wait is not None
                and wait.wait_kind == StageWaitKind.CONNECTIVITY
                and self.policy.requested > self.policy.generation
            )
            or (
                not self.policy.available
                and any(r.name == "http" for r in runner.definition.resources)
            )
            or runner.definition.not_before_utc_ns > self.utc_now_ns()
            or (self.phase_available is not None and not self.phase_available(runner.definition))
            or not self._reserve_resident(entry)
        )

    def _scheduled(self, entry: _Entry) -> LogicalTask:
        task = entry.runner.scheduled()
        resources = task.resources
        if entry.runner.definition.kind in self.pooled_stage_kinds:
            resources = (*resources, ResourceRequest(name=SESSION_POOL_RESOURCE))
        return replace(
            task,
            resources=resources,
            run=lambda: self._run(entry),
            on_cancel=lambda: self._cancel(entry),
            blocked=self._blocked(entry),
        )

    async def _discard(self, entry: _Entry) -> None:
        # A phase may have removed its resident marker on its terminal path.
        # Registration identity remains the stable work/operation affinity.
        for session in tuple(entry.sessions):
            if self.residents.owns(session):
                await self.residents.unregister(
                    entry.work.identifier, entry.runner.execution.operation_identifier, session
                )
        if entry.work.identifier in self._datasets:
            snapshot = await self.storage.load(entry.work.identifier)
            if snapshot is not None and snapshot.state != "active":
                await self._finish_dataset(
                    entry.work.identifier, snapshot.execution.operation_identifier, snapshot.state
                )
        self._release_acquisition(entry.acquisition_key, entry.work.identifier)
        _ = self.entries.pop(entry.work.identifier, None)
        self._wake.set()

    def _release_acquisition(self, key: tuple[tuple[str, ...], str] | None, work: str) -> None:
        if key is not None and self._acquisitions.get(key) == work:
            del self._acquisitions[key]

    async def _finish_dataset(self, work: str, operation: str, state: str) -> None:
        if self.dataset_terminal is not None:
            await self.dataset_terminal(work, operation, state)
        self.scheduler.release_persistent(f"dataset:{work}")
        self._datasets.remove(work)

    async def _cancel(self, entry: _Entry) -> None:
        self._dependency_deadlines.pop(entry.work.identifier, None)
        await entry.runner.cancel()
        await self._discard(entry)

    async def _run(self, entry: _Entry) -> LogicalTask | None:
        next_task = await entry.runner.run_phase()
        self.completed_phases += 1
        entry.dependency_ready = False
        self._wake.set()
        if next_task is None:
            self._dependency_deadlines.pop(entry.work.identifier, None)
            await self._discard(entry)
            return None
        wait = entry.runner.pending_wait
        if (
            entry.runner.definition.not_before_utc_ns - self.utc_now_ns()
            > self.residents.maximum_idle_ns
        ):
            for session in tuple(entry.sessions):
                if self.residents.owns(session):
                    await self.residents.unregister(
                        entry.work.identifier, entry.runner.execution.operation_identifier, session
                    )
                entry.sessions.discard(session)
        if (
            wait is not None
            and wait.wait_kind == StageWaitKind.DEPENDENCY
            and not entry.runner.definition.retain_resident_during_dependency_wait
        ):
            deadline = entry.runner.definition.dependency_wait_deadline_utc_ns
            if deadline is not None:
                self._dependency_deadlines[entry.work.identifier] = deadline
            # Durable subscriptions do not consume the bounded ready frontier.
            # The inbox query re-admits this continuation after its input
            # revision changes or its deadline expires, leaving room for children.
            await self._discard(entry)
            return None
        return self._scheduled(entry)

    async def _admit(self) -> None:
        generation = self.scheduler.intake_generation
        with self.scheduler.pause_admission():
            await self._prepare_admission()
            self.scheduler.complete_intake_refresh(generation)

    def _physical_resources_released(self) -> None:
        self.scheduler.request_intake_refresh()
        self._wake.set()

    async def _prepare_admission(self) -> None:
        if self._intake_phase != self.completed_phases:
            self._parked_ready.clear()
            self._intake_phase = self.completed_phases
        self._parked_ready = {
            identifier: deadline
            for identifier, deadline in self._parked_ready.items()
            if deadline > self.utc_now_ns()
        }
        room = self.scheduler.maximum_ready - len(self.entries)
        prefill = max(
            16,
            self.scheduler.metadata_count
            + sum(
                self.scheduler.capacities.get(name, 0)
                for name in ("cpu", "http", "analysis", SESSION_POOL_RESOURCE)
            ),
        )
        represented = tuple(
            (lane_for(task.resources), task.scheduling)
            for task in (*self.scheduler.ready_tasks, *self.scheduler.running_tasks)
        )
        if room <= 0:
            # Match _rotate_ready's whole-entry view, including an entry whose
            # next phase is still being checkpointed before scheduler submit.
            represented = tuple(
                (lane_for(entry.runner.definition.resources), entry.runner.scheduling)
                for entry in self.entries.values()
            )
        candidates = await self.database.logical_work_candidates(
            capabilities=tuple(adapter.capability for adapter in self.registry.adapters),
            excluded_identifiers=tuple(
                {
                    *self.entries,
                    *self._parked_ready,
                    *(task.identifier for task in self.scheduler.running_tasks),
                }
            ),
            now_utc_ns=self.utc_now_ns(),
            limit=min(room, prefill, 128) if room > 0 else 8,
            eligible_identifiers=self.eligible_identifiers,
            represented_groups=represented,
            rotation_only=room <= 0,
        )
        # Keep the prefill view stable even if a running owner parks while this
        # batch awaits another short database command. Its durable row protects
        # subsequent reads; this snapshot protects the already-read candidates.
        acquisition_owners = dict(self._acquisitions)
        pending: list[_PendingAdmission] = []

        async def flush() -> None:
            batch = tuple(pending)
            pending.clear()
            await self._admit_prepared(batch)

        try:
            await self._prepare_candidates(candidates, acquisition_owners, pending, flush)
            await flush()
        finally:
            for item in pending:
                self._release_acquisition(item.acquisition_key, item.work.identifier)

    async def _prepare_candidates(
        self,
        candidates: tuple[
            tuple[WorkDefinition, SchedulingContext, LogicalExecutionSnapshot | None], ...
        ],
        acquisition_owners: dict[tuple[tuple[str, ...], str], str],
        pending: list[_PendingAdmission],
        flush: Callable[[], Awaitable[None]],
    ) -> None:
        rotated = False
        for work, scheduling, snapshot in candidates:
            same_owner = (
                snapshot is not None
                and snapshot.execution.owner_identifier == self.owner_identifier
                and snapshot.execution.owner_epoch == self.owner_epoch
            )
            cleanup_only = snapshot is not None and snapshot.cancel_requested
            serial = same_owner or cleanup_only or work.kind == TRAVEL_DATA_SETUP_WORK_KIND
            if serial:
                await flush()
            identity = acquisition_resource_identity_json(work.kind, work.payload)
            acquisition_key = None if identity is None else (work.kind, identity)
            if not cleanup_only and acquisition_key is not None:
                prior = acquisition_owners.get(acquisition_key)
                if prior is not None and prior != work.identifier:
                    continue
            if (
                work.kind == TRAVEL_DATA_SETUP_WORK_KIND
                and work.identifier not in self._datasets
                and self.scheduler.occupied.get("dataset_workflows", 0)
            ):
                continue
            if len(self.entries) + len(pending) >= self.scheduler.maximum_ready:
                await flush()
            if len(self.entries) >= self.scheduler.maximum_ready:
                if rotated:
                    break
                adapter = self.registry.require_adapter(
                    WorkCapability(
                        kind=work.kind, payload_schema_version=work.payload_schema_version
                    )
                )
                resources = adapter.initial_resources or ()
                if snapshot is not None and snapshot.resume_descriptor is not None:
                    resources = LogicalRunner.resume_stage(snapshot).resources
                if not await self._rotate_ready(resources, scheduling):
                    continue
                rotated = True
            if work.kind == TRAVEL_DATA_SETUP_WORK_KIND and work.identifier not in self._datasets:
                if not self.scheduler.reserve_persistent(
                    f"dataset:{work.identifier}", (ResourceRequest(name="dataset_workflows"),)
                ):
                    continue
                self._datasets.add(work.identifier)
            adapter = self.registry.require_adapter(
                WorkCapability(kind=work.kind, payload_schema_version=work.payload_schema_version)
            )
            operation = (
                str(uuid4()) if snapshot is None else snapshot.execution.operation_identifier
            )
            # Stage factories are synchronous descriptions. Build once so an
            # initial dependency is a serial barrier before later claims begin.
            try:
                definition = (
                    LogicalRunner.resume_stage(snapshot)
                    if snapshot is not None and snapshot.resume_descriptor is not None
                    else adapter.initial_stage(work, str(uuid4()), operation)
                )
            except Exception as error:
                definition = invalid_initial_stage(work.identifier, str(uuid4()), operation, error)
            if definition.dependency_work_identifiers and (
                snapshot is None or snapshot.resume_descriptor is None
            ):
                await flush()
                serial = True
            command = None
            if not serial:
                command = self.storage.prepare_begin_attempt(
                    work_item_identifier=work.identifier,
                    operation_identifier=operation,
                    token=str(uuid4()),
                    owner_identifier=self.owner_identifier,
                    owner_epoch=self.owner_epoch,
                    command_identifier=str(uuid4()),
                    component=adapter.component,
                    provenance=self.provenance,
                    invocation=self.invocation,
                    now_utc_ns=self.utc_now_ns(),
                )
            if not cleanup_only and acquisition_key is not None:
                acquisition_owners[acquisition_key] = work.identifier
                self._acquisitions[acquisition_key] = work.identifier
            if command is not None:
                pending.append(
                    _PendingAdmission(
                        work, scheduling, snapshot, definition, command, acquisition_key
                    )
                )
                if len(pending) == 8:
                    await flush()
                continue
            try:
                execution = (
                    snapshot.execution
                    if snapshot is not None and same_owner
                    else await self.storage.begin_attempt(
                        work_item_identifier=work.identifier,
                        operation_identifier=operation,
                        token=str(uuid4()),
                        owner_identifier=self.owner_identifier,
                        owner_epoch=self.owner_epoch,
                        command_identifier=str(uuid4()),
                        component=adapter.component,
                        provenance=self.provenance,
                        invocation=self.invocation,
                        now_utc_ns=self.utc_now_ns(),
                    )
                )
            except ExecutionFenceError:
                if await self._skip_fenced_admission(work, acquisition_key):
                    continue
                raise
            await self._submit_admission(
                work, scheduling, snapshot, execution, definition, acquisition_key
            )

    async def _skip_fenced_admission(
        self, work: WorkDefinition, acquisition_key: tuple[tuple[str, ...], str] | None
    ) -> bool:
        if await self.database.work_cancellation_requested(work.identifier):
            cancelled = await self.storage.load(work.identifier)
            if cancelled is None or cancelled.state != "active":
                if work.identifier in self._datasets:
                    self.scheduler.release_persistent(f"dataset:{work.identifier}")
                    self._datasets.remove(work.identifier)
                self._release_acquisition(acquisition_key, work.identifier)
                return True
        return False

    async def _admit_prepared(self, batch: tuple[_PendingAdmission, ...]) -> None:
        if not batch:
            return
        try:
            try:
                admitted = await self.storage.begin_attempt_batch(
                    tuple(item.command for item in batch)
                )
            except ExecutionFenceError:
                # No batch result is acknowledged before commit. A stale
                # candidate rolls the whole batch back; retry the same commands
                # individually to retain the original cancellation/error order.
                for item in batch:
                    try:
                        (value,) = await self.storage.begin_attempt_batch((item.command,))
                    except ExecutionFenceError:
                        if await self._skip_fenced_admission(item.work, item.acquisition_key):
                            continue
                        raise
                    await self._submit_admission(
                        item.work,
                        item.scheduling,
                        item.snapshot,
                        value.execution,
                        item.definition,
                        item.acquisition_key,
                        retry_budget=(value.outage_attempts, value.retry_budget_start_attempt),
                    )
            else:
                for item, value in zip(batch, admitted, strict=True):
                    await self._submit_admission(
                        item.work,
                        item.scheduling,
                        item.snapshot,
                        value.execution,
                        item.definition,
                        item.acquisition_key,
                        retry_budget=(value.outage_attempts, value.retry_budget_start_attempt),
                    )
        finally:
            for item in batch:
                if item.work.identifier not in self.entries:
                    self._release_acquisition(item.acquisition_key, item.work.identifier)

    async def _submit_admission(
        self,
        work: WorkDefinition,
        scheduling: SchedulingContext,
        snapshot: LogicalExecutionSnapshot | None,
        execution: LogicalExecution,
        definition: StageDefinition,
        acquisition_key: tuple[tuple[str, ...], str] | None,
        *,
        retry_budget: tuple[tuple[int, ...], int] | None = None,
    ) -> None:
        self._dependency_deadlines.pop(work.identifier, None)
        if definition.dependency_work_identifiers and (
            snapshot is None or snapshot.resume_descriptor is None
        ):
            # An initial dependency must not consume the ready frontier
            # needed by its children. The inbox's durable dependency gate
            # re-admits this exact initial phase after they become terminal.
            try:
                _ = await self.storage.checkpoint(
                    execution,
                    command_identifier=str(uuid4()),
                    result=None if snapshot is None else snapshot.result,
                    resume_descriptor={
                        "stage": definition.model_dump(mode="json"),
                        "wait_kind": StageWaitKind.DEPENDENCY.value,
                        "progress_wait": None,
                    },
                    now_utc_ns=self.utc_now_ns(),
                )
            except ExecutionCancelled:
                _ = await self.storage.settle(
                    execution,
                    command_identifier=str(uuid4()),
                    outcome="cancelled",
                    result=None if snapshot is None else snapshot.result,
                    now_utc_ns=self.utc_now_ns(),
                )
                if work.identifier in self._datasets:
                    await self._finish_dataset(
                        work.identifier, execution.operation_identifier, "cancelled"
                    )
            self._wake.set()
            self._release_acquisition(acquisition_key, work.identifier)
            return
        hooks = LogicalPhaseHooks(snapshot=snapshot, utc_now_ns=self.utc_now_ns)
        hooks.outage_attempts, hooks.retry_budget_start_attempt = (
            await work_retry_budget(self.database, work.identifier)
            if retry_budget is None
            else retry_budget
        )
        runner = LogicalRunner(
            self.storage,
            self._registry,
            execution,
            definition,
            scheduling,
            self.owner_identity,
            max(work.not_before_utc_ns, definition.not_before_utc_ns),
            priority=work.priority,
            handler_authorizes_requests=True,
            child_provenance=self.provenance,
            child_invocation=self.invocation,
            utc_now_ns=self.utc_now_ns,
            context_factory=hooks.context,
            durable_phase=self.durable_phase,
            unmetered_resources=self.scheduler.unmetered_resources,
            result_transform=lambda phase, result, kind=work.kind: self.policy.transform_phase(
                kind, phase, result
            ),
            progress_result=None if snapshot is None else snapshot.result,
            progress_initialized=snapshot is not None,
        )
        entry = _Entry(
            work,
            runner,
            hooks,
            dependency_ready=snapshot is not None and bool(definition.dependency_work_identifiers),
            acquisition_key=None
            if snapshot is not None and snapshot.cancel_requested
            else acquisition_key,
        )
        runner.phase_scope = lambda active, phase, current=entry: self._scope(
            current, active, phase
        )
        self.entries[work.identifier] = entry
        if snapshot is not None and snapshot.cancel_requested:
            await self._cancel(entry)
        else:
            self.scheduler.submit(self._scheduled(entry))

    @staticmethod
    def _group(
        resources: tuple[ResourceRequest, ...], scheduling: SchedulingContext
    ) -> tuple[str, str, str]:
        workspace = encode_json(
            ["workspace", scheduling.workspace_identifier]
            if scheduling.workspace_identifier is not None
            else ["root", scheduling.root_request_identifier]
        )
        return lane_for(resources).value, scheduling.service_class.value, workspace

    async def _rotate_ready(
        self, resources: tuple[ResourceRequest, ...], scheduling: SchedulingContext
    ) -> bool:
        """Durably park one unstarted phase to make room for a new fair head."""
        incoming = self._group(resources, scheduling)
        groups = {
            identifier: self._group(entry.runner.definition.resources, entry.runner.scheduling)
            for identifier, entry in self.entries.items()
        }
        counts = Counter(groups.values())
        roots = {
            (
                lane_for(entry.runner.definition.resources),
                entry.runner.scheduling.root_request_identifier,
            )
            for entry in self.entries.values()
        }
        if (
            incoming in counts
            and (lane_for(resources), scheduling.root_request_identifier) in roots
        ):
            return False
        ready = [
            task
            for task in self.scheduler.ready_tasks
            if task.identifier in self.entries and task.identifier not in self._datasets
        ]
        if not ready or len(self._parked_ready) >= self.scheduler.maximum_ready:
            return False
        victim = max(
            ready,
            key=lambda task: (
                counts[groups[task.identifier]],
                task.ready_since_utc_ns,
                task.identifier,
            ),
        )
        if self.scheduler.remove_ready(victim.identifier) is None:
            return False
        entry = self.entries[victim.identifier]
        runner = entry.runner
        snapshot = await self.storage.load(victim.identifier)
        if snapshot is not None and not runner.progress_initialized:
            runner.progress_result = snapshot.result
            runner.progress_initialized = True
        descriptor = None if snapshot is None else snapshot.resume_descriptor
        durable = isinstance(descriptor, dict) and cast("dict[str, JsonValue]", descriptor).get(
            "stage"
        ) == runner.definition.model_dump(mode="json")
        try:
            if snapshot is not None and snapshot.cancel_requested:
                await runner.cancel()
            elif not durable:
                wait = runner.pending_wait
                runner.execution = await self.storage.checkpoint(
                    runner.execution,
                    command_identifier=str(uuid4()),
                    result=runner.progress_result,
                    resume_descriptor={
                        "stage": runner.definition.model_dump(mode="json"),
                        "wait_kind": None if wait is None else wait.wait_kind.value,
                        "progress_wait": None
                        if wait is None or wait.progress_wait is None
                        else wait.progress_wait.model_dump(mode="json"),
                    },
                    now_utc_ns=self.utc_now_ns(),
                )
        except ExecutionCancelled:
            await runner.cancel()
        self._parked_ready[victim.identifier] = self.utc_now_ns() + 1_000_000_000
        await self._discard(entry)
        return True

    async def _reconcile(self) -> None:
        # Idle retirement yields while clients close. Keep ready phases from
        # entering the retired affinity until their blocked state and lifetime
        # reservation have been refreshed below; existing phases keep running.
        with self.scheduler.pause_admission():
            await self._reconcile_paused()

    async def _reconcile_paused(self) -> None:
        now = self.utc_now_ns()
        due = tuple(
            work for work, deadline in self._dependency_deadlines.items() if deadline <= now
        )[:256]
        if due:
            await self.database._connections.run_write(_wake_dependency_deadlines, due, now)
            for work in due:
                self._dependency_deadlines.pop(work, None)
        for work, _operation, session in await self.residents.park_due(
            now_utc_ns=self.utc_now_ns(),
            excluded_work_identifiers=tuple(
                task.identifier for task in self.scheduler.running_tasks
            ),
        ):
            if (entry := self.entries.get(work)) is not None:
                entry.sessions.discard(session)
        entries = tuple(self.entries.values())
        now = self.utc_now_ns()
        for entry in entries:
            deadline = entry.runner.definition.dependency_wait_deadline_utc_ns
            if deadline is not None and deadline <= now:
                entry.runner.pending_wait = None
        waits = tuple(
            (entry.work.identifier, entry.runner.pending_wait.progress_wait)
            for entry in entries
            if entry.runner.pending_wait is not None
            and entry.runner.pending_wait.progress_wait is not None
        )
        dependencies = tuple(
            (entry.work.identifier, entry.runner.definition.dependency_work_identifiers)
            for entry in entries
            if entry.runner.definition.dependency_work_identifiers and not entry.dependency_ready
        )
        cancelled, woke, ready = await self.database._connections.run_read(
            _updates,
            tuple(self.entries),
            waits,
            dependencies,
        )
        for identifier in cancelled:
            await self.scheduler.cancel(identifier)
        for identifier in woke:
            if (entry := self.entries.get(identifier)) is not None:
                entry.runner.pending_wait = None
        for identifier in ready:
            if (entry := self.entries.get(identifier)) is not None:
                entry.dependency_ready = True
        for entry in tuple(self.entries.values()):
            self.scheduler.set_blocked(entry.work.identifier, blocked=self._blocked(entry))

    async def run(self) -> None:
        _ = self.owner_identity.descriptor
        while await self.database.recover_legacy_resources(
            owner_identity=self.owner_identity, now_utc_ns=self.utc_now_ns()
        ):
            await anyio.lowlevel.checkpoint()
        self.owner_epoch = await self.storage.next_epoch()
        await self.storage.activate_owner(self.owner_identifier, self.owner_epoch)
        while await self.database.recover_legacy_execution(
            owner_identity=self.owner_identity,
            owner_identifier=self.owner_identifier,
            owner_epoch=self.owner_epoch,
            now_utc_ns=self.utc_now_ns(),
        ):
            await anyio.lowlevel.checkpoint()
        self._dependency_deadlines = dict(
            await self.database._connections.run_read(_dependency_deadlines)
        )
        await self._status.capture(self)
        while True:
            event = self._wake
            await self._reconcile()
            await self._admit()
            await self._status.capture(self)
            # One shared inbox tick, never one task or timer per queued phase.
            now = self.utc_now_ns()
            deadlines = [
                entry.runner.definition.not_before_utc_ns
                for entry in self.entries.values()
                if entry.runner.definition.not_before_utc_ns > now
            ]
            resident_deadline = self.residents.next_idle_deadline_utc_ns_for(
                excluded_work_identifiers=tuple(
                    task.identifier for task in self.scheduler.running_tasks
                )
            )
            if resident_deadline is not None:
                deadlines.append(resident_deadline)
            deadlines.extend(self._parked_ready.values())
            deadlines.extend(self._dependency_deadlines.values())
            deadlines.extend(
                deadline
                for entry in self.entries.values()
                if entry.runner.pending_wait is not None
                and (deadline := entry.runner.definition.dependency_wait_deadline_utc_ns)
                is not None
                and deadline > now
            )
            delay = (
                self.poll_seconds
                if not deadlines
                else min(self.poll_seconds, max(0, (min(deadlines) - now) / 1_000_000_000))
            )
            with anyio.move_on_after(delay):
                await event.wait()
            self._wake = anyio.Event()

    async def aclose(self) -> None:
        """Release parked coordinator credits after all physical phases have drained."""
        if self.scheduler.running_count:
            raise RuntimeError("Logical phases must drain before retiring workflow capacity")
        if self.scheduler._fatal:
            return
        self._acquisitions.clear()
        self._dependency_deadlines.clear()
        for identifier in tuple(self._datasets):
            self.scheduler.release_persistent(f"dataset:{identifier}")
            self._datasets.remove(identifier)
