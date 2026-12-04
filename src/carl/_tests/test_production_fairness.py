"""Fair admission is exercised through the actual managed production dispatcher."""

# Bounded fake phases replace provider work, while ownership/admission stay real.
# pyright: reportPrivateUsage=false

from dataclasses import dataclass, field, replace
from pathlib import Path
from time import time_ns
from typing import cast
from uuid import uuid4

import anyio
import httpx
import pytest

from carl import work_runtime
from carl._tests.test_dataset_setup_logical import _Engine as _LogicalEngine
from carl._tests.test_worker import _provenance
from carl.core.dataset_setup import DatasetSetupState
from carl.core.ebay_items import COLLECT_EBAY_DESCRIPTION_WORK_KIND, COLLECT_EBAY_ITEM_WORK_KIND
from carl.core.facebook_images import COLLECT_IMAGE_WORK_KIND, COLLECT_IMAGE_WORK_SCHEMA_VERSION
from carl.core.fair_scheduling import (
    SchedulingContext,
    SchedulingServiceClass,
)
from carl.core.models import CodeProvenance, JsonValue, StrictModel
from carl.core.resources import ResourceRequest
from carl.core.stages import StageAttemptContext, StageDefinition
from carl.core.travel_data import TravelDataSetupRequest, travel_data_work
from carl.core.work import (
    SchedulingScope,
    SchedulingScopeKind,
    WorkDefinition,
    WorkRequester,
)
from carl.core.worker import CompletedWork
from carl.ebay_item_workers import EbayItemWorkerDependencies
from carl.ebay_session_stages import EbaySessionStageDependencies
from carl.facebook_session_stages import FacebookSessionStageDependencies
from carl.facebook_stateless_stages import FacebookStatelessStageDependencies
from carl.io.dataset_setup import DatasetSetupEngine
from carl.io.dataset_workflow_owner import DatasetWorkflowOwner
from carl.io.execution_owner import ExecutionOwnerBusy
from carl.io.local_resources import current_local_execution
from carl.io.logical_phase import current_logical_phase
from carl.io.logical_runner import LogicalRunner
from carl.io.logical_runtime import LogicalRuntime
from carl.io.paths import CarlDirectories
from carl.io.sqlite import Database
from carl.io.stage_workers import StageHandlerRegistry, TypedStageHandler
from carl.io.travel_data import TravelDataManager
from carl.session_stages import build_session_stage_registry
from carl.stateless_stages import build_stateless_stage_registry

pytestmark = pytest.mark.anyio
_PHASE = ("test", "fairness", "phase")


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


@dataclass
class _Clock:
    offset_ns: int = 0

    def __call__(self) -> int:
        # Advance aging deliberately while ordinary short admission cooldowns
        # still become eligible during the actual runtime's polling loop.
        return time_ns() + self.offset_ns

    def advance(self, seconds: int) -> None:
        self.offset_ns += seconds * 1_000_000_000


class _Phase(StrictModel):
    work_identifier: str


def _context(
    workspace: str,
    root: str,
    service_class: SchedulingServiceClass = SchedulingServiceClass.BACKGROUND,
) -> SchedulingContext:
    return SchedulingContext(
        root_request_identifier=root, workspace_identifier=workspace, service_class=service_class
    )


@dataclass
class _Harness:
    clock: _Clock = field(default_factory=_Clock)
    order: list[str] = field(default_factory=list)
    owners: dict[str, SchedulingContext] = field(default_factory=dict)
    gates: dict[str, anyio.Event] = field(default_factory=dict)
    entered: dict[str, anyio.Event] = field(default_factory=dict)
    pause_after: int | None = None
    maximum_running: int | None = None
    paused: anyio.Event = field(default_factory=anyio.Event)
    resume: anyio.Event = field(default_factory=anyio.Event)
    runtimes: list[LogicalRuntime] = field(default_factory=list)
    admitted: list[tuple[str, SchedulingContext, tuple[ResourceRequest, ...]]] = field(
        default_factory=list
    )

    def initial(self, work: WorkDefinition, identifier: str, operation: str) -> StageDefinition:
        assert isinstance(work.payload, dict)
        payload = cast(dict[str, JsonValue], work.payload)
        resource, units = payload.get("resource", "cpu"), payload.get("units", 1)
        assert isinstance(resource, str) and isinstance(units, int)
        return StageDefinition(
            identifier=identifier,
            work_item_identifier=work.identifier,
            operation_identifier=operation,
            kind=_PHASE,
            payload=_Phase(work_identifier=work.identifier).model_dump(mode="json"),
            resources=(ResourceRequest(name=resource, units=units),),
        )

    async def phase(self, payload: _Phase, context: StageAttemptContext) -> CompletedWork:
        assert payload.work_identifier == context.work_item_identifier
        logical, allocation = current_logical_phase(), current_local_execution()
        assert logical is not None and allocation is not None
        self.admitted.append(
            (
                payload.work_identifier,
                cast(LogicalRunner, logical.runner).scheduling,
                allocation.requests,
            )
        )
        self.order.append(payload.work_identifier)
        event = self.entered.get(payload.work_identifier)
        if event is not None:
            event.set()
        if self.pause_after is not None and len(self.order) == self.pause_after:
            self.paused.set()
            await self.resume.wait()
        gate = self.gates.get(payload.work_identifier)
        if gate is not None:
            await gate.wait()
        return CompletedWork(result={"completed": payload.work_identifier})

    def install(self, monkeypatch: pytest.MonkeyPatch, root: Path) -> None:
        def build(
            *, facebook: FacebookStatelessStageDependencies, ebay: EbayItemWorkerDependencies
        ) -> StageHandlerRegistry:
            original = build_stateless_stage_registry(facebook=facebook, ebay=ebay)
            return StageHandlerRegistry(
                tuple(
                    replace(
                        adapter,
                        initial_stage=self.initial,
                        initial_resources=(
                            ResourceRequest(
                                name="http"
                                if adapter.capability.kind == COLLECT_EBAY_DESCRIPTION_WORK_KIND
                                else "cpu"
                            ),
                        ),
                    )
                    if adapter.capability.kind
                    in (COLLECT_IMAGE_WORK_KIND, COLLECT_EBAY_DESCRIPTION_WORK_KIND)
                    else adapter
                    for adapter in original.adapters
                ),
                (*original.handlers, TypedStageHandler(_PHASE, 1, _Phase, self.phase)),
            )

        async def provenance(_root: Path) -> CodeProvenance:
            return _provenance()

        monkeypatch.setattr(work_runtime, "build_stateless_stage_registry", build)
        monkeypatch.setattr(work_runtime, "collect_code_provenance_async", provenance)
        monkeypatch.setattr(work_runtime, "time_ns", self.clock)
        reconcile = LogicalRuntime._reconcile

        async def observe(runtime: LogicalRuntime) -> None:
            if not self.runtimes or self.runtimes[-1] is not runtime:
                # Serial fairness assertions need a callback bound now that
                # production CPU phases are intentionally unmetered.
                if self.maximum_running is not None:
                    runtime.scheduler.maximum_running = self.maximum_running
                self.runtimes.append(runtime)
            await reconcile(runtime)

        monkeypatch.setattr(LogicalRuntime, "_reconcile", observe)
        monkeypatch.setattr(
            work_runtime,
            "user_directories",
            lambda: CarlDirectories(
                config=root / "config",
                data=root,
                cache=root / "cache",
                state=root / "state",
                runtime=root / "runtime",
            ),
        )

    async def enqueue(
        self,
        database: Database,
        identifier: str,
        scheduling: SchedulingContext,
        *,
        priority: int = 0,
        resource: str = "cpu",
        units: int = 1,
        register: bool = False,
        kind: tuple[str, ...] = COLLECT_IMAGE_WORK_KIND,
    ) -> WorkDefinition:
        if resource == "http" and kind == COLLECT_IMAGE_WORK_KIND:
            kind = COLLECT_EBAY_DESCRIPTION_WORK_KIND
        schema = COLLECT_IMAGE_WORK_SCHEMA_VERSION if kind == COLLECT_IMAGE_WORK_KIND else 1
        definition = WorkDefinition(
            identifier=identifier,
            kind=kind,
            payload_schema_version=schema,
            payload={"resource": resource, "units": units},
            deduplication_identity=(identifier,),
            priority=priority,
            not_before_utc_ns=0,
            scopes=(
                SchedulingScope(kind=SchedulingScopeKind.OVERALL, identity=()),
                SchedulingScope(kind=SchedulingScopeKind.WORK_KIND, identity=kind),
            ),
        )
        result = await database.enqueue_work(
            definition,
            WorkRequester(
                request_identifier=str(uuid4()),
                kind=("test", "fairness"),
                identifier=scheduling.root_request_identifier,
                context={},
                scheduling=scheduling,
            ),
            event_identifier=str(uuid4()),
            enqueued_at_utc_ns=self.clock(),
        )
        assert result.created
        self.owners[identifier] = scheduling
        # Compatibility flag for shared fixtures; the single owner creates no legacy stages.
        _ = register
        return definition


async def _wait_count(harness: _Harness, count: int) -> None:
    with anyio.fail_after(15):
        while len(harness.order) < count:
            await anyio.sleep(0.01)


async def _class_failure_state(database: Database, harness: _Harness) -> dict[str, object]:
    result: dict[str, object] = {"order": list(harness.order)}
    if harness.runtimes:
        scheduler = harness.runtimes[-1].scheduler
        result["occupied"] = scheduler.occupied
        result["ready"] = [task.identifier for task in scheduler.ready_tasks]
    _ = database
    return result


async def test_late_workspace_progress_is_independent_of_ten_thousand_old_children(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    harness = _Harness(maximum_running=1)
    harness.install(monkeypatch, tmp_path)
    async with Database.managed(
        tmp_path / "carl.sqlite3", initialize=True, resource_capacities={"cpu": 1}
    ) as database:
        owner_a = _context("workspace-A", "root-A")
        _ = await harness.enqueue(database, "A-00000", owner_a)
        # Clone only the fixture's pending definitions and canonical ownership
        # in one transaction. Runtime selection and every actual claim remain
        # production code; no 10,000 fixture-side enqueue commits are needed.
        async with database._connections.writer() as connection:
            _ = await connection.execute(
                """WITH RECURSIVE children(n) AS (
                    VALUES(1) UNION ALL SELECT n+1 FROM children WHERE n<9999
                ) INSERT INTO work_items (
                    id,kind_parts_json,payload_schema_version,payload_json,
                    acquisition_resource_identity_json,deduplication_identity_json,
                    state,priority,eligible_at_utc_ns,created_at_utc_ns,attempt
                ) SELECT printf('A-%05d',n),w.kind_parts_json,w.payload_schema_version,
                    w.payload_json,NULL,json_array(printf('A-%05d',n)),
                    'pending',w.priority,w.eligible_at_utc_ns,w.created_at_utc_ns,0
                    FROM children CROSS JOIN work_items w WHERE w.id='A-00000'"""
            )
            _ = await connection.execute(
                """INSERT INTO work_scopes SELECT w.id,s.scope_kind,s.scope_identity_json
                    FROM work_items w CROSS JOIN work_scopes s
                    WHERE w.id LIKE 'A-%' AND w.id!='A-00000' AND s.work_item_id='A-00000'"""
            )
            _ = await connection.execute(
                """INSERT INTO work_scheduling
                    SELECT w.id,s.root_request_identifier,s.workspace_key,
                        s.service_class,s.scheduling_json
                    FROM work_items w CROSS JOIN work_scheduling s
                    WHERE w.id LIKE 'A-%' AND w.id!='A-00000' AND s.work_item_id='A-00000'"""
            )
        first = harness.entered["A-00000"] = anyio.Event()
        release = harness.gates["A-00000"] = anyio.Event()
        late = harness.entered["B-late"] = anyio.Event()
        harness.gates["B-late"] = anyio.Event()
        async with work_runtime.managed_worker_pool(database, tmp_path):
            with anyio.fail_after(15):
                await first.wait()
                _ = await harness.enqueue(database, "B-late", _context("workspace-B", "root-B"))
                # CPU releases do not invalidate intake when CPU is unmetered.
                # Establish the late workspace's bounded discovery separately
                # before checking the next observed fair dispatch turns.
                while not any(
                    task.identifier == "B-late"
                    for task in harness.runtimes[-1].scheduler.ready_tasks
                ):
                    await anyio.sleep(0.01)
                release.set()
                await late.wait()
            # One old child may already have an equally recent root turn. A
            # further 9,998 siblings add no scheduling weight or payload reads.
            assert harness.order.index("B-late") <= 2
            assert len(harness.order) <= 3


async def test_sustained_interactive_load_preserves_background_turn_bound(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    harness = _Harness(pause_after=8, maximum_running=1)
    harness.install(monkeypatch, tmp_path)
    async with Database.managed(
        tmp_path / "carl.sqlite3", initialize=True, resource_capacities={"cpu": 1}
    ) as database:
        for index in range(12):
            _ = await harness.enqueue(
                database,
                f"interactive-{index:02}",
                _context("interactive", "interactive-root", SchedulingServiceClass.INTERACTIVE),
            )
        for index in range(4):
            _ = await harness.enqueue(
                database, f"background-{index:02}", _context("background", "background-root")
            )
        async with work_runtime.managed_worker_pool(database, tmp_path):
            with anyio.fail_after(15):
                await harness.paused.wait()
            classes = [harness.owners[identifier].service_class for identifier in harness.order]
            assert classes.count(SchedulingServiceClass.INTERACTIVE) == 6, (
                await _class_failure_state(database, harness)
            )
            assert classes.count(SchedulingServiceClass.BACKGROUND) == 2, (
                await _class_failure_state(database, harness)
            )
            assert all(
                SchedulingServiceClass.BACKGROUND in classes[start : start + 4]
                for start in range(5)
            ), await _class_failure_state(database, harness)


async def test_second_execution_pool_is_rejected_while_single_owner_preserves_background_turn(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    harness = _Harness(pause_after=4, maximum_running=1)
    harness.install(monkeypatch, tmp_path)
    async with Database.managed(
        tmp_path / "carl.sqlite3", initialize=True, resource_capacities={"cpu": 1}
    ) as database:
        interactive = _context(
            "interactive", "interactive-root", SchedulingServiceClass.INTERACTIVE
        )
        for identifier in ("interactive-0", "interactive-1", "interactive-2", "interactive-3"):
            _ = await harness.enqueue(database, identifier, interactive)
        _ = await harness.enqueue(
            database, "background-runtime", _context("background", "background-root")
        )
        async with work_runtime.managed_worker_pool(database, tmp_path):
            with anyio.fail_after(15):
                await harness.paused.wait()
            with pytest.raises(ExecutionOwnerBusy):
                async with work_runtime.managed_worker_pool(database, tmp_path):
                    raise AssertionError("A second pool entered the same manager")
            async with Database.managed(database.path) as requester:
                with pytest.raises(ExecutionOwnerBusy):
                    async with work_runtime.managed_worker_pool(requester, tmp_path):
                        raise AssertionError("A second database manager started execution")
            assert harness.order[:3] == ["interactive-0", "interactive-1", "interactive-2"]
            assert harness.order[3] == "background-runtime"


async def test_workspace_and_root_round_robin_then_spare_turns_are_borrowed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    harness = _Harness(pause_after=8, maximum_running=1)
    harness.install(monkeypatch, tmp_path)
    async with Database.managed(
        tmp_path / "carl.sqlite3", initialize=True, resource_capacities={"cpu": 1}
    ) as database:
        for root in range(4):
            for child in range(2):
                _ = await harness.enqueue(
                    database, f"A-{root}-{child}", _context("workspace-A", f"A-root-{root}")
                )
        for child in range(4):
            _ = await harness.enqueue(database, f"B-{child}", _context("workspace-B", "B-root"))
        async with work_runtime.managed_worker_pool(database, tmp_path):
            with anyio.fail_after(15):
                await harness.paused.wait()
            first = [harness.owners[identifier] for identifier in harness.order]
            assert [owner.workspace_identifier for owner in first].count("workspace-A") == 4
            assert [owner.workspace_identifier for owner in first].count("workspace-B") == 4
            assert {
                owner.root_request_identifier
                for owner in first
                if owner.workspace_identifier == "workspace-A"
            } == {f"A-root-{index}" for index in range(4)}
            harness.resume.set()
            await _wait_count(harness, 12)
            assert all(
                harness.owners[identifier].workspace_identifier == "workspace-A"
                for identifier in harness.order[8:]
            )


async def test_aged_low_priority_work_precedes_unaged_high_priority_in_same_root(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    harness = _Harness(pause_after=1, maximum_running=1)
    harness.install(monkeypatch, tmp_path)
    async with Database.managed(
        tmp_path / "carl.sqlite3", initialize=True, resource_capacities={"cpu": 1}
    ) as database:
        owner = _context("workspace", "root")
        _ = await harness.enqueue(database, "old-low", owner, priority=-100, register=True)
        harness.clock.advance(31)
        _ = await harness.enqueue(database, "new-high", owner, priority=10**9)
        async with work_runtime.managed_worker_pool(database, tmp_path):
            with anyio.fail_after(15):
                await harness.paused.wait()
            assert harness.order == ["old-low"]


async def test_shared_child_keeps_one_turn_and_first_owner_through_cancellation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    harness = _Harness(pause_after=2, maximum_running=1)
    harness.install(monkeypatch, tmp_path)
    async with Database.managed(
        tmp_path / "carl.sqlite3", initialize=True, resource_capacities={"cpu": 1}
    ) as database:
        first = _context("workspace-A", "first-owner")
        attached = _context("workspace-B", "attached", SchedulingServiceClass.INTERACTIVE)
        child = await harness.enqueue(database, "shared", first)
        for index in range(20):
            attachment = await database.enqueue_work(
                child.model_copy(update={"identifier": f"unused-attachment-{index}"}),
                WorkRequester(
                    request_identifier=str(uuid4()),
                    kind=("test", "attachment"),
                    identifier=attached.root_request_identifier,
                    context={},
                    scheduling=attached,
                ),
                event_identifier=str(uuid4()),
                enqueued_at_utc_ns=harness.clock(),
            )
            assert not attachment.created
        _ = await harness.enqueue(database, "other", _context("workspace-C", "other"))
        entered = harness.entered["shared"] = anyio.Event()
        harness.gates["shared"] = anyio.Event()
        async with work_runtime.managed_worker_pool(database, tmp_path):
            with anyio.fail_after(15):
                await entered.wait()
                _ = await database.cancel_work(
                    "shared",
                    reason="fixture cancel",
                    caller="test",
                    requested_at_utc_ns=harness.clock(),
                )
                await harness.paused.wait()
            assert sorted(harness.order) == ["other", "shared"]
            cancelled = await database.work("shared")
            assert cancelled["state"] == "cancelled"
            shared = [entry for entry in harness.admitted if entry[0] == "shared"]
            assert len(shared) == 1
            assert shared[0][1] == first
            assert await database.work_scheduling("shared") == first


async def test_resident_actor_claim_and_phase_use_the_canonical_shared_scope(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    harness = _Harness(pause_after=1)
    harness.install(monkeypatch, tmp_path)

    def build(
        *, facebook: FacebookSessionStageDependencies, ebay: EbaySessionStageDependencies
    ) -> StageHandlerRegistry:
        original = build_session_stage_registry(facebook=facebook, ebay=ebay)

        def initial(work: WorkDefinition, identifier: str, operation: str) -> StageDefinition:
            return harness.initial(work, identifier, operation).model_copy(
                update={"resident_session_identifier": work.identifier}
            )

        return StageHandlerRegistry(
            tuple(
                replace(
                    adapter, initial_stage=initial, initial_resources=(ResourceRequest(name="cpu"),)
                )
                if adapter.capability.kind == COLLECT_EBAY_ITEM_WORK_KIND
                else adapter
                for adapter in original.adapters
            ),
            original.handlers,
        )

    monkeypatch.setattr(work_runtime, "build_session_stage_registry", build)
    async with Database.managed(
        tmp_path / "carl.sqlite3", initialize=True, resource_capacities={"cpu": 1}
    ) as database:
        owner = _context("workspace", "resident-owner", SchedulingServiceClass.INTERACTIVE)
        _ = await harness.enqueue(database, "resident", owner, kind=COLLECT_EBAY_ITEM_WORK_KIND)
        async with work_runtime.managed_worker_pool(database, tmp_path):
            with anyio.fail_after(15):
                await harness.paused.wait()
            runtime = harness.runtimes[-1]
            assert runtime.residents.owns("resident") and runtime.residents.active_count == 1
            assert harness.admitted == [("resident", owner, (ResourceRequest(name="cpu"),))]
            occupancy = runtime.scheduler.occupied
            assert occupancy["cpu"] == 1 and occupancy["resident_sessions"] == 1


class _CompetitionEngine(_LogicalEngine):
    def __init__(self, directories: CarlDirectories, transport: httpx.AsyncBaseTransport):
        super().__init__(directories, transport=transport)
        self.verify_started, self.verify_release = anyio.Event(), anyio.Event()
        self.turns: list[tuple[str, SchedulingContext, tuple[ResourceRequest, ...]]] = []

    async def step(
        self, owner: DatasetWorkflowOwner, state: DatasetSetupState
    ) -> DatasetSetupState:
        logical, allocation = current_logical_phase(), current_local_execution()
        assert logical is not None and allocation is not None
        self.turns.append(
            (state.phase, cast(LogicalRunner, logical.runner).scheduling, allocation.requests)
        )
        if state.phase == "capture_verify":
            self.verify_started.set()
            await self.verify_release.wait()
        return await super().step(owner, state)


async def test_owned_dataset_http_and_cpu_claims_share_runtime_fairness(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    harness = _Harness()
    harness.install(monkeypatch, tmp_path)
    directories = CarlDirectories(
        config=tmp_path / "config",
        data=tmp_path,
        cache=tmp_path / "cache",
        state=tmp_path / "state",
        runtime=tmp_path / "runtime",
    )
    async with Database.managed(
        tmp_path / "carl.sqlite3", initialize=True, resource_capacities={"cpu": 1, "http": 1}
    ) as database:
        calls = 0

        async def wire(_request: httpx.Request) -> httpx.Response:
            nonlocal calls
            calls += 1
            return httpx.Response(200, content=b"fixture source data")

        engine = _CompetitionEngine(directories, httpx.MockTransport(wire))

        def injected_engine(
            _directories: CarlDirectories, *, manager: TravelDataManager
        ) -> DatasetSetupEngine:
            assert isinstance(manager, TravelDataManager)
            return engine

        monkeypatch.setattr(work_runtime, "DatasetSetupEngine", injected_engine)
        owner = _context("workspace", "dataset-owner", SchedulingServiceClass.INTERACTIVE)
        work = travel_data_work(
            TravelDataSetupRequest(
                request_identifier="dataset", provider="geonames", activate=False
            )
        )
        _ = await database.enqueue_work(
            work,
            WorkRequester(
                request_identifier=str(uuid4()),
                kind=("test", "dataset"),
                identifier=owner.root_request_identifier,
                context={},
                scheduling=owner,
            ),
            event_identifier=str(uuid4()),
            enqueued_at_utc_ns=harness.clock(),
        )
        async with work_runtime.managed_worker_pool(database, tmp_path):
            with anyio.fail_after(15):
                await engine.verify_started.wait()
            assert calls == 1
            assert {request.name for _, _, resources in engine.turns for request in resources} >= {
                "http",
                "cpu",
            }
            assert all(scheduling == owner for _, scheduling, _ in engine.turns)
            runtime = harness.runtimes[-1]
            assert runtime.scheduler.occupied["cpu"] == 1
            other = harness.entered["ordinary-http"] = anyio.Event()
            await harness.enqueue(
                database, "ordinary-http", _context("other", "other"), resource="http"
            )
            with anyio.fail_after(15):
                await other.wait()
            engine.verify_release.set()
            with anyio.fail_after(15):
                while (await database.work(work.identifier))["state"] != "completed":
                    await anyio.sleep(0.01)
            assert calls == 1
