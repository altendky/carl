"""Fair turns survive runtime stop, cancellation and occupied physical guards."""

# Share only the bounded provider-free production runtime fixture.
# pyright: reportPrivateUsage=false

import os
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from pathlib import Path
from time import time_ns
from uuid import uuid4

import anyio
import httpx
import pytest

from carl import dataset_setup_stages, work_runtime
from carl._tests.test_dataset_setup_stages import _Engine
from carl._tests.test_production_fairness import _context, _Harness, _Phase
from carl.core.dataset_setup import DatasetSetupState
from carl.core.dataset_workflows import DatasetWorkflowBinding
from carl.core.fair_scheduling import SchedulingServiceClass
from carl.core.resources import ResourceRequest
from carl.core.stages import StageAttemptContext
from carl.core.travel import TravelCoordinate
from carl.core.travel_data import TravelDataSetupRequest, travel_data_work
from carl.core.work import WorkRequester
from carl.core.worker import CompletedWork
from carl.io.dataset_setup import DatasetSetupEngine, prepare_dataset_setup
from carl.io.dataset_workflow_files import dataset_workflow_gate
from carl.io.local_resources import LocalExecutionAllocation, current_local_execution
from carl.io.logical_runtime import LogicalRuntime
from carl.io.paths import CarlDirectories
from carl.io.sqlite import Database
from carl.io.stages import stage_manager
from carl.io.travel_data import TravelDataManager

pytestmark = pytest.mark.anyio
_RUNTIMES: dict[Database, LogicalRuntime] = {}
_HOLDERS_READY: dict[Database, anyio.Event] = {}


@pytest.fixture(autouse=True)
def observe_runtime(monkeypatch: pytest.MonkeyPatch) -> None:
    original = LogicalRuntime.run

    async def run(runtime: LogicalRuntime) -> None:
        _RUNTIMES[runtime.database] = runtime
        try:
            if ready := _HOLDERS_READY.get(runtime.database):
                await ready.wait()
            await original(runtime)
        finally:
            _RUNTIMES.pop(runtime.database, None)

    monkeypatch.setattr(LogicalRuntime, "run", run)


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


async def _drain_target(database: Database) -> str | None:
    runtime = _RUNTIMES.get(database)
    drain = None if runtime is None else runtime.scheduler._drain
    return None if drain is None else drain.identifier


async def _wait_drain(database: Database, target: str) -> None:
    with anyio.fail_after(15):
        while await _drain_target(database) != target:
            await anyio.sleep(0.01)


async def _wait_offer(database: Database, identifier: str) -> None:
    with anyio.fail_after(15):
        while True:
            runtime = _RUNTIMES.get(database)
            if runtime is not None and any(
                task.identifier == identifier for task in runtime.scheduler.ready_tasks
            ):
                return
            await anyio.sleep(0.01)


@asynccontextmanager
async def _cpu_holders(database: Database) -> AsyncGenerator[tuple[anyio.Event, ...]]:
    releases = tuple(anyio.Event() for _ in range(3))
    entered = tuple(anyio.Event() for _ in range(3))
    ready = _HOLDERS_READY[database] = anyio.Event()

    async def hold(index: int) -> None:
        while database not in _RUNTIMES:
            await anyio.sleep(0.001)
        scheduler = _RUNTIMES[database].scheduler
        identity = f"fixture-cpu-{index}"
        assert scheduler.reserve_persistent(identity, (ResourceRequest(name="cpu"),))
        try:
            entered[index].set()
            if all(event.is_set() for event in entered):
                ready.set()
            await releases[index].wait()
        finally:
            scheduler.release_persistent(identity)

    async with anyio.create_task_group() as tasks:
        try:
            for index in range(3):
                _ = tasks.start_soon(hold, index)
            if database in _RUNTIMES:
                with anyio.fail_after(10):
                    await ready.wait()
            yield releases
        finally:
            for release in releases:
                release.set()
            _HOLDERS_READY.pop(database, None)


@pytest.mark.parametrize("cancel_target", (False, True))
async def test_unmetered_cpu_labels_allow_weighted_work_and_cancellation_progress(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, cancel_target: bool
) -> None:
    harness = _Harness()
    allocations: dict[str, LocalExecutionAllocation] = {}
    guards: dict[str, int] = {}
    original_phase = harness.phase

    async def tracked_phase(payload: _Phase, context: StageAttemptContext) -> CompletedWork:
        allocation = current_local_execution()
        assert allocation is not None
        request = allocation.requests[0]
        async with allocation.borrow(request.name, request.units):
            guards[context.work_item_identifier] = allocation.borrowed_guard_descriptor(
                request.name, request.units
            )
            allocations[context.work_item_identifier] = allocation
            return await original_phase(payload, context)

    monkeypatch.setattr(harness, "phase", tracked_phase)
    harness.install(monkeypatch, tmp_path)
    async with Database.managed(
        tmp_path / "carl.sqlite3",
        initialize=True,
        resource_capacities={"cpu": 4, "http": 1},
    ) as database:
        _ = await harness.enqueue(
            database, "large", _context("large", "large"), units=4, register=True
        )
        harness.clock.advance(31)
        small = harness.entered["small"] = anyio.Event()
        large = harness.entered["large"] = anyio.Event()
        http = harness.entered["http"] = anyio.Event()
        harness.gates["large"] = anyio.Event()
        harness.gates["small"] = anyio.Event()
        harness.gates["http"] = anyio.Event()
        async with (
            _cpu_holders(database) as releases,
            work_runtime.managed_worker_pool(database, tmp_path),
        ):
            with anyio.fail_after(15):
                await large.wait()
            _ = await harness.enqueue(database, "small", _context("small", "small"), register=True)
            _ = await harness.enqueue(
                database, "http", _context("http", "http"), resource="http", register=True
            )
            with anyio.fail_after(15):
                await small.wait()
                await http.wait()
            scheduler = _RUNTIMES[database].scheduler
            assert "cpu" not in scheduler.capacities
            assert "cpu" in scheduler.unmetered_resources
            assert await _drain_target(database) is None
            assert scheduler.occupied["cpu"] == 8  # Three labels plus four- and one-unit phases.
            assert scheduler.occupied["http"] == 1
            assert allocations["large"].requests == (ResourceRequest(name="cpu", units=4),)
            assert allocations["small"].requests == (ResourceRequest(name="cpu"),)
            assert not any(release.is_set() for release in releases)
            for identifier in ("large", "small", "http"):
                assert allocations[identifier]._active == 1
                _ = os.fstat(guards[identifier])
            if cancel_target:
                _ = await database.cancel_work(
                    "large",
                    reason="fixture cancel",
                    caller="test",
                    requested_at_utc_ns=harness.clock(),
                )
                expected_large_state = "cancelled"
            else:
                harness.gates["large"].set()
                expected_large_state = "completed"
            with anyio.fail_after(15):
                while (await database.work("large"))["state"] != expected_large_state:
                    await anyio.sleep(0.01)
            harness.gates["small"].set()
            harness.gates["http"].set()
            with anyio.fail_after(15):
                while (
                    (await database.work("small"))["state"] != "completed"
                    or (await database.work("http"))["state"] != "completed"
                    or scheduler.occupied.get("cpu", 0) != 3
                    or scheduler.occupied.get("http", 0) != 0
                ):
                    await anyio.sleep(0.01)
            assert await _drain_target(database) is None
            assert not any(release.is_set() for release in releases)
            for allocation in allocations.values():
                assert allocation.closed and allocation._active == 0
                assert not allocation._borrowers


async def test_expired_legacy_guard_blocks_cutover_until_physical_exit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    harness = _Harness()
    harness.install(monkeypatch, tmp_path)
    path = tmp_path / "carl.sqlite3"
    inherited: int | None = None
    try:
        async with Database.managed(
            path, initialize=True, resource_capacities={"cpu": 4}
        ) as database:
            resources = stage_manager(database).resources
            token = str(uuid4())
            async with resources.execution_guard(token, owner="uncertain-child") as guard:
                lease = await database.try_acquire_resource_permit(
                    scope=resources.scope,
                    token=token,
                    owner="uncertain-child",
                    requests=(ResourceRequest(name="cpu"),),
                    capacities=resources.capacities,
                    now_utc_ns=time_ns() - 2_000_000_000,
                    lease_duration_ns=1_000_000_000,
                )
                assert lease is not None and guard.descriptor is not None
                inherited = os.dup(guard.descriptor)
            _ = await harness.enqueue(database, "large", _context("large", "large"), units=4)
            harness.clock.advance(31)
            large = harness.entered["large"] = anyio.Event()
            harness.gates["large"] = anyio.Event()
            with pytest.raises(BaseExceptionGroup) as failure:
                async with work_runtime.managed_worker_pool(database, tmp_path):
                    await anyio.sleep_forever()

            def held_guard(error: BaseException) -> bool:
                return (
                    any(held_guard(child) for child in error.exceptions)
                    if isinstance(error, BaseExceptionGroup)
                    else "Legacy execution guard is still held" in str(error)
                )

            assert held_guard(failure.value)
            assert harness.order == [] and not large.is_set()
            assert (await database.resource_occupancy(resources.scope))["cpu"] == 1

        os.close(inherited)
        inherited = None
        async with (
            Database.managed(path, resource_capacities={"cpu": 4}) as database,
            work_runtime.managed_worker_pool(database, tmp_path),
        ):
            with anyio.fail_after(15):
                await large.wait()
            assert _RUNTIMES[database].scheduler.occupied["cpu"] == 4
            assert await database.resource_occupancy(stage_manager(database).resources.scope) == {}
    finally:
        if inherited is not None:
            os.close(inherited)


async def test_runtime_restart_preserves_readiness_and_bounds_background_turns(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    harness = _Harness(pause_after=3, maximum_running=1)
    harness.install(monkeypatch, tmp_path)
    path = tmp_path / "carl.sqlite3"
    async with Database.managed(path, initialize=True, resource_capacities={"cpu": 1}) as database:
        for index in range(8):
            _ = await harness.enqueue(
                database,
                f"interactive-{index}",
                _context("interactive", "interactive-root", SchedulingServiceClass.INTERACTIVE),
            )
        for index in range(2):
            _ = await harness.enqueue(
                database, f"background-{index}", _context("background", "background-root")
            )
        async with work_runtime.managed_worker_pool(database, tmp_path):
            with anyio.fail_after(15):
                await harness.paused.wait()
            assert all(identifier.startswith("interactive") for identifier in harness.order)
        # The third executor stopped after admission. Its cancelled execution
        # cannot reset the persisted class turn when another runtime opens.
        occupancy = await database.resource_occupancy(stage_manager(database).resources.scope)
        assert occupancy.get("cpu", 0) == 0

    harness.pause_after = 7
    harness.paused = anyio.Event()
    async with (
        Database.managed(path, resource_capacities={"cpu": 1}) as database,
        work_runtime.managed_worker_pool(database, tmp_path),
    ):
        with anyio.fail_after(15):
            await harness.paused.wait()
        assert any(identifier.startswith("background") for identifier in harness.order[3:7])


async def test_foreign_dataset_owner_cannot_offer_a_phantom_cpu_drain(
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
        tmp_path / "carl.sqlite3", initialize=True, resource_capacities={"cpu": 4}
    ) as database:
        engine = _Engine(
            database,
            directories,
            httpx.MockTransport(lambda _: pytest.fail("Blocked workflow must not download")),
        )

        def injected_engine(
            _directories: CarlDirectories, *, manager: TravelDataManager
        ) -> DatasetSetupEngine:
            assert isinstance(manager, TravelDataManager)
            return engine

        monkeypatch.setattr(work_runtime, "DatasetSetupEngine", injected_engine)
        original_prepare = prepare_dataset_setup

        async def frozen_native_phase(
            paths: CarlDirectories,
            request: TravelDataSetupRequest,
            *,
            binding: DatasetWorkflowBinding | None = None,
        ) -> DatasetSetupState:
            state = await original_prepare(
                paths,
                request,
                binding=binding,
                origin=TravelCoordinate(latitude=40, longitude=-75),
            )
            return state.model_copy(update={"phase": "osrm_build"})

        monkeypatch.setattr(dataset_setup_stages, "prepare_dataset_setup", frozen_native_phase)
        owner = _context("A-dataset", "dataset-root")
        work = travel_data_work(
            TravelDataSetupRequest(
                request_identifier="blocked-dataset",
                provider="osrm",
                threads=4,
                activate=False,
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
        with dataset_workflow_gate(directories):
            async with work_runtime.managed_worker_pool(database, tmp_path):
                with anyio.fail_after(15):
                    while True:
                        runtime = _RUNTIMES.get(database)
                        entry = None if runtime is None else runtime.entries.get(work.identifier)
                        if (
                            entry is not None
                            and entry.runner.definition.kind
                            == dataset_setup_stages.OWNED_STAGE_KIND
                        ):
                            break
                        await anyio.sleep(0.01)
                async with _cpu_holders(database):
                    harness.clock.advance(31)
                    entered = harness.entered["unrelated"] = anyio.Event()
                    harness.gates["unrelated"] = anyio.Event()
                    _ = await harness.enqueue(
                        database, "unrelated", _context("Z-other", "other-root")
                    )
                    with anyio.fail_after(15):
                        await entered.wait()
                    assert await _drain_target(database) is None
                    assert engine.phases == []
                    assert _RUNTIMES[database].scheduler.occupied["cpu"] == 4
                    assert (
                        await database.resource_occupancy(stage_manager(database).resources.scope)
                        == {}
                    )
