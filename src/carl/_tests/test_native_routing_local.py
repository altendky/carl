"""Warm engines use the local persistent budget without touching the resource ledger."""

# Inspect physical owner state and replace only the native process with an offline fixture.
# pyright: reportPrivateUsage=false

from pathlib import Path
from time import time_ns

import anyio
import pytest

from carl._tests.test_native_routing_pool import DESTINATION, ORIGIN, _dataset, _Factory, _until
from carl.core.fair_scheduling import SchedulingContext
from carl.core.resources import ResourceRequest
from carl.io.local_resources import (
    LocalExecutionAllocation,
    PhysicalCleanupUncertain,
    local_execution_resources,
)
from carl.io.logical_scheduler import LogicalScheduler, LogicalTask
from carl.io.native_routing_pool import (
    NativeRoutingPool,
    bind_local_persistent_resources,
    managed_local_persistent_resources,
)
from carl.io.native_routing_protocol import NativeRoutingCleanupError
from carl.io.resource_permits import current_resource_manager
from carl.io.sqlite import Database

pytestmark = pytest.mark.anyio


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


def _forbid_ledger(monkeypatch: pytest.MonkeyPatch) -> None:
    async def forbidden(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("Local native residency used a database resource permit")

    for name in (
        "try_acquire_resource_permit",
        "validate_resource_permit",
        "renew_resource_permit",
        "release_resource_permit",
        "expired_resource_permits",
    ):
        monkeypatch.setattr(Database, name, forbidden)


async def test_active_execution_owner_requires_coordinator_binding(tmp_path: Path) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True):
        manager = current_resource_manager()
        assert manager is not None
        with (
            manager.acquire_active_pool(),
            pytest.raises(RuntimeError, match="bind native routing"),
        ):
            NativeRoutingPool(manager)


async def test_local_warm_engine_reuses_budget_and_releases_only_after_idle_cleanup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True):
        manager = current_resource_manager()
        assert manager is not None
        with manager.acquire_active_pool() as owner:
            scheduler = LogicalScheduler(manager.capacities)
            bind_local_persistent_resources(manager, scheduler)
            _forbid_ledger(monkeypatch)
            factory = _Factory()
            pool = NativeRoutingPool(manager, idle_timeout_seconds=0.5, process_factory=factory)
            assert scheduler.reserve_persistent(
                "other-owner", (ResourceRequest(name="routing_engines"),)
            )
            assert await pool.try_borrow(_dataset(tmp_path)) is None
            scheduler.release_persistent("other-owner")
            async with local_execution_resources((ResourceRequest(name="cpu"),), owner):
                for _ in range(2):
                    async with pool.borrow(_dataset(tmp_path)) as borrowed:
                        await borrowed.query(
                            ORIGIN, (DESTINATION,), maximum_snap_distance_meters=5000
                        )
                    assert scheduler.occupied == {"routing_engines": 1}
            assert len(factory.processes) == 1 and factory.processes[0].calls == 2
            await _until(lambda: pool.owner_count == 0)
            assert scheduler.occupied == {} and factory.processes[0].closed


async def test_local_quarantine_keeps_capacity_until_child_exit_is_proven(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True):
        manager = current_resource_manager()
        assert manager is not None
        with manager.acquire_active_pool() as owner:
            scheduler = LogicalScheduler(manager.capacities)
            bind_local_persistent_resources(manager, scheduler)
            _forbid_ledger(monkeypatch)
            factory = _Factory(fail_close=True)
            pool = NativeRoutingPool(manager, cleanup_timeout_seconds=0.03, process_factory=factory)
            try:
                async with (
                    local_execution_resources((ResourceRequest(name="cpu"),), owner),
                    pool.borrow(_dataset(tmp_path)) as borrowed,
                ):
                    await borrowed.query(ORIGIN, (DESTINATION,), maximum_snap_distance_meters=5000)
                with pytest.raises(NativeRoutingCleanupError):
                    await pool.aclose()
                assert scheduler.occupied == {"routing_engines": 1}
                assert pool.quarantined_count == 1
            finally:
                factory.processes[0].fail_close = False
                await factory.processes[0].aclose()
                await pool.aclose()
            assert scheduler.occupied == {} and pool.owner_count == 0


async def test_local_query_cancellation_drains_owner_before_budget_return(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True):
        manager = current_resource_manager()
        assert manager is not None
        with manager.acquire_active_pool() as owner:
            scheduler = LogicalScheduler(manager.capacities)
            bind_local_persistent_resources(manager, scheduler)
            _forbid_ledger(monkeypatch)
            factory = _Factory(delay=10)
            pool = NativeRoutingPool(manager, process_factory=factory)

            async def query() -> None:
                async with (
                    local_execution_resources((ResourceRequest(name="cpu"),), owner),
                    pool.borrow(_dataset(tmp_path)) as borrowed,
                ):
                    await borrowed.query(ORIGIN, (DESTINATION,), maximum_snap_distance_meters=5000)

            async with anyio.create_task_group() as tasks:
                tasks.start_soon(query)
                await _until(lambda: bool(factory.processes) and factory.processes[0].calls == 1)
                tasks.cancel_scope.cancel()
            await _until(lambda: pool.owner_count == 0)
            assert scheduler.occupied == {} and factory.processes[0].closed


async def test_active_query_cleanup_failure_keeps_cpu_credit_and_stops_coordinator(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True):
        manager = current_resource_manager()
        assert manager is not None
        with manager.acquire_active_pool() as owner:
            scheduler = LogicalScheduler({**manager.capacities, "cpu": 1})
            bind_local_persistent_resources(manager, scheduler)
            _forbid_ledger(monkeypatch)
            factory = _Factory(delay=10, fail_close=True)
            pool = NativeRoutingPool(manager, process_factory=factory, cleanup_timeout_seconds=0.03)
            second_started = anyio.Event()
            allocations: list[LocalExecutionAllocation] = []

            async def first() -> None:
                async with (
                    local_execution_resources((ResourceRequest(name="cpu"),), owner) as allocation,
                    pool.borrow(_dataset(tmp_path)) as borrowed,
                ):
                    allocations.append(allocation)
                    await borrowed.query(ORIGIN, (DESTINATION,), maximum_snap_distance_meters=5000)

            async def second() -> None:
                second_started.set()

            scheduler.submit(
                LogicalTask(
                    "first",
                    (ResourceRequest(name="cpu"),),
                    SchedulingContext(root_request_identifier="first"),
                    first,
                    time_ns(),
                )
            )
            try:
                with pytest.raises(BaseExceptionGroup) as caught:
                    async with scheduler.managed():
                        await _until(
                            lambda: bool(factory.processes) and factory.processes[0].calls == 1
                        )
                        scheduler.submit(
                            LogicalTask(
                                "second",
                                (ResourceRequest(name="cpu"),),
                                SchedulingContext(root_request_identifier="second"),
                                second,
                                time_ns(),
                            )
                        )
                        await scheduler.cancel("first")
                        await anyio.sleep_forever()
                expected, unexpected = caught.value.split(PhysicalCleanupUncertain)
                assert expected is not None and unexpected is None
                assert allocations[0].poisoned and allocations[0].closed
                assert not second_started.is_set()
                assert scheduler.occupied == {"cpu": 1, "routing_engines": 1}
                assert pool.quarantined_count == 1 and not factory.processes[0].closed
                with pytest.raises(RuntimeError, match="closed"):
                    scheduler.submit(
                        LogicalTask(
                            "third",
                            (ResourceRequest(name="cpu"),),
                            SchedulingContext(root_request_identifier="third"),
                            second,
                            time_ns(),
                        )
                    )
            finally:
                factory.processes[0].fail_close = False
                await factory.processes[0].aclose()
                await pool.aclose()
            assert scheduler.occupied == {"cpu": 1}


async def test_scoped_binding_drains_warm_engine_before_sequential_coordinator_reuse(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True):
        manager = current_resource_manager()
        assert manager is not None
        with manager.acquire_active_pool() as owner:
            _forbid_ledger(monkeypatch)
            previous = None
            for _ in range(2):
                scheduler = LogicalScheduler(manager.capacities)
                factory = _Factory()
                async with managed_local_persistent_resources(manager, scheduler):
                    pool = NativeRoutingPool(manager, process_factory=factory)
                    assert pool is not previous
                    async with (
                        local_execution_resources((ResourceRequest(name="cpu"),), owner),
                        pool.borrow(_dataset(tmp_path)) as borrowed,
                    ):
                        await borrowed.query(
                            ORIGIN, (DESTINATION,), maximum_snap_distance_meters=5000
                        )
                    assert scheduler.occupied == {"routing_engines": 1}
                assert scheduler.occupied == {} and factory.processes[0].closed
                previous = pool


async def test_scoped_cleanup_uncertainty_blocks_coordinator_rebinding(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True):
        manager = current_resource_manager()
        assert manager is not None
        with manager.acquire_active_pool() as owner:
            _forbid_ledger(monkeypatch)
            scheduler = LogicalScheduler(manager.capacities)
            factory = _Factory(fail_close=True)
            with pytest.raises(NativeRoutingCleanupError):
                async with managed_local_persistent_resources(manager, scheduler):
                    pool = NativeRoutingPool(
                        manager, process_factory=factory, cleanup_timeout_seconds=0.03
                    )
                    async with (
                        local_execution_resources((ResourceRequest(name="cpu"),), owner),
                        pool.borrow(_dataset(tmp_path)) as borrowed,
                    ):
                        await borrowed.query(
                            ORIGIN, (DESTINATION,), maximum_snap_distance_meters=5000
                        )
            assert scheduler.occupied == {"routing_engines": 1}
            with pytest.raises(ValueError, match="another coordinator"):
                bind_local_persistent_resources(manager, LogicalScheduler(manager.capacities))
            factory.processes[0].fail_close = False
            await factory.processes[0].aclose()
            async with managed_local_persistent_resources(manager, scheduler):
                pass
            assert scheduler.occupied == {}
            async with managed_local_persistent_resources(
                manager, LogicalScheduler(manager.capacities)
            ):
                pass
