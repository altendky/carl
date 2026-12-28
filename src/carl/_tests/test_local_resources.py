"""Coordinator reservations bound real physical work without database permits."""

# Inspect ownership boundaries and context inheritance in the actual resource helpers.
# pyright: reportPrivateUsage=false

import threading
from pathlib import Path

import anyio
import pytest

from carl.core.resources import ResourceRequest
from carl.io.execution_owner import ExecutionOwnerLease
from carl.io.local_resources import (
    PhysicalCleanupUncertain,
    current_local_execution,
    local_execution_resources,
)
from carl.io.resource_permits import (
    cpu_reservation,
    current_cpu_guard_descriptor,
    current_resource_manager,
    invalidate_cpu_reservation,
    run_cpu,
)
from carl.io.sqlite import Database

pytestmark = pytest.mark.anyio


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


async def test_local_cpu_uses_reserved_vector_and_real_guard_without_ledger_calls(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "evidence.sqlite3", initialize=True) as database:
        manager = current_resource_manager()
        assert manager is not None

        async def unexpected(**_kwargs: object) -> None:
            raise AssertionError("Local execution must not use the distributed permit ledger")

        monkeypatch.setattr(database, "try_acquire_resource_permit", unexpected)
        monkeypatch.setattr(database, "validate_resource_permit", unexpected)
        monkeypatch.setattr(database, "release_resource_permit", unexpected)
        with manager.acquire_active_pool() as owner:
            async with local_execution_resources((ResourceRequest(name="cpu", units=2),), owner):
                with pytest.raises(RuntimeError, match="active resource borrow"):
                    await current_cpu_guard_descriptor()
                async with cpu_reservation(2) as descriptor:
                    assert descriptor == owner.descriptor
                    assert await current_cpu_guard_descriptor(required_units=2) == descriptor
                    assert await run_cpu(threading.get_native_id) != threading.get_native_id()
                async with cpu_reservation():
                    with pytest.raises(ValueError, match="nested resource borrow"):
                        async with cpu_reservation(2):
                            pytest.fail("A nested borrow increased its parent's reservation")
            async with local_execution_resources((ResourceRequest(name="http"),), owner):
                with pytest.raises(ValueError, match="did not reserve"):
                    await run_cpu(lambda: None)


async def test_cancelled_thread_retains_allocation_until_physical_completion(
    tmp_path: Path,
) -> None:
    owner = ExecutionOwnerLease.acquire(tmp_path / "evidence.sqlite3")
    started, release, finished = threading.Event(), threading.Event(), threading.Event()
    exited = anyio.Event()
    scopes: list[anyio.CancelScope] = []

    def physical() -> None:
        started.set()
        try:
            assert release.wait(3), "Test must release the physical thread"
        finally:
            finished.set()

    async def phase() -> None:
        try:
            with anyio.CancelScope() as scope:
                scopes.append(scope)
                async with local_execution_resources((ResourceRequest(name="cpu"),), owner):
                    await run_cpu(physical)
        finally:
            assert finished.is_set()
            exited.set()

    try:
        async with anyio.create_task_group() as tasks:
            try:
                tasks.start_soon(phase)
                with anyio.fail_after(2):
                    while not started.is_set():
                        await anyio.sleep(0.001)
                scopes[0].cancel()
                await anyio.sleep(0.02)
                assert not exited.is_set() and not finished.is_set()
            finally:
                release.set()
            with anyio.fail_after(2):
                await exited.wait()
    finally:
        owner.close()


async def test_inherited_children_share_one_weighted_allocation(tmp_path: Path) -> None:
    owner = ExecutionOwnerLease.acquire(tmp_path / "evidence.sqlite3")
    lock = threading.Lock()
    release = threading.Event()
    two_started = threading.Event()
    active = peak = entered = 0

    def physical() -> None:
        nonlocal active, peak, entered
        with lock:
            active += 1
            entered += 1
            peak = max(peak, active)
            if active == 2:
                two_started.set()
        try:
            assert release.wait(3), "Test must release its bounded physical workers"
        finally:
            with lock:
                active -= 1

    try:
        async with (
            local_execution_resources((ResourceRequest(name="cpu", units=2),), owner),
            anyio.create_task_group() as tasks,
        ):
            try:
                for _ in range(6):
                    tasks.start_soon(run_cpu, physical)
                with anyio.fail_after(2):
                    while not two_started.is_set():
                        await anyio.sleep(0.001)
                await anyio.sleep(0.02)
                with lock:
                    assert entered == 2 and active == 2
            finally:
                release.set()
        assert peak == 2 and entered == 6 and active == 0
        assert current_local_execution() is None
    finally:
        owner.close()


async def test_uncertain_physical_cleanup_cannot_return_successful_allocation(
    tmp_path: Path,
) -> None:
    owner = ExecutionOwnerLease.acquire(tmp_path / "evidence.sqlite3")
    try:
        with pytest.raises(PhysicalCleanupUncertain, match="cleanup must precede"):
            async with (
                local_execution_resources((ResourceRequest(name="cpu"),), owner),
                cpu_reservation(),
            ):
                invalidate_cpu_reservation()
        assert current_local_execution() is None
    finally:
        owner.close()


async def test_background_service_does_not_inherit_submitting_allocation(tmp_path: Path) -> None:
    async with Database.managed(tmp_path / "evidence.sqlite3", initialize=True):
        manager = current_resource_manager()
        assert manager is not None
        checked = anyio.Event()

        async def background() -> None:
            assert current_resource_manager() is manager
            assert current_local_execution() is None
            checked.set()

        with manager.acquire_active_pool() as owner:
            async with (
                local_execution_resources((ResourceRequest(name="cpu"),), owner),
                anyio.create_task_group() as tasks,
            ):
                tasks.start_soon(manager._run_background, background, ())
                await checked.wait()
