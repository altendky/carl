"""Unmetered CPU retains physical ownership and cleanup without admission gates."""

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
    resource_operation,
    run_cpu,
    validate_cpu_reservation,
)
from carl.io.sqlite import Database

pytestmark = pytest.mark.anyio
_UNMETERED_CPU = frozenset({"cpu"})


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


async def test_unmetered_cpu_fanout_preserves_http_limit(tmp_path: Path) -> None:
    owner = ExecutionOwnerLease.acquire(tmp_path / "evidence.sqlite3")
    lock = threading.Lock()
    release_cpu = threading.Event()
    all_cpu_started = threading.Event()
    release_http = anyio.Event()
    http_started = anyio.Event()
    cpu_active = cpu_peak = cpu_entered = 0
    http_active = http_peak = http_entered = 0

    def physical() -> None:
        nonlocal cpu_active, cpu_peak, cpu_entered
        with lock:
            cpu_active += 1
            cpu_entered += 1
            cpu_peak = max(cpu_peak, cpu_active)
            if cpu_active == 8:
                all_cpu_started.set()
        try:
            assert release_cpu.wait(5), "Test must release its physical workers"
        finally:
            with lock:
                cpu_active -= 1

    @resource_operation("http")
    async def http() -> None:
        nonlocal http_active, http_peak, http_entered
        http_active += 1
        http_entered += 1
        http_peak = max(http_peak, http_active)
        http_started.set()
        try:
            await release_http.wait()
        finally:
            http_active -= 1

    try:
        async with (
            local_execution_resources(
                (ResourceRequest(name="cpu"), ResourceRequest(name="http")),
                owner,
                unmetered_resources=_UNMETERED_CPU,
            ),
            anyio.create_task_group() as tasks,
        ):
            try:
                for _ in range(8):
                    tasks.start_soon(run_cpu, physical)
                for _ in range(3):
                    tasks.start_soon(http)
                with anyio.fail_after(3):
                    await http_started.wait()
                    while not all_cpu_started.is_set():
                        await anyio.sleep(0.001)
                await anyio.sleep(0.02)
                assert cpu_entered == cpu_active == cpu_peak == 8
                assert http_entered == http_active == http_peak == 1
            finally:
                release_cpu.set()
                release_http.set()
        assert cpu_active == http_active == 0
        assert http_entered == 3 and http_peak == 1
    finally:
        owner.close()


@pytest.mark.parametrize("declared_cpu", (False, True))
async def test_unmetered_weighted_cpu_uses_live_owner_without_database_permits(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, declared_cpu: bool
) -> None:
    async with Database.managed(tmp_path / "evidence.sqlite3", initialize=True) as database:
        manager = current_resource_manager()
        assert manager is not None

        async def unexpected(**_kwargs: object) -> None:
            pytest.fail("Local CPU must not use distributed resource permits")

        monkeypatch.setattr(database, "try_acquire_resource_permit", unexpected)
        monkeypatch.setattr(database, "validate_resource_permit", unexpected)
        monkeypatch.setattr(database, "release_resource_permit", unexpected)
        with manager.acquire_active_pool() as owner:
            async with local_execution_resources(
                (ResourceRequest(name="cpu"),) if declared_cpu else (),
                owner,
                unmetered_resources=_UNMETERED_CPU,
            ):
                assert validate_cpu_reservation(17) is manager
                with pytest.raises(RuntimeError, match="active resource borrow"):
                    await current_cpu_guard_descriptor(required_units=17)
                async with cpu_reservation(), cpu_reservation(17) as descriptor:
                    assert descriptor == owner.descriptor
                    assert await current_cpu_guard_descriptor(required_units=18) == descriptor
                    assert await run_cpu(threading.get_native_id) != threading.get_native_id()
                for invalid in (0, -1, True):
                    with pytest.raises(ValueError, match="positive integer"):
                        validate_cpu_reservation(invalid)
                    with pytest.raises(ValueError, match="positive integer"):
                        async with cpu_reservation(invalid):
                            pytest.fail("CPU accepted an invalid weight")
            with pytest.raises(ValueError, match="configured CPU capacity"):
                validate_cpu_reservation(17)


async def test_cancelled_unmetered_cpu_drains_all_physical_children(tmp_path: Path) -> None:
    owner = ExecutionOwnerLease.acquire(tmp_path / "evidence.sqlite3")
    lock = threading.Lock()
    release = threading.Event()
    all_started = threading.Event()
    exited = anyio.Event()
    scopes: list[anyio.CancelScope] = []
    started = finished = 0

    def physical() -> None:
        nonlocal started, finished
        with lock:
            started += 1
            if started == 6:
                all_started.set()
        try:
            assert release.wait(5), "Test must release its physical workers"
        finally:
            with lock:
                finished += 1

    async def phase() -> None:
        try:
            with anyio.CancelScope() as scope:
                scopes.append(scope)
                async with (
                    local_execution_resources((), owner, unmetered_resources=_UNMETERED_CPU),
                    anyio.create_task_group() as children,
                ):
                    for _ in range(6):
                        children.start_soon(run_cpu, physical)
        finally:
            assert finished == 6
            exited.set()

    try:
        async with anyio.create_task_group() as tasks:
            try:
                tasks.start_soon(phase)
                with anyio.fail_after(3):
                    while not all_started.is_set():
                        await anyio.sleep(0.001)
                scopes[0].cancel()
                await anyio.sleep(0.02)
                assert not exited.is_set() and finished == 0
            finally:
                release.set()
            with anyio.fail_after(3):
                await exited.wait()
        assert current_local_execution() is None
    finally:
        owner.close()


async def test_unmetered_cpu_rejects_closed_allocation_and_closed_owner(tmp_path: Path) -> None:
    owner = ExecutionOwnerLease.acquire(tmp_path / "evidence.sqlite3")
    try:
        async with local_execution_resources(
            (), owner, unmetered_resources=_UNMETERED_CPU
        ) as allocation:
            await allocation.aclose()
            with pytest.raises(RuntimeError, match="stopped accepting"):
                await run_cpu(lambda: None)
        async with local_execution_resources((), owner, unmetered_resources=_UNMETERED_CPU):
            owner.close()
            with pytest.raises(RuntimeError, match="ownership has closed"):
                await run_cpu(lambda: None)
    finally:
        owner.close()


async def test_unmetered_cpu_poison_retains_uncertain_cleanup_failure(tmp_path: Path) -> None:
    owner = ExecutionOwnerLease.acquire(tmp_path / "evidence.sqlite3")
    try:
        with pytest.raises(PhysicalCleanupUncertain, match="cleanup must precede"):
            async with local_execution_resources((), owner, unmetered_resources=_UNMETERED_CPU):
                with pytest.raises(RuntimeError, match="active resource borrow"):
                    invalidate_cpu_reservation()
                async with cpu_reservation(17):
                    invalidate_cpu_reservation()
                    with pytest.raises(PhysicalCleanupUncertain, match="unconfirmed"):
                        await run_cpu(lambda: None)
        assert current_local_execution() is None
    finally:
        owner.close()
