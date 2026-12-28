"""One executor owns a database while independent request clients keep writing."""

# Inspect lifecycle ownership and deliberately duplicate inherited descriptors.
# pyright: reportPrivateUsage=false

import os
from pathlib import Path

import anyio
import pytest

import carl.io.execution_owner as owner_io
from carl._tests.test_stage_storage import _enqueue
from carl.io.execution_owner import ExecutionOwnerBusy, ExecutionOwnerLease
from carl.io.local_resources import PhysicalCleanupUncertain
from carl.io.resource_permits import current_execution_owner_descriptor, current_resource_manager
from carl.io.sqlite import Database


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


def test_owner_excludes_same_database_and_symlink_but_not_another_database(tmp_path: Path) -> None:
    path = tmp_path / "carl.sqlite3"
    path.touch()
    alias = tmp_path / "alias.sqlite3"
    alias.symlink_to(path)
    first = ExecutionOwnerLease.acquire(path)
    try:
        for selected in (path, alias):
            with pytest.raises(ExecutionOwnerBusy, match="already owns"):
                ExecutionOwnerLease.acquire(selected)
        second = ExecutionOwnerLease.acquire(tmp_path / "other.sqlite3")
        second.close()
    finally:
        first.close()
    replacement = ExecutionOwnerLease.acquire(alias)
    replacement.close()


def test_close_keeps_stable_lock_inode_and_inherited_ownership(tmp_path: Path) -> None:
    path = tmp_path / "carl.sqlite3"
    first = ExecutionOwnerLease.acquire(path)
    inode = first.lock_path.stat().st_ino
    inherited = os.dup(first.descriptor)
    try:
        first.close()
        first.close()
        assert first.lock_path.stat().st_ino == inode
        with pytest.raises(ExecutionOwnerBusy):
            ExecutionOwnerLease.acquire(path)
    finally:
        os.close(inherited)
    replacement = ExecutionOwnerLease.acquire(path)
    assert replacement.lock_path.stat().st_ino == inode
    replacement.close()


def test_acquisition_error_closes_only_its_descriptor(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    descriptors: list[int] = []

    def fail(descriptor: int, _operation: int) -> None:
        descriptors.append(descriptor)
        raise OSError("injected flock failure")

    monkeypatch.setattr(owner_io.fcntl, "flock", fail)
    with pytest.raises(OSError, match="injected flock failure"):
        ExecutionOwnerLease.acquire(tmp_path / "carl.sqlite3")
    assert len(descriptors) == 1
    with pytest.raises(OSError):
        os.fstat(descriptors[0])


@pytest.mark.anyio
async def test_owner_lifetime_excludes_other_managers_but_request_writes_continue(
    tmp_path: Path,
) -> None:
    path = tmp_path / "carl.sqlite3"
    async with Database.managed(path, initialize=True):
        owner = current_resource_manager()
        assert owner is not None
        assert current_execution_owner_descriptor() is None
        with owner.acquire_active_pool() as lease:
            assert current_execution_owner_descriptor() == lease.descriptor
            with (
                pytest.raises(ExecutionOwnerBusy, match="resource manager"),
                owner.acquire_active_pool(),
            ):
                pass
            async with Database.managed(path) as client:
                requester = current_resource_manager()
                assert requester is not None
                assert current_execution_owner_descriptor() is None
                await _enqueue(client, "requested")
                assert (await client.work("requested"))["state"] == "pending"
                with pytest.raises(ExecutionOwnerBusy), requester.acquire_active_pool():
                    pass
        # A pool's exit does not release warm services owned by its manager.
        with pytest.raises(ExecutionOwnerBusy):
            ExecutionOwnerLease.acquire(path)
        with owner.acquire_active_pool() as repeated:
            assert repeated is lease
    replacement = ExecutionOwnerLease.acquire(path)
    replacement.close()
    assert current_execution_owner_descriptor() is None


@pytest.mark.anyio
async def test_partial_startup_failure_retains_owner_until_manager_cleanup(tmp_path: Path) -> None:
    path = tmp_path / "carl.sqlite3"
    with pytest.raises(ValueError, match="startup failed"):
        async with Database.managed(path, initialize=True):
            manager = current_resource_manager()
            assert manager is not None

            async def close() -> None:
                with pytest.raises(ExecutionOwnerBusy):
                    ExecutionOwnerLease.acquire(path)

            manager.register_closer("partial-startup", close)
            with manager.acquire_active_pool():
                raise ValueError("startup failed")
    replacement = ExecutionOwnerLease.acquire(path)
    replacement.close()


@pytest.mark.anyio
@pytest.mark.parametrize("grouped", (False, True))
async def test_uncertain_cleanup_prevents_new_pool_on_same_manager(
    tmp_path: Path, grouped: bool
) -> None:
    path = tmp_path / "carl.sqlite3"
    async with Database.managed(path, initialize=True):
        manager = current_resource_manager()
        assert manager is not None
        uncertain = PhysicalCleanupUncertain("physical child may still be running")
        error = (
            ExceptionGroup(
                "pool failed", [ValueError("other error"), ExceptionGroup("cleanup", [uncertain])]
            )
            if grouped
            else uncertain
        )
        with pytest.raises(type(error)), manager.acquire_active_pool():
            raise error
        with (
            pytest.raises(PhysicalCleanupUncertain, match="close this database lifecycle"),
            manager.acquire_active_pool(),
        ):
            pass
        with pytest.raises(ExecutionOwnerBusy):
            ExecutionOwnerLease.acquire(path)
    replacement = ExecutionOwnerLease.acquire(path)
    replacement.close()


@pytest.mark.anyio
async def test_ordinary_pool_failure_allows_safe_sequential_reuse(tmp_path: Path) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True):
        manager = current_resource_manager()
        assert manager is not None
        with (
            pytest.raises(ValueError, match="safe failure"),
            manager.acquire_active_pool() as owner,
        ):
            raise ValueError("safe failure")
        with manager.acquire_active_pool() as repeated:
            assert repeated is owner


@pytest.mark.anyio
async def test_shutdown_retains_owner_through_service_and_background_cleanup(
    tmp_path: Path,
) -> None:
    path = tmp_path / "carl.sqlite3"
    started = anyio.Event()
    events: list[str] = []
    async with Database.managed(path, initialize=True):
        manager = current_resource_manager()
        assert manager is not None

        def retained() -> None:
            assert current_execution_owner_descriptor() is not None
            with pytest.raises(ExecutionOwnerBusy):
                ExecutionOwnerLease.acquire(path)

        async def background() -> None:
            started.set()
            try:
                await anyio.sleep_forever()
            finally:
                retained()
                events.append("background")

        async def close() -> None:
            retained()
            assert events == []
            events.append("service")

        with manager.acquire_active_pool():
            manager.register_closer("owner-service", close)
            manager.start_background(background)
            await started.wait()
    assert events == ["service", "background"]
    replacement = ExecutionOwnerLease.acquire(path)
    replacement.close()
