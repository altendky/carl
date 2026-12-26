"""Idle eviction revalidates ownership after waiting for the resident lock."""

# Exercise the exact transition using the existing physical-client harness.
# pyright: reportPrivateUsage=false

from pathlib import Path

import anyio
import pytest

from carl._tests.test_logical_residents import IDENTITY, _Harness
from carl.io.execution_owner import ExecutionOwnerLease
from carl.io.local_resources import PhysicalCleanupUncertain
from carl.io.logical_residents import ResidentIdentity

pytestmark = pytest.mark.anyio


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


class _DelayedLock:
    def __init__(self, lock: anyio.Lock) -> None:
        self.lock = lock
        self.entered = anyio.Event()
        self.resume = anyio.Event()

    async def __aenter__(self) -> None:
        self.entered.set()
        await self.resume.wait()
        await self.lock.acquire()

    async def __aexit__(self, *_args: object) -> None:
        self.lock.release()


@pytest.mark.parametrize("new_phase_finishes", (False, True))
async def test_idle_eviction_loses_to_activity_while_acquiring_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, new_phase_finishes: bool
) -> None:
    harness = _Harness()
    owner = ExecutionOwnerLease.acquire(tmp_path / "carl.sqlite3")
    parked: list[tuple[ResidentIdentity, ...]] = []
    try:
        async with harness.pool.managed():
            assert harness.pool.register(*IDENTITY)
            async with harness.phase(owner):
                _ = await harness.pool.get_or_open("session", harness.factory)
            resident = harness.pool._registered(IDENTITY)
            original_lock = resident.lock

            delayed = _DelayedLock(original_lock)
            monkeypatch.setattr(resident, "lock", delayed)

            async def park() -> None:
                parked.append(await harness.pool.park_due(now_utc_ns=30))

            async with anyio.create_task_group() as tasks:
                _ = tasks.start_soon(park)
                with anyio.fail_after(2):
                    await delayed.entered.wait()
                harness.pool.phase_started(*IDENTITY)
                if new_phase_finishes:
                    _ = harness.pool.phase_finished(*IDENTITY, made_progress=True, now_utc_ns=30)
                delayed.resume.set()
            assert parked == [()]
            assert harness.pool.owns("session")
            assert not harness.clients[0].closed
            assert harness.scheduler.occupied["resident_sessions"] == 1
            assert harness.scheduler.occupied["resident_state_bytes"] == 8
            monkeypatch.setattr(resident, "lock", original_lock)
            if not new_phase_finishes:
                _ = harness.pool.phase_finished(*IDENTITY, made_progress=False, now_utc_ns=30)
            assert await harness.pool.park_due(now_utc_ns=60) == (IDENTITY,)
            assert harness.clients[0].closed
            assert harness.scheduler.occupied == {}
    finally:
        owner.close()


async def test_idle_eviction_does_not_remove_replacement_registration(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    harness = _Harness()
    owner = ExecutionOwnerLease.acquire(tmp_path / "carl.sqlite3")
    parked: list[tuple[ResidentIdentity, ...]] = []
    try:
        async with harness.pool.managed():
            assert harness.pool.register(*IDENTITY)
            async with harness.phase(owner):
                _ = await harness.pool.get_or_open("session", harness.factory)
            original = harness.pool._registered(IDENTITY)
            original_lock = original.lock
            delayed = _DelayedLock(original_lock)
            monkeypatch.setattr(original, "lock", delayed)

            async def park() -> None:
                parked.append(await harness.pool.park_due(now_utc_ns=30))

            async with anyio.create_task_group() as tasks:
                _ = tasks.start_soon(park)
                with anyio.fail_after(2):
                    await delayed.entered.wait()
                # Terminal cleanup owns the old registration before the idle
                # timer acquires its lock; intake then reserves a new lifetime.
                monkeypatch.setattr(original, "lock", original_lock)
                await harness.pool.unregister(*IDENTITY)
                assert harness.pool.register(*IDENTITY)
                delayed.resume.set()
            assert parked == [()]
            assert harness.pool._registered(IDENTITY) is not original
            assert harness.clients[0].closed
            assert harness.scheduler.occupied["resident_sessions"] == 1
    finally:
        owner.close()


async def test_admitted_work_is_excluded_before_its_phase_starts(tmp_path: Path) -> None:
    harness = _Harness()
    owner = ExecutionOwnerLease.acquire(tmp_path / "carl.sqlite3")
    try:
        async with harness.pool.managed():
            assert harness.pool.register(*IDENTITY)
            async with harness.phase(owner):
                _ = await harness.pool.get_or_open("session", harness.factory)
            assert (
                await harness.pool.park_due(now_utc_ns=30, excluded_work_identifiers={"work"}) == ()
            )
            assert not harness.clients[0].closed
            assert harness.scheduler.occupied["resident_sessions"] == 1
            assert await harness.pool.park_due(now_utc_ns=30) == (IDENTITY,)
    finally:
        owner.close()


async def test_idle_eviction_keeps_lifetime_credits_on_unproven_disposal(tmp_path: Path) -> None:
    harness = _Harness(prove_closed=False)
    owner = ExecutionOwnerLease.acquire(tmp_path / "carl.sqlite3")
    try:
        async with harness.pool.managed():
            assert harness.pool.register(*IDENTITY)
            async with harness.phase(owner):
                _ = await harness.pool.get_or_open("session", harness.factory)
            with pytest.raises(PhysicalCleanupUncertain, match="disposal"):
                _ = await harness.pool.park_due(now_utc_ns=30)
            assert harness.pool.owns("session")
            assert harness.scheduler.occupied["resident_sessions"] == 1
            assert harness.scheduler.occupied["resident_state_bytes"] == 8
            harness.clients[0].closed = True
            await harness.pool.unregister(*IDENTITY)
            assert harness.scheduler.occupied == {}
    finally:
        owner.close()


async def test_idle_timer_excludes_admitted_active_and_closing_residents() -> None:
    harness = _Harness()
    harness.scheduler.capacities.update(resident_sessions=2, resident_state_bytes=16)
    other = ("other-work", "other-operation", "other-session")
    async with harness.pool.managed():
        assert harness.pool.register(*IDENTITY)
        harness.now = 10
        assert harness.pool.register(*other)
        assert harness.pool.next_idle_deadline_utc_ns == 30
        assert harness.pool.next_idle_deadline_utc_ns_for(excluded_work_identifiers={"work"}) == 40
        assert (
            harness.pool.next_idle_deadline_utc_ns_for(
                excluded_work_identifiers={"work", "other-work"}
            )
            is None
        )
        harness.pool.phase_started(*IDENTITY)
        assert harness.pool.next_idle_deadline_utc_ns == 40
        _ = harness.pool.phase_finished(*IDENTITY, made_progress=True, now_utc_ns=20)
        closing = harness.pool._registered(other)
        closing.closing = True
        assert harness.pool.next_idle_deadline_utc_ns == 50
        assert (
            harness.pool.next_idle_deadline_utc_ns_for(excluded_work_identifiers={"work"}) is None
        )
        closing.closing = False
        assert harness.pool.next_idle_deadline_utc_ns == 40
