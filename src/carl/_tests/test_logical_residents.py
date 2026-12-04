"""Local session affinity keeps lifetime credits until physical cleanup is proven."""

from __future__ import annotations

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from pathlib import Path

import anyio
import pytest

from carl.core.resources import ResourceRequest
from carl.io.execution_owner import ExecutionOwnerLease
from carl.io.local_resources import PhysicalCleanupUncertain, local_execution_resources
from carl.io.logical_residents import LogicalResidentPool, ResidentIdentity
from carl.io.logical_scheduler import LogicalScheduler
from carl.io.resident_sessions import ResidentHandle, ResidentStateLimitExceeded
from carl.io.resource_permits import ResourceLeaseLost

pytestmark = pytest.mark.anyio
IDENTITY = ("work", "operation", "session")


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


@dataclass
class _Client:
    size: int = 8
    closed: bool = False

    def retained_bytes(self) -> int:
        return self.size

    def is_closed(self) -> bool:
        return self.closed


@dataclass
class _Harness:
    now: int = 0
    scheduler: LogicalScheduler = field(
        default_factory=lambda: LogicalScheduler(
            {"cpu": 1, "http": 1, "resident_sessions": 1, "resident_state_bytes": 8}
        )
    )
    identity: ContextVar[ResidentIdentity | None] = field(
        default_factory=lambda: ContextVar("test_resident_identity", default=None)
    )
    clients: list[_Client] = field(default_factory=list)
    incarnations: list[str] = field(default_factory=list)
    prove_closed: bool = True
    close_started: anyio.Event = field(default_factory=anyio.Event)
    close_gate: anyio.Event | None = None
    pool: LogicalResidentPool = field(init=False)

    def __post_init__(self) -> None:
        self.pool = LogicalResidentPool(
            self.scheduler,
            self.identity.get,
            state_bytes=8,
            maximum_idle_ns=30,
            utc_now_ns=lambda: self.now,
        )

    @asynccontextmanager
    async def factory(self, incarnation: str) -> AsyncGenerator[_Client]:
        client = _Client()
        self.clients.append(client)
        self.incarnations.append(incarnation)
        await anyio.lowlevel.checkpoint()
        try:
            yield client
        finally:
            assert self.scheduler.occupied.get("resident_sessions", 0) == 1
            assert self.scheduler.occupied.get("resident_state_bytes", 0) == 8
            self.close_started.set()
            if self.close_gate is not None:
                await self.close_gate.wait()
            client.closed = self.prove_closed

    @asynccontextmanager
    async def phase(
        self, owner: ExecutionOwnerLease, *, resource: str = "http", progress: bool = True
    ) -> AsyncGenerator[None]:
        token = self.identity.set(IDENTITY)
        self.pool.phase_started(*IDENTITY)
        try:
            async with local_execution_resources((ResourceRequest(name=resource),), owner):
                yield
        finally:
            _ = self.pool.phase_finished(*IDENTITY, made_progress=progress)
            self.identity.reset(token)


async def test_client_survives_different_phase_tasks_and_cpu_peek(tmp_path: Path) -> None:
    harness = _Harness()
    owner = ExecutionOwnerLease.acquire(tmp_path / "carl.sqlite3")
    handles: list[ResidentHandle[_Client]] = []
    task_ids: list[int] = []
    first_done = anyio.Event()
    try:
        async with harness.pool.managed():
            assert harness.pool.register(*IDENTITY)

            async def first() -> None:
                async with harness.phase(owner):
                    task_ids.append(anyio.get_current_task().id)
                    handles.append(await harness.pool.get_or_open("session", harness.factory))
                first_done.set()

            async def second() -> None:
                await first_done.wait()
                async with harness.phase(owner, resource="cpu"):
                    task_ids.append(anyio.get_current_task().id)
                    assert harness.pool.peek("session") is handles[0]
                    with pytest.raises(ResourceLeaseLost, match="HTTP"):
                        _ = await harness.pool.get_or_open("session", harness.factory)

            async with anyio.create_task_group() as tasks:
                _ = tasks.start_soon(first)
                _ = tasks.start_soon(second)
            assert len(harness.clients) == 1 and task_ids[0] != task_ids[1]
            assert not harness.clients[0].closed
            assert harness.pool.owned_work_identifiers == ("work",)
        assert harness.clients[0].closed and harness.scheduler.occupied == {}
    finally:
        owner.close()


async def test_parallel_open_is_single_and_reopen_has_new_incarnation(tmp_path: Path) -> None:
    harness = _Harness()
    owner = ExecutionOwnerLease.acquire(tmp_path / "carl.sqlite3")
    try:
        async with harness.pool.managed():
            assert harness.pool.register(*IDENTITY)
            handles: list[ResidentHandle[_Client]] = []
            async with harness.phase(owner):

                async def opened() -> None:
                    handles.append(await harness.pool.get_or_open("session", harness.factory))

                async with anyio.create_task_group() as tasks:
                    _ = tasks.start_soon(opened)
                    _ = tasks.start_soon(opened)
                assert handles[0] is handles[1] and len(harness.clients) == 1
                await harness.pool.close("session")
                assert harness.clients[0].closed and harness.pool.peek("session") is None
                reopened = await harness.pool.get_or_open("session", harness.factory)
                assert reopened.incarnation != handles[0].incarnation
                assert reopened.incarnation == harness.incarnations[-1]
                assert harness.scheduler.occupied["resident_sessions"] == 1
    finally:
        owner.close()


@pytest.mark.parametrize(
    "identity",
    (
        None,
        ("other", "operation", "session"),
        ("work", "other", "session"),
        ("work", "operation", "other"),
    ),
)
async def test_exact_logical_identity_is_required(
    tmp_path: Path, identity: ResidentIdentity | None
) -> None:
    harness = _Harness()
    owner = ExecutionOwnerLease.acquire(tmp_path / "carl.sqlite3")
    try:
        async with harness.pool.managed():
            assert harness.pool.register(*IDENTITY)
            async with harness.phase(owner):
                token = harness.identity.set(identity)
                try:
                    with pytest.raises(ResourceLeaseLost):
                        _ = harness.pool.peek("session")
                    with pytest.raises(ResourceLeaseLost):
                        _ = await harness.pool.get_or_open("session", harness.factory)
                    with pytest.raises(ResourceLeaseLost):
                        await harness.pool.close("session")
                finally:
                    harness.identity.reset(token)
            assert harness.clients == []
            assert harness.pool.register(*IDENTITY)
            with pytest.raises(ResourceLeaseLost):
                _ = harness.pool.register("other", "operation", "session")
    finally:
        owner.close()


async def test_lifetime_capacity_waits_for_finalizer_before_reuse(tmp_path: Path) -> None:
    harness = _Harness()
    harness.close_gate = anyio.Event()
    owner = ExecutionOwnerLease.acquire(tmp_path / "carl.sqlite3")
    try:
        async with harness.pool.managed():
            assert harness.pool.register(*IDENTITY)
            async with harness.phase(owner):
                _ = await harness.pool.get_or_open("session", harness.factory)
            async with anyio.create_task_group() as tasks:
                _ = tasks.start_soon(harness.pool.unregister, *IDENTITY)
                with anyio.fail_after(2):
                    await harness.close_started.wait()
                assert not harness.pool.register("next", "next-op", "next-session")
                assert harness.pool.active_count == 1
                harness.close_gate.set()
            assert harness.clients[0].closed and harness.scheduler.occupied == {}
            assert harness.pool.register("next", "next-op", "next-session")
    finally:
        owner.close()


async def test_uncertain_cleanup_retains_credits_and_identity_until_proven(tmp_path: Path) -> None:
    harness = _Harness(prove_closed=False)
    owner = ExecutionOwnerLease.acquire(tmp_path / "carl.sqlite3")
    try:
        async with harness.pool.managed():
            assert harness.pool.register(*IDENTITY)
            async with harness.phase(owner):
                _ = await harness.pool.get_or_open("session", harness.factory)
            with pytest.raises(PhysicalCleanupUncertain, match="disposal"):
                await harness.pool.unregister(*IDENTITY)
            assert (
                harness.pool.owns("session")
                and harness.scheduler.occupied["resident_sessions"] == 1
            )
            assert not harness.pool.register("next", "next-op", "next-session")
            harness.clients[0].closed = True
            await harness.pool.unregister(*IDENTITY)
            assert not harness.pool.owns("session") and harness.scheduler.occupied == {}
    finally:
        owner.close()


async def test_retained_growth_is_reported_without_dropping_paid_phase_state(
    tmp_path: Path,
) -> None:
    harness = _Harness()
    owner = ExecutionOwnerLease.acquire(tmp_path / "carl.sqlite3")
    try:
        async with harness.pool.managed():
            assert harness.pool.register(*IDENTITY)
            async with harness.phase(owner):
                handle = await harness.pool.get_or_open("session", harness.factory)
                handle.value.size = 9
                with pytest.raises(ResidentStateLimitExceeded):
                    harness.pool.check_retained("session")
                assert harness.pool.peek("session") is handle
                assert not handle.value.closed
                assert harness.scheduler.occupied["resident_state_bytes"] == 8
            await harness.pool.unregister(*IDENTITY)
            assert harness.clients[0].closed
    finally:
        owner.close()


async def test_idle_parking_uses_central_deadline_and_polling_does_not_extend_it(
    tmp_path: Path,
) -> None:
    harness = _Harness()
    owner = ExecutionOwnerLease.acquire(tmp_path / "carl.sqlite3")
    try:
        async with harness.pool.managed():
            assert harness.pool.register(*IDENTITY)
            async with harness.phase(owner):
                _ = await harness.pool.get_or_open("session", harness.factory)
                assert harness.pool.next_idle_deadline_utc_ns is None
            assert harness.pool.next_idle_deadline_utc_ns == 30
            harness.now = 20
            async with harness.phase(owner, resource="cpu", progress=False):
                assert await harness.pool.park_due(now_utc_ns=100) == ()
            assert harness.pool.next_idle_deadline_utc_ns == 30
            assert await harness.pool.park_due(now_utc_ns=29) == ()
            assert await harness.pool.park_due(now_utc_ns=30) == (IDENTITY,)
            assert harness.clients[0].closed and harness.scheduler.occupied == {}
            assert harness.pool.next_idle_deadline_utc_ns is None
            assert harness.pool.register(*IDENTITY)
            harness.pool.phase_started(*IDENTITY)
            assert (
                harness.pool.phase_finished(
                    *IDENTITY, made_progress=True, now_utc_ns=30, next_eligible_at_utc_ns=61
                )
                == 30
            )
            assert await harness.pool.park_due(now_utc_ns=30) == (IDENTITY,)
    finally:
        owner.close()


async def test_active_phase_cannot_release_lifetime_credit(tmp_path: Path) -> None:
    harness = _Harness()
    owner = ExecutionOwnerLease.acquire(tmp_path / "carl.sqlite3")
    try:
        async with harness.pool.managed():
            assert harness.pool.register(*IDENTITY)
            async with harness.phase(owner):
                _ = await harness.pool.get_or_open("session", harness.factory)
                with pytest.raises(PhysicalCleanupUncertain, match="drain"):
                    await harness.pool.unregister(*IDENTITY)
                with pytest.raises(ResourceLeaseLost, match="active phase"):
                    harness.pool.phase_started(*IDENTITY)
                assert not harness.clients[0].closed
            await harness.pool.unregister(*IDENTITY)
    finally:
        owner.close()


async def test_cancelled_cleanup_finishes_before_lifetime_credit_reuse(tmp_path: Path) -> None:
    harness = _Harness()
    harness.close_gate = anyio.Event()
    owner = ExecutionOwnerLease.acquire(tmp_path / "carl.sqlite3")
    finished = anyio.Event()
    scopes: list[anyio.CancelScope] = []
    try:
        async with harness.pool.managed():
            assert harness.pool.register(*IDENTITY)
            async with harness.phase(owner):
                _ = await harness.pool.get_or_open("session", harness.factory)

            async def cleanup() -> None:
                with anyio.CancelScope() as scope:
                    scopes.append(scope)
                    await harness.pool.unregister(*IDENTITY)
                finished.set()

            async with anyio.create_task_group() as tasks:
                _ = tasks.start_soon(cleanup)
                with anyio.fail_after(2):
                    await harness.close_started.wait()
                scopes[0].cancel()
                await anyio.sleep(0.01)
                assert not finished.is_set()
                assert harness.scheduler.occupied["resident_sessions"] == 1
                assert not harness.pool.register("next", "next-op", "next-session")
                harness.close_gate.set()
                with anyio.fail_after(2):
                    await finished.wait()
            assert harness.clients[0].closed and harness.scheduler.occupied == {}
    finally:
        owner.close()
