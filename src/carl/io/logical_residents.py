"""Bounded client affinity beneath one execution owner, without durable leases."""

from __future__ import annotations

from collections.abc import AsyncGenerator, Callable, Collection
from contextlib import AbstractAsyncContextManager, AsyncExitStack, asynccontextmanager
from dataclasses import dataclass, field
from time import time_ns
from typing import TYPE_CHECKING, cast
from uuid import uuid4

import anyio

from carl.core.resources import ResourceRequest
from carl.io.local_resources import PhysicalCleanupUncertain, current_local_execution
from carl.io.resident_sessions import ResidentHandle, ResidentStateLimitExceeded, ResidentValue
from carl.io.resource_permits import ResourceLeaseLost

if TYPE_CHECKING:
    from carl.io.logical_scheduler import LogicalScheduler

type ResidentIdentity = tuple[str, str, str]


def _valid_identity(value: object) -> bool:
    return isinstance(value, str) and bool(value)


@dataclass(slots=True)
class _Resident:
    identity: ResidentIdentity
    state_bytes: int
    idle_since_utc_ns: int
    stack: AsyncExitStack = field(default_factory=AsyncExitStack)
    handle: ResidentHandle[ResidentValue] | None = None
    lock: anyio.Lock = field(default_factory=anyio.Lock)
    active: bool = False
    closing: bool = False
    park_at_utc_ns: int | None = None


@dataclass
class LogicalResidentPool:
    scheduler: LogicalScheduler
    current_identity: Callable[[], ResidentIdentity | None]
    state_bytes: int = 4 * 1024 * 1024
    maximum_idle_ns: int = 30_000_000_000
    utc_now_ns: Callable[[], int] = time_ns
    _residents: dict[str, _Resident] = field(default_factory=dict, init=False)
    _running: bool = field(default=False, init=False)
    _closed: bool = field(default=False, init=False)

    def __post_init__(self) -> None:
        if any(
            type(value) is not int or value < 1
            for value in (self.state_bytes, self.maximum_idle_ns)
        ):
            raise ValueError("Logical resident limits must be positive integers")
        if self.state_bytes > self.scheduler.capacities.get("resident_state_bytes", 0):
            raise ValueError("Resident byte reservation exceeds the shared state capacity")
        if self.scheduler.capacities.get("resident_sessions", 0) < 1:
            raise ValueError("Logical residents require a resident_sessions capacity")

    @property
    def active_count(self) -> int:
        return len(self._residents)

    @property
    def owned_work_identifiers(self) -> tuple[str, ...]:
        return tuple(resident.identity[0] for resident in self._residents.values())

    def owns(self, identifier: str) -> bool:
        return identifier in self._residents

    def _registered(self, identity: ResidentIdentity) -> _Resident:
        resident = self._residents.get(identity[2])
        if resident is None or resident.identity != identity:
            raise ResourceLeaseLost("Resident session belongs to another logical execution")
        return resident

    def _current(self, identifier: str) -> _Resident:
        if not self._running or self._closed:
            raise ResourceLeaseLost("Logical resident pool is not running")
        identity = self.current_identity()
        if identity is None or identity[2] != identifier:
            raise ResourceLeaseLost("Resident access requires its exact logical phase identity")
        resident = self._registered(identity)
        if resident.closing or not resident.active:
            raise ResourceLeaseLost("Resident access requires an active phase outside cleanup")
        return resident

    @asynccontextmanager
    async def managed(self) -> AsyncGenerator[LogicalResidentPool]:
        if self._running or self._closed:
            raise ValueError("Logical resident pool may only run once")
        self._running = True
        try:
            yield self
        finally:
            self._closed = True
            errors: list[BaseException] = []
            with anyio.CancelScope(shield=True):
                for resident in tuple(self._residents.values()):
                    try:
                        await self.unregister(*resident.identity)
                    except BaseException as error:
                        errors.append(error)
            self._running = False
            if errors:
                raise BaseExceptionGroup("Logical resident cleanup failed", errors)

    def register(self, work: str, operation: str, session: str) -> bool:
        """Reserve lifetime credits at intake, before creating clients or phase tasks."""
        if not self._running or self._closed:
            raise ValueError("Logical resident pool is not running")
        identity = work, operation, session
        if any(not _valid_identity(value) for value in identity):
            raise ValueError("Resident identities must be nonempty strings")
        if session in self._residents:
            _ = self._registered(identity)
            return True
        vector = (
            ResourceRequest(name="resident_sessions"),
            ResourceRequest(name="resident_state_bytes", units=self.state_bytes),
        )
        if not self.scheduler.reserve_persistent(session, vector):
            return False
        self._residents[session] = _Resident(identity, self.state_bytes, self.utc_now_ns())
        return True

    def peek(self, identifier: str) -> ResidentHandle[ResidentValue] | None:
        return self._current(identifier).handle

    def check_retained(self, identifier: str) -> None:
        """Check after a handler; publish paid evidence before disposing an overflow."""
        resident = self._current(identifier)
        if resident.handle is not None:
            size = resident.handle.value.retained_bytes()
            if type(size) is not int or not 0 <= size <= resident.state_bytes:
                raise ResidentStateLimitExceeded(
                    "Resident application state exceeds its reserved byte budget"
                )

    async def get_or_open[T: ResidentValue](
        self, identifier: str, factory: Callable[[str], AbstractAsyncContextManager[T]]
    ) -> ResidentHandle[T]:
        resident = self._current(identifier)
        allocation = current_local_execution()
        if allocation is None or not any(request.name == "http" for request in allocation.requests):
            raise ResourceLeaseLost("Resident clients may open only in an admitted HTTP phase")
        allocation.validate("http")
        async with resident.lock:
            if self._current(identifier) is not resident:
                raise ResourceLeaseLost("Resident registration changed while opening")
            if resident.handle is None:
                incarnation = str(uuid4())
                value = await resident.stack.enter_async_context(factory(incarnation))
                resident.handle = ResidentHandle(value, incarnation)
            self.check_retained(identifier)
            return cast(ResidentHandle[T], resident.handle)

    async def _close(self, resident: _Resident) -> None:
        resident.closing = True
        try:
            await resident.stack.aclose()
        except BaseException:
            if resident.handle is not None and resident.handle.value.is_closed() is True:
                resident.stack = AsyncExitStack()
                resident.handle = None
            raise
        if resident.handle is not None and resident.handle.value.is_closed() is not True:
            raise PhysicalCleanupUncertain(
                "Resident finalizer did not prove physical client disposal"
            )
        resident.stack = AsyncExitStack()
        resident.handle = None
        resident.closing = False

    async def close(self, identifier: str) -> None:
        """Dispose the current client; keep its lifetime reservation for a later reopen."""
        resident = self._current(identifier)
        async with resident.lock:
            _ = self._current(identifier)
            with anyio.CancelScope(shield=True):
                await self._close(resident)

    async def unregister(self, work: str, operation: str, session: str) -> None:
        """Remove affinity only after finalizers prove the physical client is closed."""
        resident = self._registered((work, operation, session))
        async with resident.lock:
            _ = self._registered((work, operation, session))
            if resident.active:
                raise PhysicalCleanupUncertain(
                    "Resident phase must drain before its lifetime credit is released"
                )
            await self._unregister_locked(resident)

    async def _unregister_locked(self, resident: _Resident) -> None:
        resident.closing = True
        with anyio.CancelScope(shield=True):
            await self._close(resident)
            self.scheduler.release_persistent(resident.identity[2])
            del self._residents[resident.identity[2]]

    def phase_started(self, work: str, operation: str, session: str) -> None:
        resident = self._registered((work, operation, session))
        if resident.active or resident.closing:
            raise ResourceLeaseLost("A resident already has an active phase or cleanup")
        resident.active = True

    def phase_finished(
        self,
        work: str,
        operation: str,
        session: str,
        *,
        made_progress: bool,
        next_eligible_at_utc_ns: int | None = None,
        now_utc_ns: int | None = None,
    ) -> int:
        resident = self._registered((work, operation, session))
        if not resident.active:
            raise ResourceLeaseLost("Resident phase completion has no matching start")
        resident.active = False
        now = self.utc_now_ns() if now_utc_ns is None else now_utc_ns
        if made_progress:
            resident.idle_since_utc_ns = now
        resident.park_at_utc_ns = (
            now
            if next_eligible_at_utc_ns is not None
            and next_eligible_at_utc_ns - now > self.maximum_idle_ns
            else resident.idle_since_utc_ns + self.maximum_idle_ns
        )
        return resident.park_at_utc_ns

    @property
    def next_idle_deadline_utc_ns(self) -> int | None:
        return self.next_idle_deadline_utc_ns_for()

    def next_idle_deadline_utc_ns_for(
        self, *, excluded_work_identifiers: Collection[str] = ()
    ) -> int | None:
        """Find a parkable resident's deadline, excluding admitted work and cleanup."""
        return min(
            (
                resident.park_at_utc_ns
                if resident.park_at_utc_ns is not None
                else resident.idle_since_utc_ns + self.maximum_idle_ns
                for resident in self._residents.values()
                if not resident.active
                and not resident.closing
                and resident.identity[0] not in excluded_work_identifiers
            ),
            default=None,
        )

    async def park_due(
        self,
        *,
        now_utc_ns: int | None = None,
        excluded_work_identifiers: Collection[str] = (),
    ) -> tuple[ResidentIdentity, ...]:
        """Park idle clients while the coordinator pauses fresh phase admission.

        Exclude admitted work even before its physical phase marks the resident
        active. The coordinator refreshes ready-phase reservations before resuming.
        """
        now = self.utc_now_ns() if now_utc_ns is None else now_utc_ns
        parked: list[ResidentIdentity] = []
        for resident in tuple(self._residents.values()):
            deadline = (
                resident.park_at_utc_ns
                if resident.park_at_utc_ns is not None
                else resident.idle_since_utc_ns + self.maximum_idle_ns
            )
            if (
                resident.active
                or resident.closing
                or resident.identity[0] in excluded_work_identifiers
                or deadline > now
            ):
                continue
            async with resident.lock:
                # Lock acquisition can schedule a newly admitted phase, renew
                # its idle deadline, or outlive this registration entirely.
                if (
                    self._residents.get(resident.identity[2]) is not resident
                    or resident.active
                    or resident.closing
                    or resident.identity[0] in excluded_work_identifiers
                ):
                    continue
                deadline = (
                    resident.park_at_utc_ns
                    if resident.park_at_utc_ns is not None
                    else resident.idle_since_utc_ns + self.maximum_idle_ns
                )
                if deadline > now:
                    continue
                await self._unregister_locked(resident)
                parked.append(resident.identity)
        return tuple(parked)
