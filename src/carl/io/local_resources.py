"""Physical resource borrowing beneath a single execution coordinator."""

from __future__ import annotations

from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager, contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

import anyio

from carl.core.resources import ResourceRequest

if TYPE_CHECKING:
    from carl.io.execution_owner import ExecutionOwnerLease


class PhysicalCleanupUncertain(RuntimeError):
    """Capacity must remain occupied until the worker's executors have stopped."""


def physical_cleanup_uncertain(error: BaseException) -> bool:
    """Keep physical credits occupied when any grouped cleanup is unconfirmed."""

    return isinstance(error, PhysicalCleanupUncertain) or (
        isinstance(error, BaseExceptionGroup)
        and any(physical_cleanup_uncertain(child) for child in error.exceptions)
    )


@dataclass(slots=True)
class _Limiter:
    available: int
    condition: anyio.Condition = field(default_factory=anyio.Condition)
    waiting: list[object] = field(default_factory=list)

    @asynccontextmanager
    async def borrow(self, units: int) -> AsyncIterator[None]:
        ticket = object()
        acquired = False
        try:
            async with self.condition:
                self.waiting.append(ticket)
                try:
                    while self.waiting[0] is not ticket or self.available < units:
                        await self.condition.wait()
                    self.waiting.pop(0)
                    self.available -= units
                    acquired = True
                    self.condition.notify_all()
                except BaseException:
                    if ticket in self.waiting:
                        self.waiting.remove(ticket)
                        self.condition.notify_all()
                    raise
            yield
        finally:
            if acquired:
                with anyio.CancelScope(shield=True):
                    async with self.condition:
                        self.available += units
                        self.condition.notify_all()


@dataclass(slots=True)
class LocalExecutionAllocation:
    """Owned physical work, with metered vectors shared by child task contexts."""

    requests: tuple[ResourceRequest, ...]
    owner_identity: ExecutionOwnerLease
    unmetered_resources: frozenset[str] = field(default=frozenset(), kw_only=True)
    closing: bool = False
    closed: bool = False
    poisoned: bool = False
    _active: int = 0
    _limits: dict[str, int] = field(default_factory=dict)
    _limiters: dict[str, _Limiter] = field(default_factory=dict)
    _borrowers: dict[tuple[int, str], int] = field(default_factory=dict)
    _weights: dict[tuple[int, str], int] = field(default_factory=dict)
    _idle: anyio.Event = field(default_factory=anyio.Event)

    def __post_init__(self) -> None:
        self._limits = {request.name: request.units for request in self.requests}
        if len(self._limits) != len(self.requests):
            raise ValueError("Local execution resources must be unique")
        _ = self.owner_identity.descriptor
        self._idle.set()

    def validate(self, name: str, units: int = 1) -> None:
        if type(units) is not int or units < 1:
            raise ValueError("Resource borrow weight must be a positive integer")
        if self.poisoned:
            raise PhysicalCleanupUncertain("Local execution cleanup is unconfirmed")
        if self.closing or self.closed:
            raise RuntimeError("Local execution has stopped accepting physical work")
        _ = self.owner_identity.descriptor
        if name in self.unmetered_resources:
            return
        if units > self._limits.get(name, 0):
            raise ValueError(f"Local execution did not reserve {units} units of {name}")
        key = anyio.get_current_task().id, name
        if key in self._weights and units > self._weights[key]:
            raise ValueError("Cannot increase a nested resource borrow above its held weight")

    def _begin(self, key: tuple[int, str], units: int) -> None:
        if not self._active:
            self._idle = anyio.Event()
        self._active += 1
        self._borrowers[key] = self._borrowers.get(key, 0) + 1
        self._weights.setdefault(key, units)

    def _end(self, key: tuple[int, str]) -> None:
        self._borrowers[key] -= 1
        if not self._borrowers[key]:
            del self._borrowers[key]
            del self._weights[key]
        self._active -= 1
        if not self._active:
            self._idle.set()

    @asynccontextmanager
    async def borrow(self, name: str, units: int = 1) -> AsyncIterator[None]:
        self.validate(name, units)
        key = anyio.get_current_task().id, name
        if name in self.unmetered_resources:
            previous_weight = self._weights.get(key)
            self._begin(key, units)
            self._weights[key] = max(self._weights[key], units)
            try:
                yield
            finally:
                self._end(key)
                if previous_weight is not None:
                    self._weights[key] = previous_weight
            return
        if key in self._borrowers:
            self._begin(key, self._weights[key])
            try:
                yield
            finally:
                self._end(key)
            return
        limiter = self._limiters.setdefault(name, _Limiter(self._limits[name]))
        async with limiter.borrow(units):
            self.validate(name, units)
            self._begin(key, units)
            try:
                yield
            finally:
                self._end(key)

    def borrowed_guard_descriptor(self, name: str, units: int = 1) -> int:
        self.validate(name, units)
        key = anyio.get_current_task().id, name
        if not self._borrowers.get(key) or (
            name not in self.unmetered_resources and self._weights[key] < units
        ):
            raise RuntimeError("Physical guard inheritance requires an active resource borrow")
        return self.owner_identity.descriptor

    def invalidate(self, name: str) -> None:
        _ = self.borrowed_guard_descriptor(name)
        self.poisoned = True

    async def aclose(self) -> None:
        self.closing = True
        with anyio.CancelScope(shield=True):
            await self._idle.wait()
        self.closed = True
        if self.poisoned:
            raise PhysicalCleanupUncertain("Physical executor cleanup must precede capacity reuse")


_CURRENT: ContextVar[LocalExecutionAllocation | None] = ContextVar(
    "carl_local_execution_resources", default=None
)


def current_local_execution() -> LocalExecutionAllocation | None:
    return _CURRENT.get()


@contextmanager
def detached_local_execution() -> Iterator[None]:
    """Service tasks have their own requests, independent of a submitting phase."""
    token = _CURRENT.set(None)
    try:
        yield
    finally:
        _CURRENT.reset(token)


@asynccontextmanager
async def local_execution_resources(
    requests: tuple[ResourceRequest, ...],
    owner_identity: ExecutionOwnerLease,
    *,
    unmetered_resources: frozenset[str] = frozenset(),
) -> AsyncIterator[LocalExecutionAllocation]:
    """Bind physical ownership and metered credits, then drain all physical borrowers."""
    if _CURRENT.get() is not None:
        raise ValueError("Execution allocations cannot be nested; borrow the current vector")
    allocation = LocalExecutionAllocation(
        requests, owner_identity, unmetered_resources=unmetered_resources
    )
    token = _CURRENT.set(allocation)
    try:
        yield allocation
    finally:
        try:
            await allocation.aclose()
        finally:
            _CURRENT.reset(token)
