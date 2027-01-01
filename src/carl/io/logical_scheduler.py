"""One bounded, event-driven admission owner for ordinary and resident phases."""

# The task-local release helper is part of this coordinator's implementation.
# pyright: reportPrivateUsage=false

from __future__ import annotations

from collections.abc import AsyncGenerator, Awaitable, Callable, Generator
from contextlib import asynccontextmanager, contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from time import time_ns

import anyio

from carl.core.fair_cpu import CpuDrainCandidate, CpuDrainIntent, choose_cpu_drain
from carl.core.fair_scheduling import (
    FAIR_AGING_NS,
    FAIR_INTERACTIVE_BURST,
    FairLane,
    SchedulingContext,
    SchedulingServiceClass,
)
from carl.core.json import encode_json
from carl.core.resources import ResourceRequest
from carl.io.fair_offer import lane_for

# Marks a phase whose requests are limited by the network session pool. It bounds how many
# phases may queue there, and replaces the HTTP capacity that would limit them twice.
SESSION_POOL_RESOURCE = "session_pool"


@dataclass(frozen=True, slots=True)
class LogicalTask:
    identifier: str
    resources: tuple[ResourceRequest, ...]
    scheduling: SchedulingContext
    run: Callable[[], Awaitable[LogicalTask | None]]
    ready_since_utc_ns: int
    not_before_utc_ns: int = 0
    priority: int = 0
    signature: str = ""
    blocked: bool = False
    on_cancel: Callable[[], Awaitable[None]] | None = None


@dataclass(slots=True)
class _Running:
    task: LogicalTask
    scope: anyio.CancelScope
    released: bool = False
    task_identifier: int | None = None


@dataclass(frozen=True, slots=True)
class _PhaseDescriptors:
    lane: FairLane
    workspace: tuple[FairLane, str, str]
    root: tuple[FairLane, str]


_CURRENT_RESERVATION: ContextVar[tuple[LogicalScheduler, str] | None] = ContextVar(
    "logical_execution_reservation", default=None
)


def release_current_resources() -> None:
    """Release a completed physical vector while its publication remains inflight."""

    current = _CURRENT_RESERVATION.get()
    if current is None:
        return
    scheduler, identifier = current
    running = scheduler._running[identifier]
    if running.task_identifier != anyio.get_current_task().id:
        raise RuntimeError("Only the phase owner may release its resource vector")
    from carl.io.local_resources import current_local_execution

    if current_local_execution() is not None:
        raise RuntimeError("Physical execution must finish before releasing its vector")
    scheduler._release(running)


@dataclass
class LogicalScheduler:
    capacities: dict[str, int]
    unmetered_resources: frozenset[str] = field(default=frozenset(), kw_only=True)
    maximum_ready: int = 256
    metadata_count: int = 4
    maximum_running: int = 64
    maximum_persistent: int = 64
    utc_now_ns: Callable[[], int] = time_ns
    on_resources_released: Callable[[], None] | None = None
    _ready: dict[str, LogicalTask] = field(default_factory=dict, init=False)
    _running: dict[str, _Running] = field(default_factory=dict, init=False)
    _descriptors: dict[str, _PhaseDescriptors] = field(default_factory=dict, init=False)
    _occupied: dict[str, int] = field(default_factory=dict, init=False)
    _persistent: dict[str, tuple[ResourceRequest, ...]] = field(default_factory=dict, init=False)
    _sequence: dict[FairLane, int] = field(default_factory=dict, init=False)
    _streak: dict[FairLane, int] = field(default_factory=dict, init=False)
    _workspace: dict[tuple[FairLane, str, str], int] = field(default_factory=dict, init=False)
    _root: dict[tuple[FairLane, str], int] = field(default_factory=dict, init=False)
    _drain: CpuDrainIntent | None = field(default=None, init=False)
    _drain_retry: int = field(default=0, init=False)
    _wake: anyio.Event = field(default_factory=anyio.Event, init=False)
    _idle: anyio.Event = field(default_factory=anyio.Event, init=False)
    _tasks: anyio.abc.TaskGroup | None = field(default=None, init=False)
    _closed: bool = field(default=False, init=False)
    _fatal: bool = field(default=False, init=False)
    _admission_pauses: int = field(default=0, init=False)
    _intake_generation: int = field(default=0, init=False)
    _completed_intake_generation: int = field(default=0, init=False)

    def __post_init__(self) -> None:
        if (
            not 1 <= self.maximum_ready <= 256
            or self.metadata_count < 1
            or self.maximum_running < 1
            or not 1 <= self.maximum_persistent <= 256
        ):
            raise ValueError("Logical scheduling bounds are invalid")
        if any(type(value) is not int or value < 1 for value in self.capacities.values()):
            raise ValueError("Logical resource capacities must be positive integers")
        if any(type(name) is not str or not name for name in self.unmetered_resources):
            raise ValueError("Unmetered resource names must be nonempty strings")
        self.unmetered_resources = frozenset(self.unmetered_resources)
        self.capacities = {
            name: capacity
            for name, capacity in self.capacities.items()
            if name not in self.unmetered_resources
        }
        self._idle.set()

    @staticmethod
    def _counted(resources: tuple[ResourceRequest, ...]) -> tuple[ResourceRequest, ...]:
        if all(request.name != SESSION_POOL_RESOURCE for request in resources):
            return resources
        return tuple(request for request in resources if request.name != "http")

    @property
    def occupied(self) -> dict[str, int]:
        return dict(self._occupied)

    @property
    def pending_count(self) -> int:
        return len(self._ready)

    @property
    def running_count(self) -> int:
        return len(self._running)

    @property
    def ready_tasks(self) -> tuple[LogicalTask, ...]:
        return tuple(self._ready.values())

    @property
    def running_tasks(self) -> tuple[LogicalTask, ...]:
        return tuple(running.task for running in self._running.values())

    @property
    def intake_generation(self) -> int:
        return self._intake_generation

    def request_intake_refresh(self) -> None:
        self._intake_generation += 1

    def complete_intake_refresh(self, generation: int) -> None:
        if not 0 <= generation <= self._intake_generation:
            raise ValueError("Intake completion must name an observed generation")
        self._completed_intake_generation = max(self._completed_intake_generation, generation)
        self.wake()

    @contextmanager
    def pause_admission(self) -> Generator[None]:
        """Keep the current physical work running while preparing a ready batch."""
        self._admission_pauses += 1
        try:
            yield
        finally:
            self._admission_pauses -= 1
            self.wake()

    def wake(self) -> None:
        self._wake.set()

    def reserve_persistent(self, identifier: str, resources: tuple[ResourceRequest, ...]) -> bool:
        """Reserve resident lifetime capacity independently of ready phase credits."""

        if self._closed or self._fatal:
            raise RuntimeError("Logical scheduler is closed")
        if not identifier or identifier != identifier.strip() or not resources:
            raise ValueError("Persistent reservations require an identity and resource vector")
        names = tuple(request.name for request in resources)
        if len(names) != len(set(names)):
            raise ValueError("Persistent resource vectors may not repeat a budget")
        resources = tuple(sorted(resources, key=lambda request: request.name))
        existing = self._persistent.get(identifier)
        if existing is not None:
            if existing != resources:
                raise ValueError("A persistent reservation cannot change its resource vector")
            return True
        if len(self._persistent) >= self.maximum_persistent or any(
            request.name not in self.unmetered_resources
            and self._occupied.get(request.name, 0) + request.units
            > self.capacities.get(request.name, 0)
            for request in resources
        ):
            return False
        self._persistent[identifier] = resources
        for request in resources:
            self._occupied[request.name] = self._occupied.get(request.name, 0) + request.units
        return True

    def release_persistent(self, identifier: str) -> None:
        """Return an exact resident reservation after physical cleanup is proven."""

        resources = self._persistent.pop(identifier)
        for request in resources:
            self._occupied[request.name] -= request.units
            if self._occupied[request.name] == 0:
                del self._occupied[request.name]
        self.wake()

    def submit(self, task: LogicalTask) -> None:
        if self._closed or self._fatal:
            raise RuntimeError("Logical scheduler is closed")
        if task.identifier in self._ready or task.identifier in self._running:
            raise ValueError("A logical phase is already scheduled")
        if len(self._ready) + len(self._running) >= self.maximum_ready:
            raise ValueError("Logical ready frontier is full")
        names = tuple(request.name for request in task.resources)
        if len(names) != len(set(names)) or any(
            request.name not in self.unmetered_resources
            and request.units > self.capacities.get(request.name, 0)
            for request in self._counted(task.resources)
        ):
            raise ValueError("A logical phase requires an unavailable resource vector")
        if self._idle.is_set():
            self._idle = anyio.Event()
        self._ready[task.identifier] = task
        lane = lane_for(task.resources)
        descriptor = _PhaseDescriptors(
            lane, self._workspace_key(task, lane), (lane, task.scheduling.root_request_identifier)
        )
        self._descriptors[task.identifier] = descriptor
        _ = self._workspace.setdefault(descriptor.workspace, self._sequence.get(lane, 0))
        _ = self._root.setdefault(descriptor.root, self._sequence.get(lane, 0))
        self.wake()

    def unblock(self, identifier: str) -> None:
        self.set_blocked(identifier, blocked=False)

    def set_blocked(self, identifier: str, *, blocked: bool) -> None:
        from dataclasses import replace

        task = self._ready.get(identifier)
        if task is not None and task.blocked != blocked:
            self._ready[identifier] = replace(task, blocked=blocked)
            self.wake()

    def remove_ready(self, identifier: str) -> LogicalTask | None:
        """Withdraw an unstarted continuation without cancelling logical work."""
        task = self._ready.pop(identifier, None)
        if task is not None:
            del self._descriptors[identifier]
            self._mark_idle()
            self.wake()
        return task

    async def cancel(self, identifier: str) -> None:
        running = self._running.get(identifier)
        if running is not None:
            running.scope.cancel()
            return
        task = self._ready.pop(identifier, None)
        if task is not None:
            del self._descriptors[identifier]
            if task.on_cancel is not None:
                await task.on_cancel()
        self._mark_idle()
        self.wake()

    async def wait_idle(self) -> None:
        await self._idle.wait()

    @asynccontextmanager
    async def managed(self) -> AsyncGenerator[LogicalScheduler]:
        if self._tasks is not None or self._closed:
            raise RuntimeError("Logical scheduler may only run once")
        try:
            async with anyio.create_task_group() as tasks:
                self._tasks = tasks
                _ = tasks.start_soon(self._coordinate)
                try:
                    yield self
                finally:
                    self._closed = True
                    tasks.cancel_scope.cancel()
        finally:
            self._tasks = None

    @staticmethod
    def _workspace_key(task: LogicalTask, lane: FairLane) -> tuple[FairLane, str, str]:
        context = task.scheduling
        key = encode_json(
            ["workspace", context.workspace_identifier]
            if context.workspace_identifier is not None
            else ["root", context.root_request_identifier]
        )
        return lane, context.service_class.value, key

    def _order(self, task: LogicalTask, lane: FairLane, now: int) -> tuple[object, ...]:
        context = task.scheduling
        prefer_interactive = self._streak.get(lane, 0) < FAIR_INTERACTIVE_BURST
        preferred = (
            context.service_class is SchedulingServiceClass.INTERACTIVE
        ) == prefer_interactive
        descriptor = self._descriptors[task.identifier]
        workspace = descriptor.workspace
        aged = task.ready_since_utc_ns <= now - FAIR_AGING_NS
        return (
            0 if preferred else 1,
            self._workspace[workspace],
            workspace[2],
            self._root[descriptor.root],
            context.root_request_identifier,
            0 if aged else 1,
            task.ready_since_utc_ns if aged else 0,
            task.identifier if aged else "",
            -task.priority,
            task.not_before_utc_ns,
            task.ready_since_utc_ns,
            task.identifier,
        )

    def _choose(self, now: int) -> LogicalTask | None:
        for lane in FairLane:
            candidates = sorted(
                (
                    task
                    for task in self._ready.values()
                    if not task.blocked
                    and task.not_before_utc_ns <= now
                    and self._descriptors[task.identifier].lane is lane
                    and all(
                        request.name == "cpu"
                        or request.name in self.unmetered_resources
                        or self._occupied.get(request.name, 0) + request.units
                        <= self.capacities[request.name]
                        for request in self._counted(task.resources)
                    )
                ),
                key=lambda task: self._order(task, lane, now),
            )
            if (
                lane is FairLane.METADATA
                and sum(not running.task.resources for running in self._running.values())
                >= self.metadata_count
            ):
                continue
            if lane is FairLane.CPU and "cpu" not in self.unmetered_resources:
                decision = choose_cpu_drain(
                    [
                        CpuDrainCandidate(
                            task.identifier,
                            task.signature,
                            next(
                                request.units for request in task.resources if request.name == "cpu"
                            ),
                            task.ready_since_utc_ns,
                        )
                        for task in candidates
                    ],
                    current=self._drain,
                    now_utc_ns=now,
                    capacity=self.capacities.get("cpu", 1),
                    occupied_units=self._occupied.get("cpu", 0),
                    retry_not_before_utc_ns=self._drain_retry,
                )
                self._drain, self._drain_retry = decision.intent, decision.retry_not_before_utc_ns
                if self._drain is not None:
                    candidates = [
                        task for task in candidates if task.identifier == self._drain.identifier
                    ]
            for task in candidates:
                if all(
                    request.name in self.unmetered_resources
                    or self._occupied.get(request.name, 0) + request.units
                    <= self.capacities[request.name]
                    for request in self._counted(task.resources)
                ):
                    return task
        return None

    def _charge(self, task: LogicalTask) -> None:
        descriptor = self._descriptors[task.identifier]
        lane = descriptor.lane
        sequence = self._sequence.get(lane, 0) + 1
        self._sequence[lane] = sequence
        self._workspace[descriptor.workspace] = sequence
        self._root[descriptor.root] = sequence
        self._streak[lane] = (
            min(FAIR_INTERACTIVE_BURST, self._streak.get(lane, 0) + 1)
            if task.scheduling.service_class is SchedulingServiceClass.INTERACTIVE
            else 0
        )
        if (
            lane is FairLane.CPU
            and self._drain is not None
            and self._drain.identifier == task.identifier
        ):
            self._drain = None

    def _mark_idle(self) -> None:
        active = [*self._ready.values(), *(running.task for running in self._running.values())]
        workspaces = {self._descriptors[task.identifier].workspace[1:] for task in active}
        roots = {self._descriptors[task.identifier].root[1] for task in active}
        self._workspace = {
            key: value for key, value in self._workspace.items() if key[1:] in workspaces
        }
        self._root = {key: value for key, value in self._root.items() if key[1] in roots}
        if not self._ready and not self._running:
            self._idle.set()

    def _release(self, running: _Running) -> None:
        if running.released:
            return
        running.released = True
        for request in self._counted(running.task.resources):
            self._occupied[request.name] -= request.units
            if self._occupied[request.name] == 0:
                del self._occupied[request.name]
        if (
            any(request.name not in self.unmetered_resources for request in running.task.resources)
            and self.on_resources_released is not None
        ):
            self.on_resources_released()
        self.wake()

    async def _coordinate(self) -> None:
        assert self._tasks is not None
        while True:
            event = self._wake
            now = self.utc_now_ns()
            while (
                self._admission_pauses == 0
                and self._completed_intake_generation == self._intake_generation
                and len(self._running) < self.maximum_running
                and (task := self._choose(now)) is not None
            ):
                _ = self._ready.pop(task.identifier)
                scope = anyio.CancelScope()
                self._running[task.identifier] = _Running(task, scope)
                for request in self._counted(task.resources):
                    self._occupied[request.name] = (
                        self._occupied.get(request.name, 0) + request.units
                    )
                self._charge(task)
                _ = self._tasks.start_soon(self._execute, task, scope)
            deadlines = [
                task.not_before_utc_ns
                for task in self._ready.values()
                if not task.blocked and task.not_before_utc_ns > now
            ]
            if deadlines:
                with anyio.move_on_after(
                    max(0, (min(deadlines) - self.utc_now_ns()) / 1_000_000_000)
                ):
                    await event.wait()
            else:
                await event.wait()
            self._wake = anyio.Event()

    async def _execute(self, task: LogicalTask, scope: anyio.CancelScope) -> None:
        continuation: LogicalTask | None = None
        safe = True
        running = self._running[task.identifier]
        running.task_identifier = anyio.get_current_task().id
        reservation = _CURRENT_RESERVATION.set((self, task.identifier))
        try:
            with scope:
                await anyio.lowlevel.checkpoint_if_cancelled()
                continuation = await task.run()
            if scope.cancel_called and task.on_cancel is not None:
                release_current_resources()
                with anyio.CancelScope(shield=True):
                    await task.on_cancel()
        except BaseException as error:
            from carl.io.local_resources import physical_cleanup_uncertain

            if physical_cleanup_uncertain(error):
                safe = False
                self._fatal = True
            raise
        finally:
            if safe:
                self._release(running)
            _ = self._running.pop(task.identifier)
            del self._descriptors[task.identifier]
            _CURRENT_RESERVATION.reset(reservation)
            if continuation is not None and not scope.cancel_called and not self._closed and safe:
                self.submit(continuation)
            self._mark_idle()
            self.wake()
