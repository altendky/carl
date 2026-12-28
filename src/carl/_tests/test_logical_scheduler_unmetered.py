"""Unmetered resources keep physical ownership and fairness without finite credits."""

# Inspect coordinator accounting and poison state without starting providers.
# pyright: reportPrivateUsage=false

from collections.abc import Awaitable, Callable
from time import time_ns

import anyio
import pytest

from carl._tests.test_logical_scheduler import anyio_backend as anyio_backend
from carl.core.fair_scheduling import FairLane, SchedulingContext, SchedulingServiceClass
from carl.core.resources import ResourceRequest
from carl.io.local_resources import PhysicalCleanupUncertain
from carl.io.logical_scheduler import LogicalScheduler, LogicalTask, release_current_resources

pytestmark = pytest.mark.anyio


def _task(
    identifier: str,
    resources: tuple[ResourceRequest, ...],
    run: Callable[[], Awaitable[LogicalTask | None]],
    *,
    service: SchedulingServiceClass = SchedulingServiceClass.BACKGROUND,
) -> LogicalTask:
    return LogicalTask(
        identifier,
        resources,
        SchedulingContext(root_request_identifier=identifier, service_class=service),
        run,
        time_ns(),
    )


async def test_unmetered_cpu_exceeds_old_weight_and_occupancy_cap_but_keeps_running_bound() -> None:
    configured = {"cpu": 4, "http": 25}
    scheduler = LogicalScheduler(
        configured, unmetered_resources=frozenset({"cpu"}), maximum_running=6
    )
    scheduler.on_resources_released = scheduler.request_intake_refresh
    released, six_running = anyio.Event(), anyio.Event()
    started: list[str] = []

    def phase(identifier: str) -> Callable[[], Awaitable[None]]:
        async def run() -> None:
            started.append(identifier)
            if len(started) == 6:
                six_running.set()
            await released.wait()

        return run

    for index in range(10):
        identifier = str(index)
        scheduler.submit(
            _task(identifier, (ResourceRequest(name="cpu", units=8),), phase(identifier))
        )
    assert configured["cpu"] == 4
    assert "cpu" not in scheduler.capacities
    assert all(value.lane is FairLane.CPU for value in scheduler._descriptors.values())
    async with scheduler.managed():
        with anyio.fail_after(2):
            await six_running.wait()
        assert scheduler.occupied == {"cpu": 48}
        assert scheduler.running_count == 6 and scheduler.pending_count == 4
        assert scheduler._drain is None
        released.set()
        with anyio.fail_after(2):
            await scheduler.wait_idle()
    assert len(started) == 10 and scheduler.occupied == {}
    assert scheduler.intake_generation == 0


async def test_unmetered_cpu_mixed_vectors_keep_http_cap_and_only_http_release_refreshes() -> None:
    scheduler = LogicalScheduler({"cpu": 4, "http": 1}, unmetered_resources=frozenset({"cpu"}))
    scheduler.on_resources_released = scheduler.request_intake_refresh
    mixed_release, mixed_started = anyio.Event(), anyio.Event()
    cpu_release, cpu_finished = anyio.Event(), anyio.Event()
    next_release, next_started = anyio.Event(), anyio.Event()

    async def mixed() -> None:
        mixed_started.set()
        await mixed_release.wait()

    async def cpu() -> None:
        await cpu_release.wait()
        release_current_resources()
        cpu_finished.set()

    async def next_mixed() -> None:
        next_started.set()
        await next_release.wait()

    mixed_vector = (ResourceRequest(name="cpu", units=8), ResourceRequest(name="http"))
    scheduler.submit(_task("mixed", mixed_vector, mixed))
    scheduler.submit(_task("cpu", (ResourceRequest(name="cpu", units=8),), cpu))
    scheduler.submit(_task("next", mixed_vector, next_mixed))
    async with scheduler.managed():
        with anyio.fail_after(2):
            await mixed_started.wait()
        assert scheduler.occupied == {"cpu": 16, "http": 1}
        assert not next_started.is_set()
        cpu_release.set()
        with anyio.fail_after(2):
            await cpu_finished.wait()
        assert scheduler.intake_generation == 0
        assert scheduler.occupied == {"cpu": 8, "http": 1}
        mixed_release.set()
        with anyio.fail_after(2):
            while scheduler.intake_generation != 1:
                await anyio.lowlevel.checkpoint()
        assert not next_started.is_set()
        scheduler.complete_intake_refresh(scheduler.intake_generation)
        with anyio.fail_after(2):
            await next_started.wait()
        assert scheduler.occupied == {"cpu": 8, "http": 1}
        next_release.set()
        with anyio.fail_after(2):
            await scheduler.wait_idle()
    assert scheduler.intake_generation == 2 and scheduler.occupied == {}


async def test_unmetered_cpu_preserves_interactive_burst_and_cpu_lane() -> None:
    scheduler = LogicalScheduler(
        {"cpu": 4}, unmetered_resources=frozenset({"cpu"}), maximum_running=1
    )
    order: list[str] = []

    def phase(identifier: str) -> Callable[[], Awaitable[None]]:
        async def run() -> None:
            order.append(identifier)

        return run

    for identifier, service in (
        ("B", SchedulingServiceClass.BACKGROUND),
        *((f"I{index}", SchedulingServiceClass.INTERACTIVE) for index in range(4)),
    ):
        scheduler.submit(
            _task(identifier, (ResourceRequest(name="cpu"),), phase(identifier), service=service)
        )
    async with scheduler.managed():
        with anyio.fail_after(2):
            await scheduler.wait_idle()
    assert order == ["I0", "I1", "I2", "B", "I3"]
    assert scheduler._sequence == {FairLane.CPU: 5}


async def test_unmetered_persistent_resources_keep_other_caps_and_identity_bound() -> None:
    scheduler = LogicalScheduler(
        {"cpu": 4, "http": 1}, unmetered_resources=frozenset({"cpu"}), maximum_persistent=2
    )
    mixed = (ResourceRequest(name="cpu", units=8), ResourceRequest(name="http"))
    assert scheduler.reserve_persistent("first", mixed)
    assert not scheduler.reserve_persistent("http-blocked", mixed)
    assert scheduler.reserve_persistent("second", (ResourceRequest(name="cpu", units=9),))
    assert not scheduler.reserve_persistent("frontier-blocked", (ResourceRequest(name="cpu"),))
    assert scheduler.occupied == {"cpu": 17, "http": 1}
    scheduler.release_persistent("first")
    scheduler.release_persistent("second")
    assert scheduler.occupied == {}


async def test_unmetered_cpu_still_poisoned_after_uncertain_physical_cleanup() -> None:
    scheduler = LogicalScheduler({"cpu": 4}, unmetered_resources=frozenset({"cpu"}))
    scheduler.on_resources_released = scheduler.request_intake_refresh

    async def uncertain() -> None:
        raise PhysicalCleanupUncertain("physical cleanup is uncertain")

    scheduler.submit(_task("uncertain", (ResourceRequest(name="cpu", units=8),), uncertain))
    with pytest.raises(BaseExceptionGroup) as caught:
        async with scheduler.managed():
            await anyio.sleep_forever()
    expected, unexpected = caught.value.split(PhysicalCleanupUncertain)
    assert expected is not None and unexpected is None
    assert scheduler._fatal
    assert scheduler.occupied == {"cpu": 8}
    assert scheduler.intake_generation == 0


async def test_default_scheduler_retains_cpu_weight_and_occupancy_limits() -> None:
    scheduler = LogicalScheduler({"cpu": 4})
    release, full = anyio.Event(), anyio.Event()
    entered = 0

    async def phase() -> None:
        nonlocal entered
        entered += 1
        if entered == 4:
            full.set()
        await release.wait()

    with pytest.raises(ValueError, match="unavailable resource vector"):
        scheduler.submit(_task("too-heavy", (ResourceRequest(name="cpu", units=8),), phase))
    for index in range(6):
        scheduler.submit(_task(str(index), (ResourceRequest(name="cpu"),), phase))
    async with scheduler.managed():
        with anyio.fail_after(2):
            await full.wait()
        assert scheduler.capacities["cpu"] == 4
        assert scheduler.occupied == {"cpu": 4}
        assert scheduler.running_count == 4 and scheduler.pending_count == 2
        release.set()
        with anyio.fail_after(2):
            await scheduler.wait_idle()
