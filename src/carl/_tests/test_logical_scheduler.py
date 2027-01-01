"""A bounded local coordinator admits useful phases without database polling."""

from __future__ import annotations

import threading
from collections.abc import Awaitable, Callable
from pathlib import Path
from time import time_ns

import anyio
import pytest

from carl.core.fair_scheduling import FAIR_AGING_NS, SchedulingContext, SchedulingServiceClass
from carl.core.resources import ResourceRequest
from carl.io.execution_owner import ExecutionOwnerLease
from carl.io.local_resources import PhysicalCleanupUncertain, local_execution_resources
from carl.io.logical_scheduler import (
    SESSION_POOL_RESOURCE,
    LogicalScheduler,
    LogicalTask,
    release_current_resources,
)
from carl.io.resource_permits import run_cpu

pytestmark = pytest.mark.anyio


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


async def test_fixed_work_fills_both_vectors_with_bounded_phase_tasks() -> None:
    scheduler = LogicalScheduler({"cpu": 2, "http": 2}, maximum_ready=32)
    released = anyio.Event()
    full = anyio.Event()
    calls: list[tuple[str, int]] = []
    peak = {"cpu": 0, "http": 0}

    def phase(identifier: str, step: int) -> LogicalTask:
        resource = "cpu" if step % 2 == 0 else "http"

        async def run() -> LogicalTask | None:
            calls.append((identifier, step))
            for name, count in scheduler.occupied.items():
                assert count <= 2
                peak[name] = max(peak[name], count)
            if scheduler.running_count == 4:
                full.set()
            await released.wait()
            await anyio.lowlevel.checkpoint()
            return phase(identifier, step + 1) if step < 2 else None

        return LogicalTask(
            identifier,
            (ResourceRequest(name=resource),),
            SchedulingContext(root_request_identifier=identifier),
            run,
            time_ns(),
        )

    for index in range(24):
        scheduler.submit(phase(str(index), index % 2))
    async with scheduler.managed():
        with anyio.fail_after(2):
            await full.wait()
        assert scheduler.running_count == 4
        assert scheduler.pending_count == 20
        released.set()
        with anyio.fail_after(3):
            await scheduler.wait_idle()
    assert len(calls) == 60
    assert peak == {"cpu": 2, "http": 2}


async def test_session_pool_phases_neither_use_nor_wait_for_http_capacity() -> None:
    scheduler = LogicalScheduler({"http": 1, SESSION_POOL_RESOURCE: 2})
    released = anyio.Event()
    started: set[str] = set()

    def phase(identifier: str, *resources: str) -> LogicalTask:
        async def run() -> None:
            started.add(identifier)
            await released.wait()

        return LogicalTask(
            identifier,
            tuple(ResourceRequest(name=name) for name in resources),
            SchedulingContext(root_request_identifier=identifier),
            run,
            time_ns(),
        )

    for index in range(3):
        scheduler.submit(phase(f"pooled-{index}", "http", SESSION_POOL_RESOURCE))
    for index in range(2):
        scheduler.submit(phase(f"http-{index}", "http"))
    async with scheduler.managed():
        with anyio.fail_after(3):
            while scheduler.running_count < 3:
                await anyio.sleep(0.001)
            await anyio.wait_all_tasks_blocked()
            assert scheduler.occupied == {"http": 1, SESSION_POOL_RESOURCE: 2}
            assert sum(name.startswith("pooled") for name in started) == 2
            released.set()
            await scheduler.wait_idle()
    assert len(started) == 5 and scheduler.occupied == {}


async def test_prefill_pause_preserves_burst_choice_across_async_intake() -> None:
    scheduler = LogicalScheduler({"cpu": 1})
    sequence: list[str] = []

    def task(identifier: str, service: SchedulingServiceClass) -> LogicalTask:
        async def run() -> None:
            sequence.append(identifier)

        return LogicalTask(
            identifier,
            (ResourceRequest(name="cpu"),),
            SchedulingContext(root_request_identifier=identifier, service_class=service),
            run,
            time_ns(),
        )

    async with scheduler.managed():
        with scheduler.pause_admission():
            scheduler.submit(task("B", SchedulingServiceClass.BACKGROUND))
            await anyio.sleep(0.01)
            for index in range(3):
                scheduler.submit(task(f"I{index}", SchedulingServiceClass.INTERACTIVE))
                await anyio.lowlevel.checkpoint()
            assert sequence == []
        with anyio.fail_after(2):
            await scheduler.wait_idle()
    assert sequence == ["I0", "I1", "I2", "B"]


async def test_mid_intake_physical_release_requires_another_generation(tmp_path: Path) -> None:
    owner = ExecutionOwnerLease.acquire(tmp_path / "private.sqlite3")
    scheduler = LogicalScheduler({"cpu": 2})
    scheduler.on_resources_released = scheduler.request_intake_refresh
    releases = [anyio.Event(), anyio.Event()]
    physical_started = [anyio.Event(), anyio.Event()]
    publication = anyio.Event()
    second_started = anyio.Event()

    def first(index: int) -> LogicalTask:
        async def run() -> None:
            async with local_execution_resources((ResourceRequest(name="cpu"),), owner):
                physical_started[index].set()
                await releases[index].wait()
            release_current_resources()
            await publication.wait()

        return LogicalTask(
            str(index),
            (ResourceRequest(name="cpu"),),
            SchedulingContext(root_request_identifier=str(index)),
            run,
            time_ns(),
        )

    async def second() -> None:
        second_started.set()

    try:
        scheduler.submit(first(0))
        scheduler.submit(first(1))
        async with scheduler.managed():
            with anyio.fail_after(2):
                for event in physical_started:
                    await event.wait()
            scheduler.submit(
                LogicalTask(
                    "next",
                    (ResourceRequest(name="cpu"),),
                    SchedulingContext(root_request_identifier="next"),
                    second,
                    time_ns(),
                )
            )
            releases[0].set()
            with anyio.fail_after(2):
                while scheduler.intake_generation < 1:
                    await anyio.sleep(0.001)
            observed = scheduler.intake_generation
            assert scheduler.occupied == {"cpu": 1}
            with scheduler.pause_admission():
                releases[1].set()
                with anyio.fail_after(2):
                    while scheduler.intake_generation < 2:
                        await anyio.sleep(0.001)
                scheduler.complete_intake_refresh(observed)
            await anyio.sleep(0.01)
            assert scheduler.occupied == {} and not second_started.is_set()
            assert scheduler.running_count == 2  # Publication waits remain bounded/inflight.
            scheduler.complete_intake_refresh(scheduler.intake_generation)
            with anyio.fail_after(2):
                await second_started.wait()
            publication.set()
            with anyio.fail_after(2):
                await scheduler.wait_idle()
    finally:
        publication.set()
        for event in releases:
            event.set()
        owner.close()
    assert scheduler.occupied == {}


async def test_fair_class_burst_workspace_and_root_turns_are_preserved() -> None:
    async def order(contexts: list[tuple[str, SchedulingContext]]) -> list[str]:
        scheduler = LogicalScheduler({"cpu": 1})
        admitted: list[str] = []
        for identifier, context in contexts:

            async def run(identifier: str = identifier) -> None:
                admitted.append(identifier)

            scheduler.submit(
                LogicalTask(identifier, (ResourceRequest(name="cpu"),), context, run, time_ns())
            )
        async with scheduler.managed():
            with anyio.fail_after(2):
                await scheduler.wait_idle()
        return admitted

    contexts = [
        (
            f"interactive-{index}",
            SchedulingContext(
                root_request_identifier=f"interactive-{index}",
                service_class=SchedulingServiceClass.INTERACTIVE,
            ),
        )
        for index in range(8)
    ]
    contexts.append(("background", SchedulingContext(root_request_identifier="background")))
    assert (await order(contexts))[3] == "background"
    contexts = [
        (
            f"{root}-{index}",
            SchedulingContext(root_request_identifier=root, workspace_identifier=workspace),
        )
        for root, workspace in (("A1", "A"), ("A2", "A"), ("B1", "B"))
        for index in range(3)
    ]
    assert (await order(contexts))[:3] == ["A1-0", "B1-0", "A2-0"]


async def test_aged_heavy_cpu_drain_does_not_reserve_other_resources() -> None:
    scheduler = LogicalScheduler({"cpu": 4, "http": 1})
    holder_running, http_running, release = anyio.Event(), anyio.Event(), anyio.Event()
    sequence: list[str] = []

    async def holder() -> None:
        holder_running.set()
        await release.wait()

    async def heavy() -> None:
        sequence.append("heavy")

    async def small() -> None:
        sequence.append("small")

    async def http() -> None:
        assert scheduler.occupied["cpu"] == 3
        http_running.set()

    def task(
        identifier: str,
        resource: str,
        units: int,
        run: Callable[[], Awaitable[None]],
        *,
        aged: bool = False,
    ) -> LogicalTask:
        return LogicalTask(
            identifier,
            (ResourceRequest(name=resource, units=units),),
            SchedulingContext(root_request_identifier=identifier),
            run,
            time_ns() - FAIR_AGING_NS - 1 if aged else time_ns(),
            signature=identifier,
        )

    scheduler.submit(task("holder", "cpu", 3, holder))
    async with scheduler.managed():
        await holder_running.wait()
        scheduler.submit(task("heavy", "cpu", 4, heavy, aged=True))
        scheduler.submit(task("small", "cpu", 1, small))
        scheduler.submit(task("http", "http", 1, http))
        with anyio.fail_after(2):
            await http_running.wait()
        assert sequence == []
        release.set()
        with anyio.fail_after(2):
            await scheduler.wait_idle()
    assert sequence == ["heavy", "small"]


async def test_deadline_and_explicit_dependency_wake_do_not_hold_resources() -> None:
    scheduler = LogicalScheduler({"cpu": 1})
    deadline = time_ns() + 30_000_000
    ran = anyio.Event()
    dependency = anyio.Event()

    async def future() -> None:
        assert time_ns() >= deadline
        ran.set()

    async def blocked() -> None:
        dependency.set()

    scheduler.submit(
        LogicalTask(
            "future",
            (ResourceRequest(name="cpu"),),
            SchedulingContext(root_request_identifier="future"),
            future,
            time_ns(),
            not_before_utc_ns=deadline,
        )
    )
    scheduler.submit(
        LogicalTask(
            "blocked",
            (),
            SchedulingContext(root_request_identifier="blocked"),
            blocked,
            time_ns(),
            blocked=False,
        )
    )
    scheduler.set_blocked("blocked", blocked=True)
    assert [task.identifier for task in scheduler.ready_tasks] == ["future", "blocked"]
    assert scheduler.ready_tasks[1].blocked
    assert scheduler.running_tasks == ()
    async with scheduler.managed():
        assert scheduler.occupied == {}
        with anyio.fail_after(2):
            await ran.wait()
        assert not dependency.is_set()
        scheduler.unblock("blocked")
        with anyio.fail_after(2):
            await scheduler.wait_idle()
        assert dependency.is_set()


async def test_cancelled_physical_thread_keeps_credit_until_it_finishes(tmp_path: Path) -> None:
    owner = ExecutionOwnerLease.acquire(tmp_path / "private.sqlite3")
    scheduler = LogicalScheduler({"cpu": 1})
    started, release = threading.Event(), threading.Event()
    second_started = anyio.Event()

    def physical() -> None:
        started.set()
        assert release.wait(3)

    async def first() -> None:
        async with local_execution_resources((ResourceRequest(name="cpu"),), owner):
            await run_cpu(physical)

    async def second() -> None:
        second_started.set()

    try:
        scheduler.submit(
            LogicalTask(
                "first",
                (ResourceRequest(name="cpu"),),
                SchedulingContext(root_request_identifier="first"),
                first,
                time_ns(),
            )
        )
        async with scheduler.managed():
            with anyio.fail_after(2):
                while not started.is_set():
                    await anyio.sleep(0.001)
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
            await anyio.sleep(0.02)
            assert not second_started.is_set()
            assert scheduler.occupied == {"cpu": 1}
            release.set()
            with anyio.fail_after(2):
                await scheduler.wait_idle()
            assert second_started.is_set()
    finally:
        release.set()
        owner.close()


async def test_uncertain_cleanup_poisons_coordinator_without_reusing_credit() -> None:
    scheduler = LogicalScheduler({"cpu": 1})

    async def uncertain() -> None:
        raise PhysicalCleanupUncertain("physical cleanup is uncertain")

    scheduler.submit(
        LogicalTask(
            "uncertain",
            (ResourceRequest(name="cpu"),),
            SchedulingContext(root_request_identifier="uncertain"),
            uncertain,
            time_ns(),
        )
    )
    with pytest.raises(BaseExceptionGroup) as caught:
        async with scheduler.managed():
            await anyio.sleep_forever()
    expected, unexpected = caught.value.split(PhysicalCleanupUncertain)
    assert expected is not None and unexpected is None
    assert scheduler.occupied == {"cpu": 1}


@pytest.mark.parametrize("resource", ("cpu", "http"))
async def test_publication_callbacks_are_bounded_after_vectors_are_released(resource: str) -> None:
    scheduler = LogicalScheduler({resource: 1}, maximum_running=2)
    release, two_waiting = anyio.Event(), anyio.Event()
    begun: list[int] = []

    def task(index: int) -> LogicalTask:
        async def run() -> None:
            release_current_resources()
            begun.append(index)
            if len(begun) == 2:
                two_waiting.set()
            await release.wait()

        return LogicalTask(
            str(index),
            (ResourceRequest(name=resource),),
            SchedulingContext(root_request_identifier=str(index)),
            run,
            time_ns(),
        )

    for index in range(3):
        scheduler.submit(task(index))
    async with scheduler.managed():
        with anyio.fail_after(2):
            await two_waiting.wait()
        assert scheduler.occupied == {}
        assert scheduler.running_count == 2 and scheduler.pending_count == 1
        assert len(begun) == 2
        release.set()
        with anyio.fail_after(2):
            await scheduler.wait_idle()
    assert len(begun) == 3


async def test_persistent_vectors_share_capacity_and_survive_phase_idle() -> None:
    scheduler = LogicalScheduler({"cpu": 1, "resident_sessions": 1, "resident_state_bytes": 8})
    vector = (
        ResourceRequest(name="resident_sessions"),
        ResourceRequest(name="resident_state_bytes", units=8),
    )
    assert scheduler.reserve_persistent("resident", vector)
    assert scheduler.reserve_persistent("resident", tuple(reversed(vector)))
    assert not scheduler.reserve_persistent("other", vector)
    assert scheduler.occupied == {"resident_sessions": 1, "resident_state_bytes": 8}
    with pytest.raises(ValueError, match="cannot change"):
        _ = scheduler.reserve_persistent("resident", (ResourceRequest(name="resident_sessions"),))
    with pytest.raises(KeyError):
        scheduler.release_persistent("not-the-owner")

    async def phase() -> None:
        assert scheduler.occupied == {"cpu": 1, "resident_sessions": 1, "resident_state_bytes": 8}

    scheduler.submit(
        LogicalTask(
            "phase",
            (ResourceRequest(name="cpu"),),
            SchedulingContext(root_request_identifier="root"),
            phase,
            time_ns(),
        )
    )
    async with scheduler.managed():
        with anyio.fail_after(2):
            await scheduler.wait_idle()
        assert scheduler.occupied == {"resident_sessions": 1, "resident_state_bytes": 8}
        scheduler.release_persistent("resident")
        assert scheduler.reserve_persistent("other", vector)
        scheduler.release_persistent("other")
    assert scheduler.occupied == {}


async def test_persistent_identity_frontier_is_bounded_and_shutdown_does_not_prove_cleanup() -> (
    None
):
    scheduler = LogicalScheduler({"resident_sessions": 2}, maximum_persistent=1)
    vector = (ResourceRequest(name="resident_sessions"),)
    assert scheduler.reserve_persistent("resident", vector)
    assert not scheduler.reserve_persistent("other", vector)
    assert not scheduler.reserve_persistent("unknown-budget", (ResourceRequest(name="unknown"),))
    async with scheduler.managed():
        await scheduler.wait_idle()
    assert scheduler.occupied == {"resident_sessions": 1}
    # The physical owner, rather than scheduler shutdown, proves cleanup and
    # returns the exact reservation. A second return cannot corrupt capacity.
    scheduler.release_persistent("resident")
    with pytest.raises(KeyError):
        scheduler.release_persistent("resident")
    assert scheduler.occupied == {}
