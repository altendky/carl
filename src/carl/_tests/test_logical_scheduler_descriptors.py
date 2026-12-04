"""Phase descriptors stay bounded and unchanged readiness updates stay silent."""

# Counters verify actual scheduler work, rather than wall-clock timing thresholds.
# pyright: reportPrivateUsage=false

from time import time_ns

import anyio
import pytest

from carl.core.fair_scheduling import FairLane, SchedulingContext
from carl.core.json import encode_json
from carl.core.resources import ResourceRequest
from carl.io import logical_scheduler
from carl.io.fair_offer import lane_for
from carl.io.logical_scheduler import LogicalScheduler, LogicalTask, release_current_resources

pytestmark = pytest.mark.anyio


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


async def test_fixed_256_work_cohort_derives_keys_once_per_phase_and_suppresses_noop_wakes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    scheduler = LogicalScheduler({"cpu": 4, "http": 4})
    lanes = encodings = wakes = 0
    original_lane, original_encode, original_wake = (
        lane_for,
        encode_json,
        scheduler.wake,
    )

    def counted_lane(resources: tuple[ResourceRequest, ...]) -> FairLane:
        nonlocal lanes
        lanes += 1
        return original_lane(resources)

    def counted_encode(value: object, *, indent: int | None = None) -> str:
        nonlocal encodings
        encodings += 1
        return original_encode(value, indent=indent)

    def counted_wake() -> None:
        nonlocal wakes
        wakes += 1
        original_wake()

    monkeypatch.setattr(logical_scheduler, "lane_for", counted_lane)
    monkeypatch.setattr(logical_scheduler, "encode_json", counted_encode)
    monkeypatch.setattr(scheduler, "wake", counted_wake)
    completed: list[tuple[int, int]] = []
    peak = {"cpu": 0, "http": 0}

    def phase(index: int, step: int) -> LogicalTask:
        async def run() -> LogicalTask | None:
            assert len(scheduler._descriptors) == scheduler.pending_count + scheduler.running_count
            assert len(scheduler._descriptors) <= 256
            for resource, units in scheduler.occupied.items():
                assert units <= 4
                peak[resource] = max(peak[resource], units)
            completed.append((index, step))
            await anyio.lowlevel.checkpoint()
            return phase(index, 1) if step == 0 else None

        return LogicalTask(
            str(index),
            (ResourceRequest(name="cpu" if step == 0 else "http"),),
            SchedulingContext(
                root_request_identifier=f"root-{index % 8}",
                workspace_identifier=f"workspace-{index % 4}",
            ),
            run,
            time_ns(),
        )

    for index in range(256):
        scheduler.submit(phase(index, 0))
    original_tasks = scheduler.ready_tasks
    original_descriptors = dict(scheduler._descriptors)
    wakes_before = wakes
    for _ in range(32):
        for task in original_tasks:
            scheduler.set_blocked(task.identifier, blocked=False)
    assert wakes == wakes_before
    assert all(old is new for old, new in zip(original_tasks, scheduler.ready_tasks, strict=True))
    assert lanes == encodings == 256
    for task in original_tasks:
        scheduler.set_blocked(task.identifier, blocked=True)
    blocked_tasks = scheduler.ready_tasks
    assert wakes == wakes_before + 256
    for _ in range(32):
        for task in original_tasks:
            scheduler.set_blocked(task.identifier, blocked=True)
    assert wakes == wakes_before + 256
    assert all(old is new for old, new in zip(blocked_tasks, scheduler.ready_tasks, strict=True))
    for task in original_tasks:
        scheduler.unblock(task.identifier)
        assert scheduler._descriptors[task.identifier] is original_descriptors[task.identifier]
    assert wakes == wakes_before + 512
    async with scheduler.managed():
        with anyio.fail_after(5):
            await scheduler.wait_idle()
    assert len(completed) == len(set(completed)) == 512
    assert peak == {"cpu": 4, "http": 4}
    assert lanes == encodings == 512
    assert scheduler._descriptors == {}
    assert scheduler._workspace == scheduler._root == {}


@pytest.mark.parametrize("change_context", (False, True))
async def test_continuation_replaces_descriptor_after_preserving_fairness_sequence(
    change_context: bool,
) -> None:
    scheduler = LogicalScheduler({"cpu": 1})
    turns: list[str] = []
    old = SchedulingContext(root_request_identifier="A", workspace_identifier="A")
    new = SchedulingContext(root_request_identifier="new-A", workspace_identifier="new-A")

    async def continuation() -> None:
        turns.append("A1")
        descriptor = scheduler._descriptors["A"]
        assert descriptor.root == (FairLane.CPU, "new-A" if change_context else "A")
        assert scheduler._root[descriptor.root] == 3
        if change_context:
            assert (FairLane.CPU, "A") not in scheduler._root

    async def first() -> LogicalTask:
        turns.append("A0")
        scheduler.unblock("B")
        return LogicalTask(
            "A",
            (ResourceRequest(name="cpu"),),
            new if change_context else old,
            continuation,
            time_ns(),
        )

    async def other() -> None:
        turns.append("B")

    scheduler.submit(LogicalTask("A", (ResourceRequest(name="cpu"),), old, first, time_ns()))
    scheduler.submit(
        LogicalTask(
            "B",
            (ResourceRequest(name="cpu"),),
            SchedulingContext(root_request_identifier="B", workspace_identifier="B"),
            other,
            time_ns(),
            blocked=True,
        )
    )
    async with scheduler.managed():
        with anyio.fail_after(2):
            await scheduler.wait_idle()
    assert turns == ["A0", "B", "A1"]
    assert scheduler._descriptors == {}


async def test_descriptor_cleanup_on_ready_remove_cancel_and_publication_finish() -> None:
    scheduler = LogicalScheduler({"cpu": 1, "http": 1}, maximum_ready=1)
    entered, finish = anyio.Event(), anyio.Event()
    cancelled: list[str] = []

    async def cancel() -> None:
        assert "work" not in scheduler._descriptors
        cancelled.append("work")

    async def run() -> None:
        release_current_resources()
        entered.set()
        await finish.wait()

    def task(resource: str) -> LogicalTask:
        return LogicalTask(
            "work",
            (ResourceRequest(name=resource),),
            SchedulingContext(root_request_identifier=resource),
            run,
            time_ns(),
            on_cancel=cancel,
        )

    scheduler.submit(task("cpu"))
    assert scheduler.remove_ready("work") is not None
    assert scheduler._descriptors == {}
    scheduler.submit(task("http"))
    await scheduler.cancel("work")
    assert cancelled == ["work"] and scheduler._descriptors == {}
    scheduler.submit(task("cpu"))
    try:
        async with scheduler.managed():
            with anyio.fail_after(2):
                await entered.wait()
                assert scheduler.occupied == {}
                assert len(scheduler._descriptors) == 1
                with pytest.raises(ValueError, match="already scheduled"):
                    scheduler.submit(task("http"))
                finish.set()
                await scheduler.wait_idle()
    finally:
        finish.set()
    assert scheduler._descriptors == {}
