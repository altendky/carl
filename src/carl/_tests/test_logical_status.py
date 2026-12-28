"""One advisory status row reports local resources without phase ledger writes."""

# Fixture ownership and status row timestamps are deliberately inspected.
# pyright: reportPrivateUsage=false

from dataclasses import dataclass, field
from pathlib import Path
from typing import Never, cast

import anyio
import pytest

from carl._tests.test_logical_execution_storage import _rows, _setup
from carl._tests.test_stage_storage import NOW
from carl.core.resources import ResourceRequest
from carl.io.connectivity import ConnectivityMonitor
from carl.io.logical_scheduler import LogicalScheduler
from carl.io.logical_status import LogicalStatusPublisher
from carl.io.sqlite import Database
from carl.io.stage_policy import StagePolicy

pytestmark = pytest.mark.anyio


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


@dataclass
class _Observation:
    scheduler: LogicalScheduler
    policy: StagePolicy
    now: int = NOW
    entries: dict[str, Never] = field(default_factory=dict)
    owner_identifier: str = "owner"
    owner_epoch: int = 1
    completed_phases: int = 0

    def utc_now_ns(self) -> int:
        return self.now


async def test_coalesced_status_reports_resources_and_marks_stale_observations(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        _ = await _setup(database)
        observation = _Observation(
            LogicalScheduler({"http": 25, "cpu": 4}),
            StagePolicy(ConnectivityMonitor(database, lambda: "probe", lambda: NOW)),
        )
        assert observation.scheduler.reserve_persistent(
            "actual-owner", (ResourceRequest(name="http", units=2),)
        )
        publisher = LogicalStatusPublisher(database._connections)
        # Entries are empty in this fixture; only the structural resource view
        # is exercised. Real handler/status samples are covered by runtime tests.
        await publisher.capture(observation)
        activity = await database.scheduler_activity(now_utc_ns=NOW)
        assert activity.scope_configured
        http = next(resource for resource in activity.resources if resource.name == "http")
        assert http.capacity == 25 and http.held_units == 2 and http.complete
        assert activity.work_counts.leased == 1 and activity.work_counts.pending == 0
        detail = await database.work_scheduler_status("work", now_utc_ns=NOW)
        assert detail.logical_state.value == "leased"
        assert detail.observed_blockers == ("unknown",) and not detail.checks_complete
        assert detail.stage_identifier is None and detail.resources == ()
        observation.now += 500_000_000
        observation.scheduler.release_persistent("actual-owner")
        await publisher.capture(observation)
        assert await _rows(database, "SELECT captured_at_utc_ns FROM logical_runtime_status") == [
            (NOW,)
        ]
        observation.now += 500_000_000
        await publisher.capture(observation)
        activity = await database.scheduler_activity(now_utc_ns=observation.now)
        assert next(r for r in activity.resources if r.name == "http").held_units == 0
        stale = await database.scheduler_activity(now_utc_ns=observation.now + 6_000_000_000)
        assert stale.coverage.method == "unavailable"
        assert all(not resource.complete for resource in stale.resources)
        # Status age is advisory, never an attempt expiry or ownership mutation.
        assert (await database.work("work"))["state"] == "leased"
        assert await _rows(database, "SELECT count(*) FROM resource_permits") == [(0,)]


async def test_healthy_policy_sleeps_until_a_failure_request() -> None:
    initial, probed = anyio.Event(), anyio.Event()
    requests: list[bool] = []

    class Monitor:
        async def available(self, *, after_failure: bool = False) -> bool:
            requests.append(after_failure)
            (probed if after_failure else initial).set()
            return True

    policy = StagePolicy(cast("ConnectivityMonitor", cast(object, Monitor())))
    async with anyio.create_task_group() as tasks:
        tasks.start_soon(policy.run)
        await initial.wait()
        await anyio.sleep(0.02)
        assert requests == [False]
        generation = policy.request()
        with anyio.fail_after(1):
            await probed.wait()
            while policy.generation < generation:
                await anyio.lowlevel.checkpoint()
        assert requests == [False, True]
        tasks.cancel_scope.cancel()
