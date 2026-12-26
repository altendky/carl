"""Idle cleanup cannot retire admitted phases or race new scheduler admission."""

# Exercise real scheduler admission and resident lifetime reservations.
# pyright: reportPrivateUsage=false

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

import anyio
import pytest

from carl._tests.test_logical_runtime import _Client
from carl._tests.test_logical_runtime_admission_batch import _runtime
from carl._tests.test_stage_storage import NOW
from carl.core.fair_scheduling import SchedulingContext
from carl.core.resources import ResourceRequest
from carl.io.local_resources import local_execution_resources
from carl.io.logical_scheduler import LogicalTask
from carl.io.sqlite import Database

pytestmark = pytest.mark.anyio
IDENTITY = ("work", "operation", "session")


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


async def test_admitted_phase_before_resident_start_is_not_parked(tmp_path: Path) -> None:
    async with (
        Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database,
        _runtime(database) as runtime,
    ):
        pool = runtime.residents
        admitted = anyio.Event()
        enter_phase = anyio.Event()
        async with pool.managed(), runtime.scheduler.managed():
            assert pool.register(*IDENTITY)
            pool.phase_started(*IDENTITY)
            _ = pool.phase_finished(*IDENTITY, made_progress=True, now_utc_ns=0)

            async def phase() -> None:
                admitted.set()
                await enter_phase.wait()
                pool.phase_started(*IDENTITY)
                _ = pool.phase_finished(*IDENTITY, made_progress=True)

            runtime.scheduler.submit(
                LogicalTask(
                    "work", (), SchedulingContext(root_request_identifier="root"), phase, NOW
                )
            )
            with anyio.fail_after(5):
                await admitted.wait()
                # Scheduler ownership precedes the resident phase marker.
                await runtime._reconcile()
                assert pool.owns("session")
                assert runtime.scheduler.occupied["resident_sessions"] == 1
                enter_phase.set()
                await runtime.scheduler.wait_idle()


async def test_new_admission_waits_for_idle_disposal_but_running_work_continues(
    tmp_path: Path,
) -> None:
    async with (
        Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database,
        _runtime(database) as runtime,
    ):
        pool = runtime.residents
        pool.current_identity = lambda: IDENTITY
        closing = anyio.Event()
        finish_close = anyio.Event()
        queued_started = anyio.Event()
        existing_started = anyio.Event()
        existing_progress = anyio.Event()
        continue_existing = anyio.Event()
        client = _Client()

        @asynccontextmanager
        async def factory(_incarnation: str) -> AsyncIterator[_Client]:
            try:
                yield client
            finally:
                closing.set()
                await finish_close.wait()
                client.closed = True

        async def queued() -> None:
            assert client.closed
            queued_started.set()

        async def existing() -> None:
            existing_started.set()
            await continue_existing.wait()
            existing_progress.set()

        async with pool.managed(), runtime.scheduler.managed():
            assert pool.register(*IDENTITY)
            pool.phase_started(*IDENTITY)
            async with local_execution_resources(
                (ResourceRequest(name="http"),), runtime.owner_identity
            ):
                _ = await pool.get_or_open("session", factory)
            _ = pool.phase_finished(*IDENTITY, made_progress=True, now_utc_ns=0)
            runtime.scheduler.submit(
                LogicalTask(
                    "existing",
                    (),
                    SchedulingContext(root_request_identifier="root"),
                    existing,
                    NOW,
                )
            )
            with anyio.fail_after(5):
                await existing_started.wait()
                async with anyio.create_task_group() as tasks:
                    # Hold admission until reconciliation has established its
                    # own pause, making the closing interleaving deterministic.
                    with runtime.scheduler.pause_admission():
                        runtime.scheduler.submit(
                            LogicalTask(
                                "queued",
                                (),
                                SchedulingContext(root_request_identifier="root"),
                                queued,
                                NOW,
                            )
                        )
                        tasks.start_soon(runtime._reconcile)
                        await closing.wait()
                    continue_existing.set()
                    await existing_progress.wait()
                    await anyio.wait_all_tasks_blocked()
                    assert not queued_started.is_set()
                    assert runtime.scheduler.occupied["resident_sessions"] == 1
                    finish_close.set()
                await queued_started.wait()
                await runtime.scheduler.wait_idle()
                assert not pool.owns("session")
                assert "resident_sessions" not in runtime.scheduler.occupied
