"""Grouped physical cleanup failures stop the real worker without freeing capacity."""

# Inspect the retiring scheduler and durable attempt after its guarded pool fails.
# pyright: reportPrivateUsage=false

from pathlib import Path

import anyio
import pytest

from carl import work_runtime
from carl._tests.test_production_fairness import _context, _Harness, _Phase
from carl.core.stages import StageAttemptContext
from carl.core.worker import CompletedWork
from carl.io.local_resources import PhysicalCleanupUncertain
from carl.io.resource_permits import current_resource_manager
from carl.io.sqlite import Database

pytestmark = pytest.mark.anyio


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


class _OtherCleanupFailure(BaseException):
    """Exercise a BaseExceptionGroup without introducing process interrupts."""


@pytest.mark.parametrize("base_group", (False, True))
async def test_grouped_uncertainty_fails_worker_and_retains_cpu_without_terminalizing_work(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, base_group: bool
) -> None:
    harness = _Harness()
    harness.install(monkeypatch, tmp_path)
    entered = harness.entered["uncertain"] = anyio.Event()
    release = harness.gates["uncertain"] = anyio.Event()
    ordinary_phase = harness.phase
    sibling = (
        _OtherCleanupFailure("other cleanup failed")
        if base_group
        else ValueError("other cleanup failed")
    )
    failure = BaseExceptionGroup(
        "physical cleanup failed",
        [
            sibling,
            ExceptionGroup("nested cleanup", [PhysicalCleanupUncertain("child may still run")]),
        ],
    )

    async def phase(payload: _Phase, context: StageAttemptContext) -> CompletedWork:
        result = await ordinary_phase(payload, context)
        if payload.work_identifier == "uncertain":
            raise failure
        return result

    monkeypatch.setattr(harness, "phase", phase)
    async with Database.managed(
        tmp_path / "carl.sqlite3", initialize=True, resource_capacities={"cpu": 1}
    ) as database:
        await harness.enqueue(database, "uncertain", _context("workspace", "uncertain"))
        with pytest.raises(BaseExceptionGroup) as caught, anyio.fail_after(10):
            async with work_runtime.managed_worker_pool(database, tmp_path):
                with anyio.fail_after(10):
                    await entered.wait()
                await harness.enqueue(database, "following", _context("workspace", "following"))
                release.set()
                await anyio.sleep_forever()
        uncertain, other = caught.value.split(PhysicalCleanupUncertain)
        assert uncertain is not None and other is not None
        assert harness.order == ["uncertain"]
        runtime = harness.runtimes[-1]
        assert runtime.scheduler.occupied == {"cpu": 1}
        snapshot = await runtime.storage.load("uncertain")
        assert snapshot is not None and snapshot.state == "active"
        assert (await database.operation(snapshot.execution.operation_identifier))[
            "state"
        ] == "started"
        assert (await database.work("uncertain"))["state"] == "leased"
        assert (await database.work("following"))["state"] in {"pending", "leased"}
        manager = current_resource_manager()
        assert manager is not None
        with pytest.raises(PhysicalCleanupUncertain), manager.acquire_active_pool():
            pytest.fail("An unsafe execution owner accepted a replacement pool")
