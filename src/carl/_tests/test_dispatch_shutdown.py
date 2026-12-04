"""A pending shutdown wins over dispatch after shielded inbox discovery."""

from pathlib import Path
from typing import TYPE_CHECKING, cast

import anyio
import pytest

from carl import work_runtime
from carl._tests.test_production_fairness import _context, _Harness
from carl.io.sqlite import Database

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

pytestmark = pytest.mark.anyio


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


async def test_shutdown_after_shielded_discovery_does_not_start_physical_work(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    harness = _Harness()
    harness.install(monkeypatch, tmp_path)
    shutdown = anyio.CancelScope()
    discovered = False
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        await harness.enqueue(database, "work", _context("workspace", "root"))
        original = database.logical_work_candidates

        async def discover(**kwargs: object) -> object:
            nonlocal discovered
            candidates: object = ()
            with anyio.CancelScope(shield=True):
                candidates = await cast("Callable[..., Awaitable[object]]", original)(**kwargs)
                discovered = True
                shutdown.cancel()
                await anyio.wait_all_tasks_blocked()
            return candidates

        monkeypatch.setattr(database, "logical_work_candidates", discover)
        with anyio.fail_after(10), shutdown:
            async with work_runtime.managed_worker_pool(database, tmp_path):
                await anyio.sleep_forever()
        assert shutdown.cancelled_caught and discovered
        assert harness.order == []
