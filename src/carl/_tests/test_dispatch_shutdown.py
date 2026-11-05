"""A pending cancellation wins over handoff after shielded database cleanup."""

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


async def test_shutdown_after_shielded_offer_does_not_send_to_closed_runners(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    harness = _Harness()
    harness.install(monkeypatch, tmp_path)
    shutdown = anyio.CancelScope()
    offered = False
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        await harness.enqueue(database, "work", _context("workspace", "root"))
        original = database.offer_fair_dispatch_candidates

        async def offer(**kwargs: object) -> None:
            nonlocal offered
            # A real commit may shield cleanup after the runtime is cancelled.
            # Give the runners time to close while this dispatcher still owns
            # its shield; cancellation must be checked before a synchronous send.
            with anyio.CancelScope(shield=True):
                await cast("Callable[..., Awaitable[None]]", original)(**kwargs)
                offered = True
                shutdown.cancel()
                await anyio.wait_all_tasks_blocked()

        monkeypatch.setattr(database, "offer_fair_dispatch_candidates", offer)
        with anyio.fail_after(10), shutdown:
            async with work_runtime.managed_worker_pool(database, tmp_path):
                await anyio.sleep_forever()
        assert shutdown.cancelled_caught and offered
        assert harness.order == []
