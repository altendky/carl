"""Intake reads materialize within one native snapshot, including retry history."""

# Observe real controller transfers and uncommitted synthetic queue history.
# pyright: reportPrivateUsage=false

from __future__ import annotations

from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import cast

import apsw.aio
import pytest

from carl._tests.test_fair_discovery_native import _controller as _controller
from carl._tests.test_fair_discovery_native import anyio_backend as anyio_backend
from carl._tests.test_stage_storage import CAPABILITY, NOW, _enqueue
from carl.core.json import encode_json
from carl.io.connectivity import work_retry_budget
from carl.io.logical_runtime import _updates
from carl.io.sqlite import Database

pytestmark = pytest.mark.anyio
type Send = Callable[[object, Callable[[], object]], Awaitable[object]]


@pytest.mark.parametrize("operation", ("discovery", "retry", "reconcile"))
async def test_intake_query_and_snapshot_use_one_controller_call(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, operation: str
) -> None:
    counting = False
    handoffs = 0

    def wrap(original: Send) -> Send:
        async def send(controller: object, call: Callable[[], object]) -> object:
            nonlocal handoffs
            if counting:
                handoffs += 1
            return await original(controller, call)

        return send

    for controller in (apsw.aio.AnyIO, apsw.aio.Trio, apsw.aio.AsyncIO):
        monkeypatch.setattr(controller, "send", wrap(cast("Send", cast(object, controller.send))))
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        await _enqueue(database, "work")
        counting = True
        try:
            if operation == "discovery":
                candidates = await database.logical_work_candidates(
                    capabilities=(CAPABILITY,), now_utc_ns=NOW, limit=8
                )
                assert tuple(work.identifier for work, _, _ in candidates) == ("work",)
            elif operation == "retry":
                assert await work_retry_budget(database, "work") == ((), 0)
            else:
                assert await database._connections.run_read(_updates, ("work",), (), ()) == (
                    (),
                    (),
                    (),
                )
        finally:
            counting = False
        assert handoffs == 1


async def test_retry_history_preserves_filter_order_reset_and_outer_transaction(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        await _enqueue(database, "work")
        assert await work_retry_budget(database, "unknown") == ((), 0)
        with pytest.raises(ValueError, match="roll back history"):
            async with database.transaction():
                async with database._connections.writer_maybe_transaction() as writer:
                    for index, value in enumerate(
                        (
                            {"attempt": 1},
                            {"attempt": 3, "reason": {"kind": "connectivity_outage"}},
                            {"attempt": "bad", "reason": {"kind": "connectivity_outage"}},
                            {"attempt": 5, "retry_budget_start_attempt": 4},
                            {"attempt": 2, "retry_budget_start_attempt": 2},
                            {"attempt": 8, "retry_budget_start_attempt": "bad"},
                        )
                    ):
                        _ = await writer.execute(
                            "INSERT INTO work_events(id,work_item_id,event_kind,recorded_at_utc_ns,data_json) VALUES(?,'work','released',?,?)",
                            (f"event-{index}", NOW, encode_json(value)),
                        )
                assert await work_retry_budget(database, "work") == ((3, 5, 2, 8), 4)
                assert await database._connections._writer.in_transaction
                raise ValueError("roll back history")
        assert await work_retry_budget(database, "work") == ((), 0)
