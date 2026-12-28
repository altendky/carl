"""Retry history remains local to one work item's bounded attempt range."""

# Inspect native statement work while publishing real failed/checkpoint evidence.
# pyright: reportPrivateUsage=false

from pathlib import Path
from typing import cast

import apsw
import pytest

from carl._tests.test_ebay_item_retry_storage import NOW, _enqueue, _record, _retry, _start
from carl._tests.test_fair_discovery_native import _controller as _controller
from carl._tests.test_fair_discovery_native import anyio_backend as anyio_backend
from carl.core.models import NamedOutput
from carl.io.sqlite import Database

pytestmark = pytest.mark.anyio


async def _read(
    database: Database, *, before_attempt: int, retry_budget_start_attempt: int
) -> tuple[tuple[str, ...], int]:
    costs: list[int] = []

    def profile(event: dict[str, object]) -> None:
        if "SELECT acquisition.id" in str(event["sql"]):
            status = cast(dict[str, int], event["stmt_status"])
            costs.append(status["SQLITE_STMTSTATUS_VM_STEP"])

    async with database._connections.reader() as connection:
        await connection.trace_v2(apsw.SQLITE_TRACE_PROFILE, profile, id="retained-acquisitions")
        try:
            identifiers = await database.retained_ebay_item_acquisitions(
                "item",
                before_attempt=before_attempt,
                retry_budget_start_attempt=retry_budget_start_attempt,
            )
        finally:
            await connection.trace_v2(0, None, id="retained-acquisitions")
    assert len(costs) == 1
    return identifiers, costs[0]


@pytest.mark.parametrize("empty_range", (False, True))
async def test_retained_retry_bounds_order_and_cost_ignore_unrelated_acquisitions(
    tmp_path: Path, empty_range: bool
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        await _enqueue(database, "item")
        token, operation = await _start(database, "item")
        await _retry(
            database,
            "item",
            token,
            operation,
            delay=0,
            records=(
                _record("z-first"),
                _record("a-second"),
                _record("description", purpose="ebay_description"),
                _record("wrong-kind").model_copy(
                    update={"kind": ("carl", "ebay", "listing_observation")}
                ),
            ),
        )
        token, operation = await _start(database, "item")
        await database.publish_leased_operation_checkpoint(
            work_item_identifier="item",
            lease_token=token,
            worker_identifier="test",
            utc_now_ns=lambda: NOW,
            operation_id=operation,
            records=(_record("z-checkpoint"),),
            artifacts=(),
            outputs=(NamedOutput(name=("checkpoint",), object_identifier="z-checkpoint"),),
            checkpoint_result={},
        )
        await _retry(
            database, "item", token, operation, records=(_record("a-after-checkpoint"),), delay=0
        )
        token, operation = await _start(database, "item")
        await database.publish_leased_operation_checkpoint(
            work_item_identifier="item",
            lease_token=token,
            worker_identifier="test",
            utc_now_ns=lambda: NOW,
            operation_id=operation,
            records=(_record("active-current-attempt"),),
            artifacts=(),
            outputs=(NamedOutput(name=("active",), object_identifier="active-current-attempt"),),
            checkpoint_result={},
        )
        # Failed attempts and checkpoint records are retained in attempt/rowid
        # order; the current attempt and other purposes/kinds remain excluded.
        assert await database.retained_ebay_item_acquisitions("item", before_attempt=3) == (
            "z-first",
            "a-second",
            "z-checkpoint",
            "a-after-checkpoint",
        )
        expected = () if empty_range else ("z-checkpoint", "a-after-checkpoint")
        before_attempt = 2 if empty_range else 3
        before, baseline_steps = await _read(
            database, before_attempt=before_attempt, retry_budget_start_attempt=1
        )
        assert before == expected
        await _enqueue(database, "other")
        other_token, other_operation = await _start(database, "other")
        await _retry(
            database,
            "other",
            other_token,
            other_operation,
            records=tuple(_record(f"unrelated-{index:04}") for index in range(1000)),
            delay=0,
        )
        after, populated_steps = await _read(
            database, before_attempt=before_attempt, retry_budget_start_attempt=1
        )
        assert after == before
        # A thousand unrelated retained responses must not add work to this
        # item's retry lookup, including when its requested range is empty.
        assert populated_steps <= baseline_steps + 100
        assert populated_steps < 300
