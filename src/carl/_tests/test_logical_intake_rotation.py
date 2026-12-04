"""Full frontiers inspect only new fair heads, without walking same-root backlog."""

# Metadata-only synthetic fixtures exercise the production reader and SQL plans.
# pyright: reportPrivateUsage=false

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, cast

import pytest

from carl._tests.test_fair_discovery_native import _controller as _controller
from carl._tests.test_fair_discovery_native import anyio_backend as anyio_backend
from carl._tests.test_fair_storage import _seed
from carl._tests.test_logical_execution_storage import _begin
from carl._tests.test_logical_intake_prefetch import _grow, _heads, _parameters
from carl._tests.test_stage_storage import CAPABILITY, NOW
from carl.core.fair_scheduling import FAIR_AGING_NS, FairLane, SchedulingContext
from carl.io import logical_intake
from carl.io.logical_execution_storage import LogicalExecutionStorage
from carl.io.sqlite import Database

if TYPE_CHECKING:
    from carl._tests.test_logical_intake_prefetch import Heads

pytestmark = pytest.mark.anyio


def _rotation_oracle() -> Heads:
    # Independently apply rotation's candidate predicate to the frozen discovery
    # implementation. Its normal group/root round robin supplies the reference
    # ordering, including full eligibility checks before every bounded LIMIT.
    def indexed_from(index: str) -> str:
        return (
            logical_intake._indexed_from(index)
            + """
            AND (ready.lane='resident'
              OR json_array(ready.lane,ready.service_class,ready.workspace_key) NOT IN(SELECT value FROM json_each(:represented_workspaces))
              OR json_array(ready.lane,ready.root_request_identifier) NOT IN(SELECT value FROM json_each(:represented_roots)))"""
        )

    source = (Path(__file__).parent / "data" / "logical_intake_heads_v26.txt").read_text()
    namespace = dict(vars(logical_intake), _indexed_from=indexed_from)
    exec(compile(source, "<frozen-v26-rotation-heads>", "exec"), namespace)
    return cast("Heads", namespace["_heads"])


async def test_rotation_heads_keep_frozen_order_and_do_not_hide_late_roots_or_lanes(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        for index in range(36):
            root = index % 6
            _ = await _seed(
                database,
                f"work-{index:03d}",
                root=f"root-{root}",
                workspace=f"workspace-{root // 2}",
                register=False,
            )
        async with database._connections.writer() as connection:
            _ = await connection.execute(
                "UPDATE work_items SET priority=(cast(substr(id,6) AS INTEGER)%7)*10"
            )
            _ = await connection.execute(
                "UPDATE fair_ready SET lane=CASE WHEN work_item_id='work-030' THEN 'http' WHEN work_item_id='work-032' THEN 'resident' ELSE 'cpu' END,ready_since_utc_ns=CASE WHEN cast(substr(work_item_id,6) AS INTEGER)%4=0 THEN ? ELSE ? END",
                (NOW + FAIR_AGING_NS * 3 - 1, NOW),
            )
            _ = await connection.execute(
                "UPDATE work_items SET eligible_at_utc_ns=? WHERE id='work-033'",
                (NOW + FAIR_AGING_NS * 10,),
            )
            _ = await connection.execute(
                "UPDATE work_items SET kind_parts_json='[\"test\",\"unsupported\"]' WHERE id='work-034'"
            )
        await database.enable_fair_scheduling(database._scheduler_scope(None), NOW)
        store = LogicalExecutionStorage(database._connections)
        await store.activate_owner("owner", 1)
        cancelled = await _begin(
            store,
            work_item_identifier="work-000",
            operation_identifier="cancel-operation",
            token="cancel-token",
            command_identifier="begin-cancel",
        )
        assert await store.request_cancellation(cancelled.work_item_identifier)
        sleeper = await _begin(
            store,
            work_item_identifier="work-035",
            operation_identifier="wait-operation",
            token="wait-token",
            command_identifier="begin-wait",
        )
        _ = await store.checkpoint(
            sleeper,
            command_identifier="dependency",
            result={},
            resume_descriptor={
                "stage": {
                    "dependency_work_identifiers": ["work-001"],
                    "resources": [],
                    "not_before_utc_ns": 0,
                },
                "wait_kind": "dependency",
                "progress_wait": None,
            },
            now_utc_ns=NOW,
        )
        oracle = _rotation_oracle()
        for limit in (1, 8, 25):
            for excluded in ((), ("work-001", "work-002", "work-003")):
                for eligible in (None, tuple(f"work-{index:03d}" for index in range(18, 36))):
                    parameters = _parameters(
                        database, excluded=excluded, eligible=eligible, represented=True
                    )
                    parameters["rotation_only"] = True
                    reference = await _heads(database, parameters, limit, oracle)
                    actual = await _heads(database, parameters, limit, logical_intake._heads)
                    assert actual == reference
                    assert not {"work-006", "work-012", "work-018", "work-024"}.intersection(actual)
                    assert not {"work-033", "work-034", "work-035"}.intersection(actual)
        parameters = _parameters(database, represented=True)
        parameters["rotation_only"] = True
        actual = await _heads(database, parameters, 128, logical_intake._heads)
        assert {"work-000", "work-001", "work-002", "work-030", "work-032"}.issubset(actual)


async def test_rotation_keeps_new_group_even_when_its_lane_and_root_are_represented(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        _ = await _seed(
            database, "new-group", root="root-0", workspace="workspace-1", register=False
        )
        await database.enable_fair_scheduling(database._scheduler_scope(None), NOW)
        parameters = _parameters(database, represented=True)
        parameters["rotation_only"] = True
        assert await _heads(database, parameters, 8, logical_intake._heads) == ("new-group",)


async def _no_op_cost(database: Database) -> tuple[int, tuple[str, ...]]:
    steps = 0
    statements: list[str] = []

    def progress() -> bool:
        nonlocal steps
        steps += 100
        return False

    def trace(_cursor: object, sql: str, _bindings: object) -> bool:
        statements.append(sql)
        return True

    async with database._connections.reader() as connection:
        await connection.set_progress_handler(progress, nsteps=100, id="rotation-no-op-cost")
        connection.set_exec_trace(trace)
        try:
            candidates = await database.logical_work_candidates(
                capabilities=(CAPABILITY,),
                represented_groups=(
                    (
                        FairLane.CPU,
                        SchedulingContext(
                            root_request_identifier="root", workspace_identifier="workspace"
                        ),
                    ),
                ),
                rotation_only=True,
                now_utc_ns=NOW,
                limit=8,
            )
        finally:
            connection.set_exec_trace(None)
            await connection.set_progress_handler(None, id="rotation-no-op-cost")
    assert candidates == ()
    return steps, tuple(statements)


async def test_full_frontier_no_op_uses_sparse_headers_without_hydration_or_history_scan(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        _ = await _seed(database, "bulk-00000", root="root", workspace="workspace", register=False)
        await _grow(database, 1, 31)
        await database.enable_fair_scheduling(database._scheduler_scope(None), NOW)
        steps, statements = await _no_op_cost(database)
        assert len(statements) == 4  # enabled, cancellation, two workspace passes
        assert not any("work_scopes" in sql or "WHERE work.id IN" in sql for sql in statements)
        assert not any("SELECT root.root_request_identifier" in sql for sql in statements)
        await _grow(database, 32, 999)
        await _grow(database, 1000, 10999, terminal=True)
        large_steps, large_statements = await _no_op_cost(database)
        assert large_statements == statements
        assert large_steps <= steps + 100


async def test_disabled_fairness_preserves_normal_intake_even_when_rotation_is_requested(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        _ = await _seed(database, "same-root", root="root", workspace="workspace", register=False)
        represented = (
            (
                FairLane.CPU,
                SchedulingContext(root_request_identifier="root", workspace_identifier="workspace"),
            ),
        )
        before = await database.logical_work_candidates(
            capabilities=(CAPABILITY,),
            represented_groups=represented,
            now_utc_ns=NOW,
            limit=8,
        )
        after = await database.logical_work_candidates(
            capabilities=(CAPABILITY,),
            represented_groups=represented,
            now_utc_ns=NOW,
            limit=8,
            rotation_only=True,
        )
        assert tuple(item[0].identifier for item in before) == ("same-root",)
        assert after == before
