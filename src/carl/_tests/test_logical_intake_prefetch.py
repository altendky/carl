"""Bounded root pages preserve the frozen inbox order while reducing query work."""

# The frozen prefetch predecessor is an independent behavioral oracle; private
# SQLite fixtures inspect exact metadata queries and never execute work handlers.
# pyright: reportPrivateUsage=false

from __future__ import annotations

from collections.abc import Callable
from contextlib import closing
from pathlib import Path
from typing import TYPE_CHECKING, cast

import anyio
import apsw
import pytest

from carl._tests.test_fair_discovery_native import _controller as _controller
from carl._tests.test_fair_discovery_native import anyio_backend as anyio_backend
from carl._tests.test_fair_storage import _seed
from carl._tests.test_logical_execution_storage import _begin
from carl._tests.test_stage_storage import CAPABILITY, KIND, NOW
from carl.core.fair_scheduling import FAIR_AGING_NS, SchedulingServiceClass
from carl.core.json import encode_json
from carl.io import logical_intake
from carl.io.logical_execution_storage import LogicalExecutionStorage
from carl.io.sqlite import Database

if TYPE_CHECKING:
    from apsw import Connection, SQLiteValue

pytestmark = pytest.mark.anyio
type Parameters = dict[str, SQLiteValue]
type Heads = Callable[[Connection, Parameters, int], tuple[str, ...]]


def _oracle() -> Heads:
    source = (Path(__file__).parent / "data" / "logical_intake_heads_v26.txt").read_text()
    namespace = dict(vars(logical_intake))
    exec(compile(source, "<frozen-v26-inbox-heads>", "exec"), namespace)
    return cast(Heads, namespace["_heads"])


def _parameters(
    database: Database,
    *,
    excluded: tuple[str, ...] = (),
    eligible: tuple[str, ...] | None = None,
    represented: bool = False,
) -> Parameters:
    return dict(
        supported=encode_json([[encode_json(list(KIND)), 1]]),
        excluded=encode_json(list(excluded)),
        eligible=None if eligible is None else encode_json(list(eligible)),
        now=NOW + FAIR_AGING_NS * 3,
        aged=NOW + FAIR_AGING_NS * 2,
        scope=database._scheduler_scope(None),
        represented_workspaces=encode_json([["cpu", "background", '["workspace","workspace-0"]']])
        if represented
        else "[]",
        represented_roots=encode_json([["cpu", '["root","root-0"]']]) if represented else "[]",
    )


async def _heads(
    database: Database, parameters: Parameters, limit: int, function: Heads
) -> tuple[str, ...]:
    async with database._connections.reader() as connection:
        return await connection.async_run(  # pyright: ignore[reportUnknownMemberType]
            function,
            cast("Connection", cast(object, connection)),
            dict(parameters, limit=limit),
            limit,
        )


async def test_prefetch_matches_frozen_order_for_diverse_roots_lanes_and_eligibility(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        async with database._connections.writer() as connection:
            for index in range(72):
                root = index % 6
                _ = await _seed(
                    database,
                    f"work-{index:03d}",
                    root=f"root-{root}",
                    workspace=f"workspace-{root // 2}",
                    service=SchedulingServiceClass.INTERACTIVE
                    if root % 2
                    else SchedulingServiceClass.BACKGROUND,
                    register=False,
                )
            _ = await connection.execute(
                "UPDATE work_items SET priority=(cast(substr(id,6) AS INTEGER)%7)*10"
            )
            _ = await connection.execute(
                "UPDATE fair_ready SET lane=CASE WHEN cast(substr(work_item_id,6) AS INTEGER)%3=0 THEN 'http' ELSE 'cpu' END,ready_since_utc_ns=CASE WHEN cast(substr(work_item_id,6) AS INTEGER)%4=0 THEN ? ELSE ? END",
                (NOW + FAIR_AGING_NS * 3 - 1, NOW),
            )
            _ = await connection.execute(
                "UPDATE work_items SET eligible_at_utc_ns=? WHERE id='work-068'",
                (NOW + FAIR_AGING_NS * 10,),
            )
            _ = await connection.execute(
                "UPDATE work_items SET kind_parts_json='[\"test\",\"unsupported\"]' WHERE id='work-069'"
            )
        await database.enable_fair_scheduling(database._scheduler_scope(None), NOW)
        store = LogicalExecutionStorage(database._connections)
        await store.activate_owner("owner", 1)
        cancelled = await _begin(
            store,
            work_item_identifier="work-070",
            operation_identifier="cancel-operation",
            token="cancel-token",
            command_identifier="begin-cancel",
        )
        assert await store.request_cancellation(cancelled.work_item_identifier)
        sleeper = await _begin(
            store,
            work_item_identifier="work-071",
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
                    "dependency_work_identifiers": ["work-060"],
                    "resources": [],
                    "not_before_utc_ns": 0,
                },
                "wait_kind": "dependency",
                "progress_wait": None,
            },
            now_utc_ns=NOW,
        )
        oracle = _oracle()
        for limit in (1, 8, 25, 128):
            for excluded in ((), tuple(f"work-{index:03d}" for index in range(0, 72, 3))):
                for eligible in (None, tuple(f"work-{index:03d}" for index in range(12, 60))):
                    parameters = _parameters(
                        database, excluded=excluded, eligible=eligible, represented=True
                    )
                    with anyio.fail_after(10):
                        before = await _heads(database, parameters, limit, oracle)
                        after = await _heads(database, parameters, limit, logical_intake._heads)
                    assert after == before
                    assert len(after) == len(set(after))
                    assert not {"work-068", "work-069", "work-071"}.intersection(after)


async def test_undersized_root_page_exhausts_and_borrows_without_repeating_heads(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        async with database._connections.writer():
            for index in range(10):
                _ = await _seed(
                    database, f"small-{index}", root="small", workspace="small", register=False
                )
            for index in range(3):
                _ = await _seed(
                    database, f"tiny-{index}", root="tiny", workspace="tiny", register=False
                )
        await database.enable_fair_scheduling(database._scheduler_scope(None), NOW)
        parameters = _parameters(database)
        with anyio.fail_after(5):
            assert await _heads(database, parameters, 25, logical_intake._heads) == await _heads(
                database, parameters, 25, _oracle()
            )
        result = await _heads(database, parameters, 25, logical_intake._heads)
        assert len(result) == len(set(result)) == 13


async def test_hydration_retains_selection_snapshot_and_never_adds_ineligible_work(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    path = tmp_path / "carl.sqlite3"
    async with Database.managed(path, initialize=True) as database:
        for identifier in ("wanted", "unsupported", "future"):
            _ = await _seed(database, identifier, root=identifier, register=False)
        async with database._connections.writer() as connection:
            _ = await connection.execute(
                "UPDATE work_items SET kind_parts_json='[\"test\",\"unsupported\"]' WHERE id='unsupported'"
            )
            _ = await connection.execute(
                "UPDATE work_items SET eligible_at_utc_ns=? WHERE id='future'",
                (NOW + FAIR_AGING_NS * 10,),
            )
        await database.enable_fair_scheduling(database._scheduler_scope(None), NOW)
        original = logical_intake._heads

        def selected(connection: Connection, parameters: Parameters, limit: int) -> tuple[str, ...]:
            identifiers = original(connection, parameters, limit)
            assert identifiers == ("wanted",) and connection.in_transaction
            # A different writer can commit after discovery. Hydration must
            # still read the same snapshot, without treating the new state as
            # authority to select different or unsupported work.
            with closing(apsw.Connection(str(path))) as other, other:
                _ = other.execute(
                    "UPDATE work_items SET state='completed',kind_parts_json='[\"test\",\"changed\"]' WHERE id='wanted'"
                )
            return identifiers

        monkeypatch.setattr(logical_intake, "_heads", selected)
        result = await database.logical_work_candidates(
            capabilities=(CAPABILITY,), now_utc_ns=NOW + FAIR_AGING_NS * 3, limit=25
        )
        assert tuple(row[0].identifier for row in result) == ("wanted",)
        assert result[0][0].kind == KIND
        assert (await database.work("wanted"))["state"] == "completed"


async def _grow(database: Database, first: int, last: int, *, terminal: bool = False) -> None:
    async with database._connections.writer() as connection:
        _ = await connection.execute(
            """WITH RECURSIVE siblings(n) AS(VALUES(?) UNION ALL SELECT n+1 FROM siblings WHERE n<?)
            INSERT INTO work_items(id,kind_parts_json,payload_schema_version,payload_json,deduplication_identity_json,state,priority,eligible_at_utc_ns,created_at_utc_ns)
            SELECT printf('bulk-%05d',n),kind_parts_json,payload_schema_version,payload_json,json_array(printf('bulk-%05d',n)),?,0,eligible_at_utc_ns,created_at_utc_ns FROM siblings CROSS JOIN work_items WHERE id='bulk-00000'""",
            (first, last, "completed" if terminal else "pending"),
        )
        if not terminal:
            _ = await connection.execute(
                "INSERT INTO work_scheduling SELECT work.id,owner.root_request_identifier,owner.workspace_key,owner.service_class,owner.scheduling_json FROM work_items work CROSS JOIN work_scheduling owner WHERE owner.work_item_id='bulk-00000' AND work.id NOT IN(SELECT work_item_id FROM work_scheduling)"
            )


async def _cost(database: Database, function: Heads) -> tuple[int, int, tuple[str, ...]]:
    steps, queries = 0, 0

    def progress() -> bool:
        nonlocal steps
        steps += 100
        return False

    def trace(_cursor: object, _sql: str, _bindings: object) -> bool:
        nonlocal queries
        queries += 1
        return True

    async with database._connections.reader() as connection:
        await connection.set_progress_handler(progress, nsteps=100, id="root-page-cost")
        connection.set_exec_trace(trace)
        try:
            result = await _heads(
                database,
                _parameters(database, excluded=tuple(f"frontier-{index}" for index in range(256))),
                25,
                function,
            )
        finally:
            connection.set_exec_trace(None)
            await connection.set_progress_handler(None, id="root-page-cost")
    return steps, queries, result


async def test_root_prefetch_removes_per_job_queries_and_stays_bounded_with_backlog_history(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        _ = await _seed(database, "bulk-00000", root="root", workspace="workspace", register=False)
        await _grow(database, 1, 31)
        await database.enable_fair_scheduling(database._scheduler_scope(None), NOW)
        old_steps, old_queries, old_ids = await _cost(database, _oracle())
        steps, queries, identifiers = await _cost(database, logical_intake._heads)
        assert identifiers == old_ids and len(identifiers) == 25
        assert queries <= 8 and queries * 3 < old_queries
        assert steps * 3 < old_steps
        await _grow(database, 32, 999)
        await _grow(database, 1000, 10999, terminal=True)
        large_steps, large_queries, large_ids = await _cost(database, logical_intake._heads)
        assert large_ids == identifiers and large_queries == queries
        assert large_steps <= steps + 2000
