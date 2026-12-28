"""Activity folds sparse logical ownership over covering historical counts."""

# Compare the frozen public-view semantics, then measure actual query VM work.
# pyright: reportPrivateUsage=false

from pathlib import Path
from typing import cast

import apsw
import pytest

from carl._tests.test_logical_execution_storage import _begin
from carl._tests.test_stage_storage import NOW, _enqueue
from carl.core.work import WorkState
from carl.io.logical_execution_storage import LogicalExecutionStorage
from carl.io.sqlite import Database

pytestmark = pytest.mark.anyio


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


async def _seed(database: Database) -> None:
    states = ("pending", "completed", "terminal_failure", "cancelled", "leased", "cancelling")
    for index in range(35):
        await _enqueue(database, f"work-{index:02d}", kind=("scope", f"kind-{index:02d}"))
    for name in ("logical-running", "logical-cancelled", "logical-overlay-terminal"):
        await _enqueue(database, name, kind=("scope", "kind-00"))
    async with database._connections.writer() as connection:
        for index in range(35):
            state = states[index % len(states)]
            leased = state in {"leased", "cancelling"}
            _ = await connection.execute(
                """UPDATE work_items SET state=?,lease_token=?,lease_owner=?,
                    lease_expires_at_utc_ns=?,priority=?,created_at_utc_ns=? WHERE id=?""",
                (
                    state,
                    "legacy-token" if leased else None,
                    "legacy" if leased else None,
                    NOW + 100 if leased else None,
                    index % 3,
                    NOW + index,
                    f"work-{index:02d}",
                ),
            )
    storage = LogicalExecutionStorage(database._connections)
    await storage.activate_owner("logical-owner", 1)
    for name in ("logical-running", "logical-cancelled", "logical-overlay-terminal"):
        _ = await _begin(
            storage,
            work_item_identifier=name,
            operation_identifier="op-" + name,
            owner_identifier="logical-owner",
            token="token-" + name,
            command_identifier="begin-" + name,
        )
    async with database._connections.writer() as connection:
        _ = await connection.execute(
            "UPDATE work_items SET state='cancelled' WHERE id='logical-cancelled'"
        )
        _ = await connection.execute(
            "UPDATE logical_executions SET cancel_requested=1 WHERE work_item_id='logical-cancelled'"
        )
        # Even an unusual terminal raw row must retain the public view's logical overlay.
        _ = await connection.execute(
            "UPDATE work_items SET state='completed' WHERE id='logical-overlay-terminal'"
        )


async def test_logical_activity_matches_public_view_counts_and_active_order(tmp_path: Path) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        await _seed(database)
        async with database._connections.reader() as connection:
            counts = await (
                await connection.execute(
                    """SELECT kind_parts_json,public.state,count(*)
                FROM work_items JOIN logical_work_public_state AS public USING(id)
                WHERE kind_parts_json IN (SELECT kind_parts_json FROM work_items
                    GROUP BY kind_parts_json ORDER BY kind_parts_json LIMIT 33)
                GROUP BY kind_parts_json,public.state ORDER BY kind_parts_json,public.state"""
                )
            ).fetchall()
            active = await (
                await connection.execute(
                    """SELECT id,public.state,public.worker_identifier
                FROM work_items JOIN logical_work_public_state AS public USING(id)
                WHERE public.state IN ('pending','leased','cancelling')
                ORDER BY public.state='leased' DESC,priority DESC,created_at_utc_ns,id LIMIT 7"""
                )
            ).fetchall()
        snapshot = await database.activity_snapshot(
            captured_at_utc_ns=NOW, recent_window_ns=100, maximum_rows=7
        )
        expected = {(str(kind), str(state)): cast(int, count) for kind, state, count in counts}
        actual = {
            ("[" + ",".join('"' + value + '"' for value in item.kind) + "]", state.value): getattr(
                item, state.value
            )
            for item in snapshot.work_kinds
            for state in WorkState
            if getattr(item, state.value)
        }
        selected_kinds = sorted({key[0] for key in expected})[:32]
        assert actual == {key: count for key, count in expected.items() if key[0] in selected_kinds}
        assert snapshot.work_kind_groups_truncated
        assert [
            (item.identifier, item.state.value, item.worker_identifier)
            for item in snapshot.active_work
        ] == [tuple(row) for row in active]


async def _profile(database: Database) -> tuple[dict[str, int], str]:
    statements: list[dict[str, object]] = []

    def profile(event: dict[str, object]) -> None:
        statements.append(event)

    async with database._connections.reader() as connection:
        await connection.trace_v2(apsw.SQLITE_TRACE_PROFILE, profile, id="logical-activity-cost")
        try:
            _ = await database.activity_snapshot(
                captured_at_utc_ns=NOW, recent_window_ns=100, maximum_rows=7
            )
        finally:
            await connection.trace_v2(0, None, id="logical-activity-cost")
        active = next(item for item in statements if "WITH candidates AS" in str(item["sql"]))
        counts = next(item for item in statements if "WITH kinds AS" in str(item["sql"]))
        plan = await (
            await connection.execute("EXPLAIN QUERY PLAN " + str(counts["sql"]))
        ).fetchall()
    statuses = active["stmt_status"]
    assert isinstance(statuses, dict)
    return {str(key): int(value) for key, value in statuses.items()}, "\n".join(
        str(row[3]) for row in plan
    )


async def test_active_activity_does_not_visit_archived_work_payloads(tmp_path: Path) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        await _seed(database)
        small, plan = await _profile(database)
        async with database._connections.writer() as connection:
            _ = await connection.execute(
                """WITH RECURSIVE old(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM old WHERE n<20000)
                INSERT INTO work_items(id,kind_parts_json,payload_schema_version,payload_json,
                    deduplication_identity_json,state,priority,eligible_at_utc_ns,created_at_utc_ns)
                SELECT 'archived-'||n,'["scope","kind-00"]',1,'{}',json_array('archived',n),
                    'completed',0,0,0 FROM old"""
            )
        large, _ = await _profile(database)
        assert large["SQLITE_STMTSTATUS_VM_STEP"] <= small["SQLITE_STMTSTATUS_VM_STEP"] + 100
        assert large["SQLITE_STMTSTATUS_VM_STEP"] < 5000
        assert "COVERING INDEX work_items_analysis_lookup" in plan
