"""Network activity aggregates retain exact caps using covering history reads."""

# Compare original aggregate semantics and inspect the actual executed query plan.
# pyright: reportPrivateUsage=false

from pathlib import Path
from typing import cast

import apsw
import pytest

from carl._tests.test_logical_execution_storage import _setup
from carl._tests.test_stage_storage import NOW
from carl.core.json import encode_json
from carl.core.work import NetworkActivityState
from carl.io.sqlite import Database

pytestmark = pytest.mark.anyio


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


async def test_covering_network_history_preserves_counts_cutoff_and_path_cap(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        _ = await _setup(database)
        async with database._connections.writer() as connection:
            for index in range(36):
                state = tuple(NetworkActivityState)[index % len(NetworkActivityState)].value
                admitted = state == "admitted"
                terminal = state not in {"pending", "admitted"}
                _ = await connection.execute(
                    """INSERT INTO network_activities(id,kind_parts_json,operation_id,
                        network_session_identifier,ordinal,attempt,state,eligible_at_utc_ns,
                        created_at_utc_ns,admission_token,admitted_at_utc_ns,permit_expires_at_utc_ns,
                        ended_at_utc_ns,result_json) VALUES(?,'["test","network"]','operation',
                        'session',?,1,?,0,0,?,?,?,?,?)""",
                    (
                        f"activity-{index:02d}",
                        index + 1,
                        state,
                        "token" if admitted else None,
                        NOW - 1 if admitted else None,
                        NOW + 1 if admitted else None,
                        NOW - (100 if index % 2 else 101) if terminal else None,
                        '{"state":"saved"}',
                    ),
                )
                for path in {index % 18, (index + 1) % 18} if index % 3 == 0 else {index % 18}:
                    _ = await connection.execute(
                        "INSERT INTO network_activity_scopes VALUES(?,'network_path',?)",
                        (f"activity-{index:02d}", encode_json([f"path-{path:02d}"])),
                    )
        async with database._connections.reader() as connection:
            expected = await (
                await connection.execute(
                    """SELECT scope.scope_identity_json,activity.state,count(*),
                    sum(CASE WHEN activity.ended_at_utc_ns>=? THEN 1 ELSE 0 END)
                FROM network_activities AS activity JOIN network_activity_scopes AS scope
                  ON scope.network_activity_id=activity.id AND scope.scope_kind='network_path'
                WHERE scope.scope_identity_json IN(SELECT scope_identity_json FROM network_activity_scopes
                    WHERE scope_kind='network_path' GROUP BY scope_identity_json ORDER BY scope_identity_json LIMIT 17)
                GROUP BY scope.scope_identity_json,activity.state
                ORDER BY scope.scope_identity_json,activity.state""",
                    (NOW - 100,),
                )
            ).fetchall()
            queries = []

            def trace(event):
                queries.append(event["sql"])

            await connection.trace_v2(apsw.SQLITE_TRACE_PROFILE, trace, id="network-cover")
            try:
                snapshot = await database.activity_snapshot(
                    captured_at_utc_ns=NOW, recent_window_ns=100, maximum_rows=10
                )
            finally:
                await connection.trace_v2(0, None, id="network-cover")
            query = next(sql for sql in queries if "network_activities_status" in sql)
            plan = await (
                await connection.execute("EXPLAIN QUERY PLAN " + query, (NOW - 100,))
            ).fetchall()
        kinds = sorted({str(row[0]) for row in expected})[:16]
        expected_counts = {
            (str(path), str(state)): (cast(int, total), cast(int, recent))
            for path, state, total, recent in expected
            if str(path) in kinds
        }
        actual_counts = {
            (encode_json(list(item.path)), state.value): (
                getattr(item, state.value),
                getattr(item, "recent_" + state.value, 0),
            )
            for item in snapshot.network_paths
            for state in NetworkActivityState
            if getattr(item, state.value)
        }
        assert actual_counts == expected_counts
        assert snapshot.network_path_groups_truncated
        assert "COVERING INDEX network_activities_status" in "\n".join(str(row[3]) for row in plan)
