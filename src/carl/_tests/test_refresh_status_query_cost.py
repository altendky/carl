"""Refresh status seeks its exact root/run scope, independent of archived requests."""

# Count VM work on the actual public methods while retaining legacy request shapes.
# pyright: reportPrivateUsage=false

from pathlib import Path

import pytest

from carl._tests.test_logical_execution_storage import _begin
from carl._tests.test_stage_storage import _enqueue
from carl.core.facebook_refresh import REFRESH_SEARCH_WORK_KIND
from carl.core.json import encode_json
from carl.core.models import JsonValue
from carl.core.work import WorkState
from carl.io.image_failures import refresh_image_failure_reason_counts
from carl.io.logical_execution_storage import LogicalExecutionStorage
from carl.io.refresh_status import REFRESH_CHILD_WORK_IDENTIFIERS, refresh_child_bindings
from carl.io.sqlite import Database
from carl.review import ReviewApplication

pytestmark = pytest.mark.anyio
_ITEM = ("carl", "facebook", "search_refresh", "item")
_IMAGE = ("carl", "facebook", "search_refresh", "image")


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


async def _seed(database: Database) -> None:
    for name in ("root", "item-root", "item-run", "image-root", "image-run", "extraction", "noise"):
        await _enqueue(
            database, name, kind=REFRESH_SEARCH_WORK_KIND if name == "root" else ("test",)
        )
    checkpoint = {"stage": "items_complete", "refreshed_search_run_record_identifier": "run"}
    async with database._connections.writer() as connection:
        for identifier, kind, context in (
            ("item-root", _ITEM, {"search_refresh_work_identifier": "root"}),
            (
                "item-root",
                _ITEM,
                {
                    "search_refresh_work_identifier": "root",
                    "refreshed_search_run_record_identifier": "run",
                },
            ),
            ("item-run", _ITEM, {"refreshed_search_run_record_identifier": "run"}),
            ("image-root", _IMAGE, {"search_refresh_work_identifier": "root"}),
            ("image-run", _IMAGE, {"refreshed_search_run_record_identifier": "run"}),
            ("noise", ("other",), {"search_refresh_work_identifier": "root"}),
        ):
            _ = await connection.execute(
                """INSERT INTO work_requests(id,work_item_id,requester_kind_parts_json,
                    requester_identifier,requested_at_utc_ns,context_json) VALUES(?,?,?,?,0,?)""",
                (
                    f"edge-{identifier}-{len(context)}",
                    identifier,
                    encode_json(list(kind)),
                    "historical-requester",
                    encode_json(context),
                ),
            )
        _ = await connection.execute(
            "UPDATE work_items SET result_json=? WHERE id='root'", (encode_json(checkpoint),)
        )
        _ = await connection.execute(
            "UPDATE work_items SET result_json=? WHERE id='item-root'",
            (encode_json({"extraction_work_identifier": "extraction"}),),
        )
        _ = await connection.execute(
            "UPDATE work_items SET state='terminal_failure',error_json=? WHERE id IN ('image-root','image-run')",
            (
                encode_json(
                    {"kind": "image_acquisition_failure", "failure_kind": "proxy_quota_exhausted"}
                ),
            ),
        )
    store = LogicalExecutionStorage(database._connections)
    await store.activate_owner("owner", 1)
    _ = await _begin(store, work_item_identifier="item-root")
    _ = await _begin(
        store,
        work_item_identifier="extraction",
        operation_identifier="extraction-operation",
        token="extraction-token",
    )


async def _cost(database: Database) -> tuple[dict[str, tuple[WorkState, ...]], int]:
    steps = 0

    def count() -> bool:
        nonlocal steps
        steps += 100
        return False

    async with database._connections.reader() as connection:
        await connection.set_progress_handler(count, nsteps=100, id="refresh-status-cost")
        try:
            children = await database.search_refresh_child_work_states(
                refresh_work_identifier="root", refreshed_search_run_record_identifier="run"
            )
            counts = await refresh_image_failure_reason_counts(database, "root")
            assert [(value.kind, value.count) for value in counts] == [("proxy_quota_exhausted", 2)]
        finally:
            await connection.set_progress_handler(None, id="refresh-status-cost")
    return children, steps


async def test_scope_and_cost_are_independent_of_request_history(tmp_path: Path) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        _ = await _seed(database)
        before, small = await _cost(database)
        assert before["item_pages"] == (WorkState.LEASED, WorkState.PENDING)
        assert before["item_extractions"] == (WorkState.LEASED,)
        assert before["images"] == (WorkState.TERMINAL_FAILURE, WorkState.TERMINAL_FAILURE)
        async with database._connections.writer() as connection:
            await connection.executemany(
                """INSERT INTO work_requests(id,work_item_id,requester_kind_parts_json,
                    requester_identifier,requested_at_utc_ns,context_json) VALUES(?,'noise',?,'historical-requester',0,?)""",
                (
                    (
                        f"noise-{index}",
                        encode_json(list(_ITEM if index % 2 else _IMAGE)),
                        encode_json(
                            {
                                "search_refresh_work_identifier": f"old-{index}",
                                "refreshed_search_run_record_identifier": f"old-run-{index}",
                            }
                        ),
                    )
                    for index in range(20_000)
                ),
            )
            # Index-assisted scans of the entire completed/failed work history
            # are also unacceptable; counting only full table scans misses them.
            _ = await connection.execute(
                """WITH RECURSIVE historical(n) AS (
                    SELECT 1 UNION ALL SELECT n+1 FROM historical WHERE n<20000
                ) INSERT INTO work_items(
                    id,kind_parts_json,payload_schema_version,payload_json,
                    deduplication_identity_json,state,priority,eligible_at_utc_ns,
                    created_at_utc_ns,result_json
                ) SELECT 'old-completed-'||n,'["historical","image"]',1,'{}',
                    json_array('old-completed',n),'completed',0,0,0,'{"state":"failed"}'
                  FROM historical"""
            )
        after, large = await _cost(database)
        assert after == before
        assert large <= small + 300 and large < 5_000
        async with database._connections.reader() as connection:
            plan = await (
                await connection.execute(
                    "EXPLAIN QUERY PLAN " + REFRESH_CHILD_WORK_IDENTIFIERS,
                    refresh_child_bindings("root", "run", (_ITEM, _IMAGE)),
                )
            ).fetchall()
        text = "\n".join(str(row[3]) for row in plan)
        assert "SCAN request" not in text
        assert "INDEX work_requests_refresh_work (<expr>=?" in text
        assert "INDEX work_requests_refresh_run (<expr>=?" in text


async def test_status_reuses_root_checkpoint_for_image_failure_counts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        _ = await _seed(database)
        original = database.work
        reads: list[str] = []

        async def work(identifier: str) -> dict[str, JsonValue]:
            reads.append(identifier)
            return await original(identifier)

        monkeypatch.setattr(database, "work", work)
        status = await ReviewApplication(database, tmp_path).get_work_status("root")
        assert reads == ["root"]
        assert status.search_refresh_progress is not None
        assert status.search_refresh_progress.item_pages.leased == 1
        assert status.search_refresh_progress.images.terminal_failure == 2
