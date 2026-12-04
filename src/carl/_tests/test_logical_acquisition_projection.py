"""Active acquisition lookup materializes only durable attempt identity."""

# Real SQLite traces prove token adoption/checkpoints do not rewrite owner keys.
# pyright: reportPrivateUsage=false

from __future__ import annotations

from pathlib import Path

import apsw
import pytest

from carl._tests.test_fair_discovery_native import _controller as _controller
from carl._tests.test_fair_discovery_native import anyio_backend as anyio_backend
from carl._tests.test_logical_cancel_successor import _restore_schema25
from carl._tests.test_logical_execution_storage import _begin, _rows
from carl._tests.test_stage_storage import DURATION, NOW, _claim
from carl._tests.test_stage_storage import _definition as _stage
from carl._tests.test_worker import _definition
from carl.core.acquisition_identity import acquisition_resource_identity_json
from carl.core.json import decode_json, encode_json
from carl.core.work import WorkRequester
from carl.io.execution_owner import ExecutionOwnerLease
from carl.io.logical_execution_storage import LogicalExecutionStorage
from carl.io.sqlite import Database

pytestmark = pytest.mark.anyio
_KIND = ("carl", "ebay", "collect", "image")
_URL = "https://i.ebayimg.com/images/g/photo/s-l1600.jpg"


async def _seed(database: Database) -> None:
    _ = await database.enqueue_work(
        _definition(identifier="work", kind=_KIND).model_copy(update={"payload": {"url": _URL}}),
        WorkRequester(request_identifier="request", kind=("test",), identifier="root", context={}),
        event_identifier="enqueue",
        enqueued_at_utc_ns=NOW,
    )


async def _key(database: Database) -> str:
    rows = await _rows(
        database, "SELECT acquisition_key_json FROM logical_executions WHERE work_item_id='work'"
    )
    key = rows[0][0]
    assert isinstance(key, str)
    assert decode_json(key) == [
        encode_json(list(_KIND)),
        acquisition_resource_identity_json(_KIND, {"url": _URL}),
    ]
    return key


async def test_key_is_exact_and_not_rewritten_by_checkpoint_or_token_adoption(
    tmp_path: Path,
) -> None:
    path = tmp_path / "carl.sqlite3"
    async with Database.managed(path, initialize=True) as database:
        await _seed(database)
        store = LogicalExecutionStorage(database._connections)
        await store.activate_owner("owner", 1)
        execution = await _begin(store)
        key = await _key(database)
        updates: list[int] = []

        def changed(kind: int, _database: str, table: str, row: int) -> None:
            if table == "logical_executions" and kind == apsw.SQLITE_UPDATE:
                updates.append(row)

        await database._connections._writer.set_update_hook(changed)
        try:
            execution = await store.checkpoint(
                execution,
                command_identifier="checkpoint",
                result={"paid": 1},
                resume_descriptor=None,
                now_utc_ns=NOW,
            )
            await store.activate_owner("next-owner", 2)
            execution = await _begin(
                store,
                owner_identifier="next-owner",
                owner_epoch=2,
                token="next-token",
                command_identifier="adopt",
            )
        finally:
            await database._connections._writer.set_update_hook(None)
        # Resume+revision publication and one adoption update, without hidden
        # trigger writes to the materialized key on any of those transitions.
        assert len(updates) == 3 and await _key(database) == key
        execution = await store.settle(
            execution, command_identifier="retry", outcome="retry", result={}, now_utc_ns=NOW
        )
        assert await _rows(
            database,
            "SELECT count(*) FROM logical_executions INDEXED BY logical_executions_active_acquisition WHERE state='active' AND acquisition_key_json IS NOT NULL",
        ) == [(0,)]
        _ = await _begin(
            store,
            owner_identifier="next-owner",
            owner_epoch=2,
            token="retry-token",
            operation_identifier="retry-operation",
            command_identifier="begin-retry",
        )
        assert await _key(database) == key


async def test_schema25_backfills_active_key_and_preserves_indexed_lookup(tmp_path: Path) -> None:
    path = tmp_path / "carl.sqlite3"
    async with Database.managed(path, initialize=True) as database:
        await _seed(database)
        store = LogicalExecutionStorage(database._connections)
        await store.activate_owner("owner", 1)
        _ = await _begin(store)
        key = await _key(database)
        await _restore_schema25(database)
        assert await _rows(
            database,
            "SELECT count(*) FROM pragma_table_info('logical_executions') WHERE name='acquisition_key_json'",
        ) == [(0,)]
    async with Database.managed(path) as database:
        assert await _key(database) == key
        async with database._connections.reader() as connection:
            plan = await (
                await connection.execute(
                    "EXPLAIN QUERY PLAN SELECT work_item_id FROM logical_executions INDEXED BY logical_executions_active_acquisition WHERE state='active' AND acquisition_key_json IS NOT NULL AND acquisition_key_json=? ORDER BY started_ns,work_item_id LIMIT 1",
                    (key,),
                )
            ).fetchall()
        assert any("logical_executions_active_acquisition" in str(row[3]) for row in plan)


async def test_physically_fenced_legacy_import_derives_active_key(tmp_path: Path) -> None:
    path = tmp_path / "carl.sqlite3"
    async with Database.managed(path, initialize=True) as database:
        await _seed(database)
        await database.register_stage(_stage(), created_at_utc_ns=NOW)
        lease = (await _claim(database)).lease
        assert lease is not None
        owner = ExecutionOwnerLease.acquire(path)
        try:
            store = LogicalExecutionStorage(database._connections)
            await store.activate_owner("importer", 1)
            while await database.recover_legacy_resources(
                owner_identity=owner, now_utc_ns=NOW + DURATION + 1
            ):
                pass
            assert await database.recover_legacy_execution(
                owner_identity=owner,
                owner_identifier="importer",
                owner_epoch=1,
                now_utc_ns=NOW + DURATION + 1,
            ) == ("work",)
            _ = await _key(database)
        finally:
            owner.close()
