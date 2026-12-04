"""Cancellation frees intake dedup without ending physical logical ownership."""

# Private migration fixtures retain the real old logical operation and evidence.
# pyright: reportPrivateUsage=false

from __future__ import annotations

from contextlib import closing
from pathlib import Path

import apsw
import pytest

from carl._tests.test_fair_discovery_native import _controller as _controller
from carl._tests.test_fair_discovery_native import anyio_backend as anyio_backend
from carl._tests.test_fair_storage import _seed
from carl._tests.test_logical_execution_storage import _begin, _record, _rows, _setup
from carl._tests.test_stage_storage import DURATION, KIND, NOW, _claim
from carl._tests.test_stage_storage import _definition as _stage
from carl._tests.test_worker import _definition
from carl.core.executions import ExecutionCancelled, ExecutionFenceError
from carl.core.work import WorkRequester, WorkState
from carl.io.execution_owner import ExecutionOwnerLease
from carl.io.logical_execution_storage import LogicalExecutionStorage
from carl.io.sqlite import Database

pytestmark = pytest.mark.anyio


async def _enqueue_successor(database: Database, identifier: str = "successor") -> str:
    result = await database.enqueue_work(
        _definition(identifier=identifier, kind=KIND).model_copy(
            update={"deduplication_identity": ("work",)}
        ),
        WorkRequester(
            request_identifier=f"request-{identifier}",
            kind=("test", "fresh"),
            identifier="opaque",
            parent_work_identifier="fresh-parent",
            context={},
        ),
        event_identifier=f"event-{identifier}",
        enqueued_at_utc_ns=NOW,
    )
    return result.work_item_identifier


@pytest.mark.parametrize("public", (False, True))
async def test_cancelled_attempt_keeps_ownership_while_fresh_request_gets_successor(
    tmp_path: Path, public: bool
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        store, old = await _setup(database)
        _ = await _seed(database, "fresh-parent", root="fresh-root", register=False)
        if public:
            _ = await database.cancel_work(
                "work", reason="stop", caller="test", requested_at_utc_ns=NOW
            )
        else:
            assert await store.request_cancellation("work")
        assert await database.work_state("work") is WorkState.CANCELLING
        assert await _rows(
            database,
            "SELECT state,logical_cancel_pending,lease_token,lease_owner,lease_expires_at_utc_ns FROM work_items WHERE id='work'",
        ) == [("pending", 1, None, None, None)]
        assert await _enqueue_successor(database) == "successor"
        assert await _enqueue_successor(database, "another-request") == "successor"
        assert not await database.work_cancellation_requested("successor")
        assert not await database.work_cancellation_requested("fresh-parent")
        assert not await database.has_cancelled_work_dependencies("fresh-parent")
        assert (await database.work_scheduling("successor")).root_request_identifier == "fresh-root"
        with pytest.raises(ExecutionCancelled):
            _ = await store.checkpoint(
                old,
                command_identifier="late-normal-result",
                result={},
                resume_descriptor=None,
                now_utc_ns=NOW,
            )
        _ = await store.settle(
            old,
            command_identifier="old-cancelled",
            outcome="cancelled",
            result={"paid": "retained"},
            records=(_record(),),
            now_utc_ns=NOW,
        )
        assert await _rows(
            database, "SELECT state,logical_cancel_pending FROM work_items WHERE id='work'"
        ) == [("cancelled", 0)]
        assert await database.work_state("successor") is WorkState.PENDING
        assert await _enqueue_successor(database, "after-old-settled") == "successor"
        assert await _rows(database, "SELECT object_id FROM records WHERE object_id='record'") == [
            ("record",)
        ]


async def test_restart_adopts_cancelled_owner_without_reopening_or_cancelling_successor(
    tmp_path: Path,
) -> None:
    path = tmp_path / "carl.sqlite3"
    async with Database.managed(path, initialize=True) as database:
        store, old = await _setup(database)
        old = await store.checkpoint(
            old,
            command_identifier="paid-checkpoint",
            result={"paid": 1},
            resume_descriptor={"stage": "retained"},
            now_utc_ns=NOW,
        )
        _ = await _seed(database, "fresh-parent", root="fresh-root", register=False)
        assert await store.request_cancellation("work")
        _ = await _enqueue_successor(database)
    async with Database.managed(path) as database:
        store = LogicalExecutionStorage(database._connections)
        await store.activate_owner("new-owner", 2)
        adopted = await _begin(
            store,
            owner_identifier="new-owner",
            owner_epoch=2,
            token="new-token",
            command_identifier="adopt",
        )
        assert (
            adopted.attempt == old.attempt
            and adopted.operation_identifier == old.operation_identifier
        )
        assert await _rows(
            database, "SELECT logical_cancel_pending FROM work_items WHERE id='work'"
        ) == [(1,)]
        snapshot = await store.load("work")
        assert snapshot is not None and snapshot.result == {"paid": 1} and snapshot.cancel_requested
        with pytest.raises(ExecutionFenceError):
            _ = await store.settle(
                old,
                command_identifier="stale-owner",
                outcome="cancelled",
                result=None,
                now_utc_ns=NOW,
            )
        _ = await store.settle(
            adopted,
            command_identifier="drained",
            outcome="cancelled",
            result={"paid": 1},
            now_utc_ns=NOW,
        )
        assert await database.work_state("successor") is WorkState.PENDING


async def test_cancel_projection_and_successor_intake_rollback_together(tmp_path: Path) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        store, _ = await _setup(database)
        _ = await _seed(database, "fresh-parent", root="fresh-root", register=False)
        with pytest.raises(RuntimeError, match="rollback"):
            async with database._connections.writer():
                assert await store.request_cancellation("work")
                assert await _enqueue_successor(database) == "successor"
                raise RuntimeError("rollback")
        assert await _rows(
            database, "SELECT cancel_requested FROM logical_executions WHERE work_item_id='work'"
        ) == [(0,)]
        assert await _rows(
            database, "SELECT logical_cancel_pending FROM work_items WHERE id='work'"
        ) == [(0,)]
        assert await _enqueue_successor(database) == "work"


async def _restore_schema25(database: Database) -> None:
    async with database._connections.writer() as connection:
        for suffix in ("insert", "update"):
            _ = await connection.execute(f"DROP TRIGGER logical_cancel_projection_{suffix}")
        _ = await connection.execute("DROP INDEX work_items_active_deduplication")
        for suffix in ("insert", "update"):
            _ = await connection.execute(f"DROP TRIGGER logical_acquisition_projection_{suffix}")
        _ = await connection.execute("DROP INDEX logical_executions_active_acquisition")
        _ = await connection.execute(
            "ALTER TABLE logical_executions DROP COLUMN acquisition_key_json"
        )
        _ = await connection.execute("ALTER TABLE work_items DROP COLUMN logical_cancel_pending")
        _ = await connection.execute(
            "CREATE UNIQUE INDEX work_items_active_deduplication ON work_items(kind_parts_json,deduplication_identity_json) WHERE state IN ('pending','leased')"
        )
        for key, value in database._v25_metadata().items():
            _ = await connection.execute(
                "UPDATE schema_metadata SET value=? WHERE key=?", (value, key)
            )


async def test_schema25_migration_backfills_cancel_projection_and_preserves_active_checkpoint(
    tmp_path: Path,
) -> None:
    path = tmp_path / "carl.sqlite3"
    async with Database.managed(path, initialize=True) as database:
        store, old = await _setup(database)
        old = await store.checkpoint(
            old,
            command_identifier="checkpoint",
            result={"paid": 7},
            resume_descriptor={"stage": "retained"},
            records=(_record(),),
            now_utc_ns=NOW,
        )
        assert await store.request_cancellation("work")
        await _restore_schema25(database)
    async with Database.managed(path) as database:
        await database.validate_schema()
        store = LogicalExecutionStorage(database._connections)
        current = await store.load("work")
        assert current is not None and current.execution == old and current.result == {"paid": 7}
        assert await _rows(
            database, "SELECT state,logical_cancel_pending,lease_expires_at_utc_ns FROM work_items"
        ) == [("pending", 1, None)]
        _ = await _seed(database, "fresh-parent", root="fresh-root", register=False)
        assert await _enqueue_successor(database) == "successor"
        assert await _rows(database, "PRAGMA foreign_key_check") == []
        async with database._connections.reader() as connection:
            plan = await (
                await connection.execute(
                    "EXPLAIN QUERY PLAN SELECT id FROM work_items WHERE kind_parts_json=? AND deduplication_identity_json=? AND state IN ('pending','leased') AND logical_cancel_pending=0",
                    ('["test","logical_stage_work"]', '["work"]'),
                )
            ).fetchall()
        assert any("work_items_active_deduplication" in str(row[3]) for row in plan)


async def test_cancelled_legacy_attempt_import_derives_successor_projection(tmp_path: Path) -> None:
    path = tmp_path / "carl.sqlite3"
    async with Database.managed(path, initialize=True) as database:
        _ = await database.enqueue_work(
            _definition(identifier="work", kind=KIND),
            WorkRequester(
                request_identifier="initial", kind=("test",), identifier="old-root", context={}
            ),
            event_identifier="initial",
            enqueued_at_utc_ns=NOW,
        )
        await database.register_stage(_stage(), created_at_utc_ns=NOW)
        lease = (await _claim(database)).lease
        assert lease is not None
        await database.publish_leased_operation_checkpoint(
            work_item_identifier="work",
            lease_token=lease.token,
            worker_identifier=lease.work_lease.worker_identifier,
            operation_id=lease.definition.operation_identifier,
            records=(_record(),),
            artifacts=(),
            inputs=(),
            outputs=(),
            checkpoint_result={"paid": 7},
            utc_now_ns=lambda: NOW,
        )
        _ = await database.cancel_work(
            "work", reason="stop", caller="test", requested_at_utc_ns=NOW
        )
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
            snapshot = await store.load("work")
            assert (
                snapshot is not None
                and snapshot.cancel_requested
                and snapshot.result == {"paid": 7}
            )
            assert await _rows(
                database,
                "SELECT state,logical_cancel_pending,lease_expires_at_utc_ns FROM work_items",
            ) == [("pending", 1, None)]
            _ = await _seed(database, "fresh-parent", root="fresh-root", register=False)
            assert await _enqueue_successor(database) == "successor"
        finally:
            owner.close()


async def test_failed_schema26_migration_rolls_back_column_index_and_projection(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    path = tmp_path / "carl.sqlite3"
    async with Database.managed(path, initialize=True) as database:
        store, _ = await _setup(database)
        assert await store.request_cancellation("work")
        await _restore_schema25(database)
    original = Database._apply_schema

    async def fail(connection: apsw.AsyncConnection) -> None:
        await original(connection)
        raise RuntimeError("injected migration failure")

    monkeypatch.setattr(Database, "_apply_schema", staticmethod(fail))
    with pytest.raises(RuntimeError, match="injected migration failure"):
        async with Database.managed(path):
            raise AssertionError("Migration must fail before yielding storage")
    with closing(apsw.Connection(str(path))) as connection:
        assert "logical_cancel_pending" not in {
            row[1] for row in connection.execute("PRAGMA table_info(work_items)")
        }
        assert (
            dict(connection.execute("SELECT key,value FROM schema_metadata"))
            == Database._v25_metadata()
        )
        index = connection.execute(
            "SELECT sql FROM sqlite_schema WHERE name='work_items_active_deduplication'"
        ).fetchone()
        assert index is not None and "logical_cancel_pending" not in str(index[0])
        assert connection.execute("SELECT cancel_requested FROM logical_executions").fetchall() == [
            (1,)
        ]
    monkeypatch.setattr(Database, "_apply_schema", staticmethod(original))
    async with Database.managed(path) as database:
        assert await _rows(database, "SELECT logical_cancel_pending FROM work_items") == [(1,)]
