"""Logical execution integrates with durable intake, recovery and public status."""

# Private schema fixtures deliberately inspect raw and projected states.
# pyright: reportPrivateUsage=false

import fcntl
import hashlib
import os
from pathlib import Path

import pytest

from carl._tests.test_fair_discovery_native import _controller as _controller
from carl._tests.test_fair_discovery_native import anyio_backend as anyio_backend
from carl._tests.test_fair_storage import _seed
from carl._tests.test_logical_execution_storage import _begin, _record, _rows, _setup
from carl._tests.test_stage_storage import (
    CAPABILITY,
    DURATION,
    KIND,
    NOW,
    _claim,
    _definition,
    _enqueue,
)
from carl.core.executions import ExecutionCancelled
from carl.core.fair_scheduling import FairLane, SchedulingContext
from carl.core.resources import ResourceRequest
from carl.core.work import WorkCapability, WorkState
from carl.io import fair_scheduling
from carl.io.connectivity import work_retry_budget
from carl.io.execution_owner import ExecutionOwnerLease
from carl.io.logical_execution_storage import LogicalExecutionStorage
from carl.io.logical_phase import LogicalPhaseHooks
from carl.io.logical_runner import LogicalRunner
from carl.io.sqlite import DATABASE_SCHEMA, Database, LeaseLostError
from carl.io.stage_workers import StageHandlerRegistry

pytestmark = pytest.mark.anyio


async def test_schema_24_migration_preserves_existing_work(tmp_path: Path) -> None:
    path = tmp_path / "carl.sqlite3"
    async with Database.managed(path, initialize=True) as database:
        await _enqueue(database, "work")
        async with database._connections.writer() as connection:
            triggers = await (
                await connection.execute(
                    "SELECT name FROM sqlite_schema WHERE type='trigger' AND name GLOB 'logical_wait_*'"
                )
            ).fetchall()
            for trigger in triggers:
                _ = await connection.execute(f"DROP TRIGGER {trigger[0]!s}")
            for suffix in ("insert", "update"):
                _ = await connection.execute(f"DROP TRIGGER logical_cancel_projection_{suffix}")
            _ = await connection.execute("DROP INDEX work_items_active_deduplication")
            _ = await connection.execute(
                "ALTER TABLE work_items DROP COLUMN logical_cancel_pending"
            )
            _ = await connection.execute(
                "CREATE UNIQUE INDEX work_items_active_deduplication ON work_items(kind_parts_json,deduplication_identity_json) WHERE state IN ('pending','leased')"
            )
            for name, statement in fair_scheduling._REFRESH_TRIGGERS.items():
                _ = await connection.execute(f"DROP TRIGGER {name}")
                _ = await connection.execute(statement)
            _ = await connection.execute("DROP VIEW logical_work_public_state")
            for table in (
                "logical_wait_members",
                "logical_wait_groups",
                "logical_waits",
                "logical_runtime_status",
                "logical_request_authorizations",
                "logical_request_budgets",
                "logical_execution_commands",
                "logical_executions",
                "execution_coordinator",
            ):
                _ = await connection.execute(f"DROP TABLE {table}")
            for key, value in database._v24_metadata().items():
                _ = await connection.execute(
                    "UPDATE schema_metadata SET value=? WHERE key=?", (value, key)
                )
    async with Database.managed(path) as database:
        assert DATABASE_SCHEMA.version == 30
        await database.validate_schema()
        assert await database.work_state("work") is WorkState.PENDING
        assert await _rows(database, "SELECT count(*) FROM logical_executions") == [(0,)]
        assert await _rows(database, "SELECT count(*) FROM work_requests") == [(1,)]


async def test_active_logical_status_and_cancellation_are_public_without_fake_expiry(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        store, execution = await _setup(database)
        assert await _rows(
            database, "SELECT state,lease_token,lease_owner,lease_expires_at_utc_ns FROM work_items"
        ) == [("pending", None, None, None)]
        work = await database.work("work")
        assert (
            work["state"] == "leased"
            and work["worker_identifier"] == "owner"
            and work["lease_expires_at_utc_ns"] is None
        )
        assert await database.work_states(("work", "work")) == (WorkState.LEASED, WorkState.LEASED)
        assert (await database.work_progress(("work",)))[0]["state"] == "leased"
        activity = await database.activity_snapshot(
            captured_at_utc_ns=NOW, recent_window_ns=100, maximum_rows=10
        )
        assert activity.work_kinds[0].leased == 1 and activity.work_kinds[0].pending == 0
        assert activity.active_work[0].state is WorkState.LEASED
        before = await database.work_progress_watermark()
        result = await database.cancel_work(
            "work", reason="requested", caller="test", requested_at_utc_ns=NOW
        )
        assert result["cancelling_leased"] == 1
        assert await database.work_state("work") is WorkState.CANCELLING
        assert await database.work_progress_watermark() > before
        assert await _rows(database, "SELECT state FROM work_items") == [("pending",)]
        assert await database.work_cancellation_requested("work")
        repeated = await database.cancel_work(
            "work", reason="again", caller="test", requested_at_utc_ns=NOW
        )
        assert repeated["cancelling_leased"] == 1
        assert await _rows(database, "SELECT count(*) FROM work_cancellation_requests") == [(1,)]
        with pytest.raises(ExecutionCancelled):
            _ = await store.checkpoint(
                execution,
                command_identifier="stale",
                result={},
                resume_descriptor=None,
                now_utc_ns=NOW,
            )
        _ = await store.settle(
            execution,
            command_identifier="cancelled",
            outcome="cancelled",
            result={"paid": "record"},
            records=(_record(),),
            now_utc_ns=NOW,
        )
        assert await database.work_state("work") is WorkState.CANCELLED


async def test_retry_retains_results_and_sparse_events_restore_outage_budget(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        store, execution = await _setup(database)
        execution = await store.checkpoint(
            execution,
            command_identifier="capture",
            result={"checkpoint": "paid"},
            resume_descriptor={"stage": "parse"},
            now_utc_ns=NOW,
        )
        assert await _rows(database, "SELECT event_kind FROM work_events ORDER BY sequence") == [
            ("enqueued",),
            ("claimed",),
        ]
        _ = await store.settle(
            execution,
            command_identifier="retry",
            outcome="retry",
            result={"checkpoint": "paid"},
            error={"kind": "connectivity_outage"},
            now_utc_ns=NOW,
        )
        assert await work_retry_budget(database, "work") == ((1,), 0)
        second = await _begin(
            store,
            operation_identifier="next-op",
            token="next-token",
            command_identifier="next-attempt",
        )
        snapshot = await store.load("work")
        assert snapshot is not None and snapshot.result == {"checkpoint": "paid"}
        assert second.attempt == 2 and (await database.work("work"))["result"] == {
            "checkpoint": "paid"
        }
        _ = await store.settle(
            second, command_identifier="finish", outcome="completed", result={}, now_utc_ns=NOW
        )
        activity = await database.activity_snapshot(
            captured_at_utc_ns=NOW, recent_window_ns=100, maximum_rows=10
        )
        assert activity.work_kinds[0].recent_completed == 1
        assert await _rows(database, "SELECT event_kind FROM work_events ORDER BY sequence") == [
            ("enqueued",),
            ("claimed",),
            ("released",),
            ("claimed",),
            ("completed",),
        ]


async def test_intake_is_bounded_and_prioritizes_recovery_with_exact_filters(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        _, execution = await _setup(database)
        for identifier in ("a", "b", "future", "unsupported"):
            await _enqueue(
                database, identifier, kind=("other",) if identifier == "unsupported" else KIND
            )
        async with database._connections.writer() as connection:
            _ = await connection.execute(
                "UPDATE work_items SET eligible_at_utc_ns=? WHERE id='future'", (NOW + 10,)
            )
        page = await database.logical_work_candidates(
            capabilities=(CAPABILITY,), now_utc_ns=NOW, limit=2
        )
        assert tuple(item[0].identifier for item in page) == ("work", "a")
        assert page[0][2] is not None and page[0][2].execution == execution
        assert page[1][2] is None
        assert page[0][1] == await database.work_scheduling("work")
        page = await database.logical_work_candidates(
            capabilities=(CAPABILITY,), excluded_identifiers=("work", "a"), now_utc_ns=NOW
        )
        assert tuple(item[0].identifier for item in page) == ("b",)
        assert (
            await database.logical_work_candidates(
                capabilities=(CAPABILITY,), eligible_identifiers=(), now_utc_ns=NOW
            )
            == ()
        )
        page = await database.logical_work_candidates(
            capabilities=(CAPABILITY,), eligible_identifiers=("a",), now_utc_ns=NOW
        )
        assert tuple(item[0].identifier for item in page) == ("a",)


@pytest.mark.parametrize("group", (False, True))
async def test_dependency_wait_reenters_intake_only_after_exact_progress(
    tmp_path: Path, group: bool
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        store, execution = await _setup(database)
        await _enqueue(database, "child")
        await _enqueue(database, "unrelated")
        baseline = await database.work_progress_watermark()
        watch = {
            "work_identifiers": [] if group else ["child"],
            "consumer_requester_kinds": [["test", "child"]] if group else [],
        }
        if group:
            async with database._connections.writer() as connection:
                _ = await connection.execute(
                    "INSERT INTO work_consumer_edges VALUES('work','[\"test\",\"child\"]','child')"
                )
        _ = await store.checkpoint(
            execution,
            command_identifier="wait",
            result={"waiting": True},
            resume_descriptor={
                "stage": _definition()
                .model_copy(update={"operation_identifier": "operation"})
                .model_dump(mode="json"),
                "wait_kind": "dependency",
                "progress_wait": {"watch": watch, "observed_through_revision": baseline},
            },
            now_utc_ns=NOW,
        )

        async def candidates() -> tuple[str, ...]:
            return tuple(
                item[0].identifier
                for item in await database.logical_work_candidates(
                    capabilities=(CAPABILITY,), eligible_identifiers=("work",), now_utc_ns=NOW
                )
            )

        assert await candidates() == ()
        assert await _rows(
            database, "SELECT ready FROM logical_waits WHERE work_item_id='work'"
        ) == [(0,)]
        async with database._connections.writer() as connection:
            _ = await connection.execute(
                "UPDATE work_items SET result_json='{}' WHERE id='unrelated'"
            )
        assert await candidates() == ()
        async with database._connections.writer() as connection:
            _ = await connection.execute("UPDATE work_items SET result_json='{}' WHERE id='child'")
        assert await candidates() == ("work",)
        assert await _rows(
            database, "SELECT ready FROM logical_waits WHERE work_item_id='work'"
        ) == [(1,)]


async def test_terminal_dependencies_and_future_deadlines_filter_recovery(tmp_path: Path) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        store, execution = await _setup(database)
        await _enqueue(database, "child")
        stage = _definition(dependencies=("child",), not_before=NOW + 10).model_copy(
            update={"operation_identifier": "operation"}
        )
        _ = await store.checkpoint(
            execution,
            command_identifier="wait",
            result={},
            resume_descriptor={"stage": stage.model_dump(mode="json")},
            now_utc_ns=NOW,
        )

        async def page(now: int) -> tuple[object, ...]:
            return await database.logical_work_candidates(
                capabilities=(CAPABILITY,), eligible_identifiers=("work",), now_utc_ns=now
            )

        assert await page(NOW + 10) == ()
        async with database._connections.writer() as connection:
            _ = await connection.execute("UPDATE work_items SET state='completed' WHERE id='child'")
        assert await page(NOW) == ()
        assert len(await page(NOW + 10)) == 1


async def test_legacy_recovery_requires_owner_and_expiry_preserving_checkpoint(
    tmp_path: Path,
) -> None:
    path = tmp_path / "carl.sqlite3"
    async with Database.managed(path, initialize=True) as database:
        await _enqueue(database, "work")
        await database.register_stage(_definition(), created_at_utc_ns=NOW)
        claim = await _claim(database)
        assert claim.lease is not None
        await database.publish_leased_operation_checkpoint(
            work_item_identifier="work",
            lease_token=claim.lease.token,
            worker_identifier=claim.lease.work_lease.worker_identifier,
            operation_id=claim.lease.definition.operation_identifier,
            records=(_record(),),
            artifacts=(),
            inputs=(),
            outputs=(),
            checkpoint_result={"checkpoint": "paid"},
            utc_now_ns=lambda: NOW,
        )
        owner = ExecutionOwnerLease.acquire(path)
        store = LogicalExecutionStorage(database._connections)
        await store.activate_owner("import-owner", 1)
        try:
            with pytest.raises(RuntimeError, match="Unexpired legacy"):
                _ = await database.recover_legacy_execution(
                    owner_identity=owner,
                    owner_identifier="import-owner",
                    owner_epoch=1,
                    now_utc_ns=NOW,
                )
            assert (await database.work("work"))["state"] == "leased"
            folder = (
                path.parent
                / f"{path.name}.resource-permits"
                / hashlib.sha256(b"test-host").hexdigest()[:24]
            )
            folder.mkdir(mode=0o700, parents=True, exist_ok=True)
            guard = os.open(
                folder / f"{claim.lease.token}.lock", os.O_CREAT | os.O_RDWR | os.O_CLOEXEC, 0o600
            )
            try:
                fcntl.flock(guard, fcntl.LOCK_EX | fcntl.LOCK_NB)
                with pytest.raises(RuntimeError, match="guard is still held"):
                    _ = await database.recover_legacy_execution(
                        owner_identity=owner,
                        owner_identifier="import-owner",
                        owner_epoch=1,
                        now_utc_ns=NOW + DURATION + 1,
                    )
                assert await _rows(database, "SELECT state FROM operations") == [("started",)]
                assert (await database.work("work"))["result"] == {"checkpoint": "paid"}
            finally:
                os.close(guard)
            assert await database.recover_legacy_execution(
                owner_identity=owner,
                owner_identifier="import-owner",
                owner_epoch=1,
                now_utc_ns=NOW + DURATION + 1,
            ) == ("work",)
            assert await database.work_state("work") is WorkState.LEASED
            assert (await database.work("work"))["result"] == {"checkpoint": "paid"}
            assert await _rows(database, "SELECT state,result_json FROM operations") == [
                ("started", '{"checkpoint":"paid"}')
            ]
            assert await _rows(database, "SELECT state FROM stage_attempts") == [("cancelled",)]
            assert await _rows(database, "SELECT state FROM work_stages") == [("cancelled",)]
            assert await _rows(database, "SELECT state FROM resource_permits") == [("reclaimed",)]
            assert (
                await database.recover_legacy_execution(
                    owner_identity=owner,
                    owner_identifier="import-owner",
                    owner_epoch=1,
                    now_utc_ns=NOW + DURATION + 1,
                )
                == ()
            )
            candidates = await database.logical_work_candidates(
                capabilities=(CAPABILITY,), now_utc_ns=NOW + DURATION + 1
            )
            assert len(candidates) == 1 and candidates[0][2] is not None
            assert candidates[0][2].execution.attempt == 1
            assert (
                candidates[0][2].execution.operation_identifier
                == claim.lease.definition.operation_identifier
            )
        finally:
            owner.close()


async def test_current_phase_stage_route_and_progress_are_scoped_to_exact_database(
    tmp_path: Path,
) -> None:
    path = tmp_path / "carl.sqlite3"
    async with Database.managed(path, initialize=True) as database:
        store, execution = await _setup(database)
        definition = _definition(identifier="memory-stage").model_copy(
            update={"operation_identifier": "operation"}
        )
        owner = ExecutionOwnerLease.acquire(path)
        try:
            runner = LogicalRunner(
                store,
                StageHandlerRegistry((), ()),
                execution,
                definition,
                SchedulingContext(root_request_identifier="root"),
                owner,
                NOW,
                progress_result={"memory": "latest"},
            )
            async with LogicalPhaseHooks().scope(runner, definition):
                assert await database.stage("memory-stage") == definition
                assert await database.active_stage_for_work("work", "operation") == definition
                assert (await database.work_progress(("work",)))[0]["result"] == {
                    "memory": "latest"
                }
                async with Database.managed(path) as other:
                    assert (await other.work_progress(("work",)))[0]["result"] is None
                    with pytest.raises(KeyError):
                        _ = await other.stage("memory-stage")
                await database.bind_facebook_search_route(
                    work_item_identifier="work",
                    lease_token="token",
                    worker_identifier="owner",
                    routing=("decodo", "test"),
                    utc_now_ns=lambda: NOW,
                )
                scopes = await _rows(database, "SELECT * FROM work_scopes")
                with pytest.raises(LeaseLostError, match="current logical phase"):
                    await database.bind_facebook_search_route(
                        work_item_identifier="work",
                        lease_token="wrong",
                        worker_identifier="owner",
                        routing=("decodo", "changed"),
                        utc_now_ns=lambda: NOW,
                    )
                assert await _rows(database, "SELECT * FROM work_scopes") == scopes
            with pytest.raises(KeyError):
                _ = await database.stage("memory-stage")
        finally:
            owner.close()


@pytest.mark.parametrize("alias", (False, True))
async def test_orphan_resource_pages_require_physical_cleanup_and_never_skip_rows(
    tmp_path: Path,
    alias: bool,
) -> None:
    path = tmp_path / "carl.sqlite3"
    if alias:
        selected = tmp_path / "alias.sqlite3"
        selected.symlink_to(path)
        path = selected
    async with Database.managed(path, initialize=True) as database:
        for token in ("orphan-a", "orphan-b", "orphan-c"):
            lease = await database.try_acquire_resource_permit(
                scope="legacy",
                token=token,
                owner="warm-service",
                requests=(ResourceRequest(name="cpu"),),
                capacities={"cpu": 3},
                now_utc_ns=NOW,
                lease_duration_ns=DURATION,
            )
            assert lease is not None
        owner = ExecutionOwnerLease.acquire(path)
        try:
            with pytest.raises(RuntimeError, match="Unexpired legacy"):
                _ = await database.recover_legacy_resources(owner_identity=owner, now_utc_ns=NOW)
            folder = (
                path.resolve().parent
                / f"{path.resolve().name}.resource-permits"
                / hashlib.sha256(b"legacy").hexdigest()[:24]
            )
            folder.mkdir(mode=0o700, parents=True, exist_ok=True)
            guard = os.open(folder / "orphan-b.lock", os.O_CREAT | os.O_RDWR | os.O_CLOEXEC, 0o600)
            try:
                fcntl.flock(guard, fcntl.LOCK_EX | fcntl.LOCK_NB)
                with pytest.raises(RuntimeError, match="guard is still held"):
                    _ = await database.recover_legacy_resources(
                        owner_identity=owner, now_utc_ns=NOW + DURATION + 1, limit=2
                    )
                assert await _rows(
                    database, "SELECT state,count(*) FROM resource_permits GROUP BY state"
                ) == [("held", 3)]
            finally:
                os.close(guard)
            assert (
                await database.recover_legacy_resources(
                    owner_identity=owner, now_utc_ns=NOW + DURATION + 1, limit=2
                )
                == 2
            )
            assert (
                await database.recover_legacy_resources(
                    owner_identity=owner, now_utc_ns=NOW + DURATION + 1, limit=2
                )
                == 1
            )
            assert (
                await database.recover_legacy_resources(
                    owner_identity=owner, now_utc_ns=NOW + DURATION + 1, limit=2
                )
                == 0
            )
            assert await _rows(
                database, "SELECT state,count(*) FROM resource_permits GROUP BY state"
            ) == [("reclaimed", 3)]
        finally:
            owner.close()


async def test_new_consumer_edge_wakes_without_rewriting_completed_child_revision(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        store, execution = await _setup(database)
        await _enqueue(database, "child")
        async with database._connections.writer() as connection:
            _ = await connection.execute("UPDATE work_items SET state='completed' WHERE id='child'")
        baseline = await database.work_progress_watermark()
        _ = await store.checkpoint(
            execution,
            command_identifier="wait",
            result={},
            resume_descriptor={
                "wait_kind": "dependency",
                "progress_wait": {
                    "observed_through_revision": baseline,
                    "watch": {
                        "work_identifiers": [],
                        "consumer_requester_kinds": [["test", "watched"]],
                    },
                },
            },
            now_utc_ns=NOW,
        )

        async def ready() -> bool:
            return bool(
                await database.logical_work_candidates(
                    capabilities=(CAPABILITY,), eligible_identifiers=("work",), now_utc_ns=NOW
                )
            )

        assert not await ready()
        assert await _rows(
            database, "SELECT ready FROM logical_waits WHERE work_item_id='work'"
        ) == [(0,)]
        async with database._connections.writer() as connection:
            _ = await connection.execute(
                "INSERT INTO work_requests(id,work_item_id,requester_kind_parts_json,requester_identifier,requested_at_utc_ns,context_json,parent_work_identifier) VALUES('new-edge','child','[\"test\",\"watched\"]','root',?,'{}','work')",
                (NOW,),
            )
            await database._publish_work_request_dependencies(connection, "new-edge")
        assert await _rows(
            database, "SELECT revision FROM work_progress_revisions WHERE work_id='child'"
        ) == [(baseline,)]
        assert await ready()
        assert await _rows(
            database, "SELECT ready FROM logical_waits WHERE work_item_id='work'"
        ) == [(1,)]


async def test_indexed_heads_notice_late_workspace_root_and_lane_behind_ten_thousand_siblings(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        _ = await _seed(database, "A-00000", root="root-A", workspace="workspace-A", register=False)
        async with database._connections.writer() as connection:
            _ = await connection.execute("""WITH RECURSIVE siblings(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM siblings WHERE n<9999)
                INSERT INTO work_items(id,kind_parts_json,payload_schema_version,payload_json,deduplication_identity_json,state,priority,eligible_at_utc_ns,created_at_utc_ns)
                SELECT printf('A-%05d',n),work.kind_parts_json,work.payload_schema_version,work.payload_json,json_array(printf('A-%05d',n)),'pending',0,work.eligible_at_utc_ns,work.created_at_utc_ns FROM siblings CROSS JOIN work_items work WHERE work.id='A-00000'""")
            _ = await connection.execute(
                "INSERT INTO work_scopes SELECT work.id,scope.scope_kind,scope.scope_identity_json FROM work_items work CROSS JOIN work_scopes scope WHERE work.id LIKE 'A-%' AND work.id!='A-00000' AND scope.work_item_id='A-00000'"
            )
            _ = await connection.execute(
                "INSERT INTO work_scheduling SELECT work.id,owner.root_request_identifier,owner.workspace_key,owner.service_class,owner.scheduling_json FROM work_items work CROSS JOIN work_scheduling owner WHERE work.id LIKE 'A-%' AND work.id!='A-00000' AND owner.work_item_id='A-00000'"
            )
        scope = database._scheduler_scope(None)
        await database.enable_fair_scheduling(
            scope, NOW, initial_resources=((CAPABILITY, (ResourceRequest(name="cpu"),)),)
        )
        owner_a = SchedulingContext(
            root_request_identifier="root-A", workspace_identifier="workspace-A"
        )
        _ = await _seed(database, "late-B", root="root-B", workspace="workspace-B", register=False)
        page = await database.logical_work_candidates(
            capabilities=(CAPABILITY,),
            represented_groups=((FairLane.CPU, owner_a),),
            now_utc_ns=NOW,
            limit=1,
        )
        assert tuple(item[0].identifier for item in page) == ("late-B",)
        _ = await _seed(
            database, "late-root", root="other-root-A", workspace="workspace-A", register=False
        )
        page = await database.logical_work_candidates(
            capabilities=(CAPABILITY,),
            excluded_identifiers=("late-B",),
            represented_groups=((FairLane.CPU, owner_a),),
            now_utc_ns=NOW,
            limit=1,
        )
        assert tuple(item[0].identifier for item in page) == ("late-root",)
        _ = await _seed(
            database, "late-http", root="root-A", workspace="workspace-A", register=False
        )
        async with database._connections.writer() as connection:
            _ = await connection.execute(
                "UPDATE work_items SET kind_parts_json='[\"test\",\"http\"]' WHERE id='late-http'"
            )
            _ = await connection.execute(
                "UPDATE work_scopes SET scope_identity_json='[\"test\",\"http\"]' WHERE work_item_id='late-http' AND scope_kind='work_kind'"
            )
        http = WorkCapability(kind=("test", "http"), payload_schema_version=1)
        await database.enable_fair_scheduling(
            scope, NOW, initial_resources=((http, (ResourceRequest(name="http"),)),)
        )
        page = await database.logical_work_candidates(
            capabilities=(CAPABILITY, http),
            excluded_identifiers=("late-B", "late-root"),
            represented_groups=((FairLane.CPU, owner_a),),
            now_utc_ns=NOW,
            limit=1,
        )
        assert tuple(item[0].identifier for item in page) == ("late-http",)
        page = await database.logical_work_candidates(
            capabilities=(CAPABILITY,),
            excluded_identifiers=("late-B", "late-root"),
            represented_groups=((FairLane.CPU, owner_a),),
            now_utc_ns=NOW,
            limit=8,
        )
        assert len(page) == 8 and len({item[0].identifier for item in page}) == 8
        assert await _rows(database, "SELECT count(*) FROM fair_admissions") == [(0,)]
        assert await _rows(database, "SELECT count(*) FROM logical_executions") == [(0,)]
        assert await _rows(database, "SELECT sum(sequence) FROM fair_lanes") == [(0,)]


async def test_authorization_and_checkpoint_project_actual_continuation_lane_for_recovery(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        store, execution = await _setup(database)
        scope = database._scheduler_scope(None)
        await database.enable_fair_scheduling(
            scope, NOW, initial_resources=((CAPABILITY, (ResourceRequest(name="cpu"),)),)
        )
        context = await database.work_scheduling("work")
        stage = _definition(resources=(ResourceRequest(name="http"),)).model_copy(
            update={"operation_identifier": "operation"}
        )
        authorization = await store.authorize_request(
            execution,
            command_identifier="authorize",
            request_identifier="request",
            budget_identifier="page",
            resume_descriptor={"stage": stage.model_dump(mode="json")},
            now_utc_ns=NOW,
        )
        page = await database.logical_work_candidates(
            capabilities=(CAPABILITY,),
            represented_groups=((FairLane.CPU, context),),
            now_utc_ns=NOW,
            limit=1,
        )
        assert len(page) == 1 and page[0][2] is not None
        assert await _rows(database, "SELECT lane FROM fair_ready WHERE work_item_id='work'") == [
            ("http",)
        ]
        cpu = stage.model_copy(update={"resources": (ResourceRequest(name="cpu"),)})
        _ = await store.checkpoint(
            authorization.execution,
            command_identifier="capture",
            result={},
            resume_descriptor={"stage": cpu.model_dump(mode="json")},
            now_utc_ns=NOW,
        )
        page = await database.logical_work_candidates(
            capabilities=(CAPABILITY,),
            represented_groups=((FairLane.HTTP, context),),
            now_utc_ns=NOW,
            limit=1,
        )
        assert len(page) == 1
        assert await _rows(database, "SELECT lane FROM fair_ready WHERE work_item_id='work'") == [
            ("cpu",)
        ]


async def test_fair_heads_borrow_unused_workspace_share_across_root_pages(tmp_path: Path) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        for index in range(8):
            _ = await _seed(
                database, f"A-{index}", root=f"A-root-{index}", workspace="A", register=False
            )
        _ = await _seed(database, "B", root="B-root", workspace="B", register=False)
        await database.enable_fair_scheduling(database._scheduler_scope(None), NOW)
        page = await database.logical_work_candidates(
            capabilities=(CAPABILITY,), now_utc_ns=NOW, limit=8
        )
        assert len(page) == 8 and len({item[0].identifier for item in page}) == 8
        assert "B" in {item[0].identifier for item in page}
