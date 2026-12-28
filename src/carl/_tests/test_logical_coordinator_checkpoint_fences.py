"""Coordinator checkpoint bridges commit before updating task-local ownership."""

# Real private storage is fenced; only the post-commit return is gated in cancellation tests.
# pyright: reportPrivateUsage=false

from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

import anyio
import apsw
import pytest

from carl._tests.test_logical_execution_storage import _record, _rows, _setup
from carl._tests.test_stage_storage import NOW
from carl.coordinator_stages import COORDINATOR_SELECT_STAGE_KIND
from carl.core.executions import ExecutionCancelled, ExecutionFenceError, LogicalExecution
from carl.core.models import BytesDraft, JsonValue, NamedInput, NamedOutput, RecordDraft
from carl.core.resources import ResourceRequest
from carl.core.stages import StageDefinition
from carl.io.logical_execution_storage import LogicalExecutionStorage
from carl.io.logical_phase import LogicalPhaseHooks, current_logical_phase
from carl.io.sqlite import Database, LeaseLostError

pytestmark = pytest.mark.anyio


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


@dataclass
class _Runner:
    execution: LogicalExecution
    storage: LogicalExecutionStorage
    progress_result: JsonValue
    progress_initialized: bool = True


async def _fixture(database: Database) -> tuple[_Runner, StageDefinition]:
    store, execution = await _setup(database)
    definition = StageDefinition(
        identifier="coordinator",
        work_item_identifier="work",
        operation_identifier="operation",
        kind=COORDINATOR_SELECT_STAGE_KIND,
        payload={},
    )
    execution = await store.checkpoint(
        execution,
        command_identifier="seed",
        result={"old": True},
        resume_descriptor={"stage": definition.model_dump(mode="json")},
        records=(_record("source"),),
        now_utc_ns=NOW,
    )
    return _Runner(execution, store, {"old": True}), definition


async def _publish(
    database: Database,
    *,
    work: str = "work",
    operation: str = "operation",
    token: str = "token",
    owner: str = "owner",
    records: tuple[RecordDraft, ...] | None = None,
) -> None:
    await database.publish_leased_operation_checkpoint(
        work_item_identifier=work,
        operation_id=operation,
        lease_token=token,
        worker_identifier=owner,
        utc_now_ns=lambda: NOW,
        records=(_record("plan"),) if records is None else records,
        artifacts=(
            BytesDraft(
                identifier="body",
                kind=("test", "bytes"),
                media_type="text/plain",
                representation={},
                content=b"retained",
            ),
        ),
        inputs=(NamedInput(name=("source",), object_identifier="source"),),
        outputs=(NamedOutput(name=("plan",), object_identifier="plan"),),
        checkpoint_result={"new": True},
    )


@pytest.mark.parametrize("field", ("work", "operation", "token", "owner", "database"))
async def test_bridge_rejects_wrong_context_without_advancing_revision(
    tmp_path: Path, field: str
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        runner, definition = await _fixture(database)
        original = runner.execution
        async with LogicalPhaseHooks().scope(runner, definition):
            if field == "database":
                async with Database.managed(tmp_path / "other.sqlite3", initialize=True) as other:
                    with pytest.raises(LeaseLostError, match="does not own"):
                        await _publish(other)
            else:
                options: dict[str, Any] = {field: "wrong"}
                with pytest.raises(LeaseLostError, match="does not own"):
                    await _publish(database, **options)
        assert runner.execution == original and runner.progress_result == {"old": True}
        assert await _rows(database, "SELECT object_id FROM records WHERE object_id='plan'") == []


@pytest.mark.parametrize("mode", ("http", "analysis", "charged", "retained"))
async def test_bridge_rejects_noncoordinator_and_paid_authorization_contexts(
    tmp_path: Path, mode: str
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        runner, definition = await _fixture(database)
        if mode in {"http", "analysis"}:
            definition = definition.model_copy(update={"resources": (ResourceRequest(name=mode),)})
        async with LogicalPhaseHooks().scope(runner, definition):
            phase = current_logical_phase()
            assert phase is not None
            if mode == "charged":
                phase.charged["budget"] = 1
            elif mode == "retained":
                phase.resumed_request = {"request": "paid"}
            with pytest.raises(LeaseLostError, match="offline coordinator"):
                await _publish(database)
        assert runner.progress_result == {"old": True}


async def test_nested_writer_is_rejected_before_mutation_and_outer_rollback(tmp_path: Path) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        runner, definition = await _fixture(database)
        original = runner.execution
        async with LogicalPhaseHooks().scope(runner, definition):
            with pytest.raises(RuntimeError, match="outer rollback"):
                async with database._connections.writer():
                    with pytest.raises(RuntimeError, match="outer writer"):
                        await _publish(database)
                    assert runner.execution == original and runner.progress_result == {"old": True}
                    raise RuntimeError("outer rollback")
        snapshot = await runner.storage.load("work")
        assert snapshot is not None and snapshot.execution == original
        assert await _rows(database, "SELECT object_id FROM records WHERE object_id='plan'") == []


@pytest.mark.parametrize("failure", ("revision", "epoch", "cancel", "duplicate"))
async def test_native_fences_and_late_sql_failure_leave_memory_unchanged(
    tmp_path: Path, failure: Literal["revision", "epoch", "cancel", "duplicate"]
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        runner, definition = await _fixture(database)
        original = runner.execution
        expected_error: type[Exception] = ExecutionFenceError
        if failure == "revision":
            _ = await runner.storage.checkpoint(
                original,
                command_identifier="other",
                result={"other": True},
                resume_descriptor=None,
                now_utc_ns=NOW,
            )
        elif failure == "epoch":
            await runner.storage.activate_owner("next", 2)
        elif failure == "cancel":
            assert await runner.storage.request_cancellation("work")
            expected_error = ExecutionCancelled
        else:
            expected_error = apsw.ConstraintError
        records = (_record("plan"), _record("source")) if failure == "duplicate" else None
        async with LogicalPhaseHooks().scope(runner, definition):
            with pytest.raises(expected_error):
                await _publish(database, records=records)
        assert runner.execution == original and runner.progress_result == {"old": True}
        assert await _rows(database, "SELECT object_id FROM records WHERE object_id='plan'") == []
        assert await _rows(database, "SELECT id FROM objects WHERE id='body'") == []


async def test_cancellation_after_commit_cannot_skip_local_revision_and_progress_update(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    committed, finish, done = anyio.Event(), anyio.Event(), anyio.Event()
    scope = anyio.CancelScope()
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        runner, definition = await _fixture(database)
        original = runner.execution
        checkpoint = runner.storage.checkpoint

        async def delayed(execution: LogicalExecution, **kwargs: Any) -> LogicalExecution:
            updated = await checkpoint(execution, **kwargs)
            committed.set()
            await finish.wait()
            return updated

        monkeypatch.setattr(runner.storage, "checkpoint", delayed)

        async def publish() -> None:
            with scope:
                async with LogicalPhaseHooks().scope(runner, definition):
                    await _publish(database)
                    assert runner.progress_initialized
                    assert (await database.work_progress(("work",)))[0]["result"] == {"new": True}
            done.set()

        try:
            async with anyio.create_task_group() as tasks:
                _ = tasks.start_soon(publish)
                try:
                    with anyio.fail_after(4):
                        await committed.wait()
                        scope.cancel()
                        assert await runner.storage.request_cancellation("work")
                        assert runner.execution == original and not done.is_set()
                        finish.set()
                        await done.wait()
                finally:
                    finish.set()
        finally:
            finish.set()
        assert runner.execution.revision == original.revision + 1
        assert runner.progress_result == {"new": True}
        snapshot = await runner.storage.load("work")
        assert (
            snapshot is not None
            and snapshot.execution == runner.execution
            and snapshot.cancel_requested
        )
        assert await _rows(database, "SELECT object_id FROM records WHERE object_id='plan'") == [
            ("plan",)
        ]
