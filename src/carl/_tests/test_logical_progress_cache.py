"""New attempts seed retained progress once, while later None remains authoritative."""

# Private fixtures use real retry/recovery and the production logical runtime.
# pyright: reportPrivateUsage=false

from pathlib import Path
from uuid import uuid4

import anyio
import pytest

from carl._tests.test_fair_storage import _seed
from carl._tests.test_logical_coordinator_checkpoint_fences import _fixture
from carl._tests.test_logical_execution_storage import _setup
from carl._tests.test_logical_runtime import KIND, _Payload, _running, _stage
from carl._tests.test_stage_storage import CAPABILITY, COMPONENT, NOW
from carl.core.models import JsonValue
from carl.core.stages import StageAttemptContext, StageDefinition, StageWaitKind, WaitWork
from carl.core.work import WorkDefinition
from carl.core.worker import CompletedWork
from carl.io.execution_owner import ExecutionOwnerLease
from carl.io.logical_phase import LogicalPhaseHooks, current_logical_phase
from carl.io.scheduler_benchmark import _terminal
from carl.io.sqlite import Database
from carl.io.stage_workers import StageHandlerRegistry, TypedStageHandler, WorkStageAdapter

pytestmark = pytest.mark.anyio


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


@pytest.mark.parametrize("recover", (False, True))
@pytest.mark.parametrize("first_api", ("work", "work_progress"))
async def test_new_attempt_exposes_retained_checkpoint_then_preserves_explicit_none(
    tmp_path: Path, recover: bool, first_api: str
) -> None:
    path = tmp_path / "carl.sqlite3"
    owner: ExecutionOwnerLease | None = None
    observed: list[JsonValue] = []
    try:
        async with Database.managed(path, initialize=True) as database:
            storage, old = await _setup(database)
            _ = await storage.settle(
                old,
                command_identifier="retained",
                outcome="failed" if recover else "retry",
                result={"retained": "checkpoint"},
                now_utc_ns=NOW,
            )
            if recover:
                await database.retry_terminal_work_from_operation(
                    work_item_identifier="work",
                    checkpoint_operation_identifier=old.operation_identifier,
                    retried_at_utc_ns=NOW,
                    event_identifier="recovery",
                    reason={"kind": "test"},
                )
            owner = ExecutionOwnerLease.acquire(path)

            async def phase(
                payload: _Payload, context: StageAttemptContext
            ) -> WaitWork | CompletedWork:
                active = current_logical_phase()
                assert active is not None
                row = (
                    await database.work("work")
                    if first_api == "work"
                    else (await database.work_progress(("work",)))[0]
                )
                observed.append(row["result"])
                assert active.runner.progress_initialized
                if len(observed) == 1:
                    return WaitWork(
                        continuation=StageDefinition(
                            identifier=str(uuid4()),
                            work_item_identifier="work",
                            operation_identifier=context.operation_identifier,
                            kind=KIND,
                            payload=payload.model_dump(mode="json"),
                        ),
                        wait_kind=StageWaitKind.RESOURCE,
                        result=None,
                    )
                assert (await database.work("work"))["result"] is None
                assert (await database.work_progress(("work",)))[0]["result"] is None
                async with database._connections.reader() as connection:
                    assert await (
                        await connection.execute(
                            "SELECT result_json FROM work_items WHERE id='work'"
                        )
                    ).fetchone() == ('{"retained":"checkpoint"}',)
                return CompletedWork(result={"done": True})

            registry = StageHandlerRegistry(
                (WorkStageAdapter(CAPABILITY, COMPONENT, _stage),),
                (TypedStageHandler(KIND, 1, _Payload, phase),),
            )
            async with _running(database, registry, owner):
                with anyio.fail_after(4):
                    rows = await _terminal(database, ("work",))
            assert rows[0]["state"] == "completed" and rows[0]["attempt"] == 2
            assert observed == [{"retained": "checkpoint"}, None]
    finally:
        if owner is not None:
            owner.close()


async def test_own_result_overlay_does_not_affect_other_work_or_database(tmp_path: Path) -> None:
    async with Database.managed(tmp_path / "one.sqlite3", initialize=True) as one:
        runner, definition = await _fixture(one)
        _ = await _seed(one, "other", root="other", register=False)
        async with one._connections.writer() as connection:
            _ = await connection.execute(
                "UPDATE work_items SET result_json=? WHERE id='other'", ('{"other":true}',)
            )
        async with Database.managed(tmp_path / "two.sqlite3", initialize=True) as two:
            _ = await _setup(two)
            async with two._connections.writer() as connection:
                _ = await connection.execute(
                    "UPDATE work_items SET result_json=? WHERE id='work'",
                    ('{"another_database":true}',),
                )
            runner.progress_result = None
            async with LogicalPhaseHooks().scope(runner, definition):
                assert (await one.work("work"))["result"] is None
                assert (await one.work("other"))["result"] == {"other": True}
                assert (await one.work_progress(("other", "work")))[0]["result"] == {"other": True}
                assert (await two.work("work"))["result"] == {"another_database": True}
                assert (await two.work_progress(("work",)))[0]["result"] == {
                    "another_database": True
                }
                assert runner.progress_result is None and runner.progress_initialized


@pytest.mark.parametrize("initialized_none", (False, True))
async def test_tiny_frontier_rotation_preserves_unknown_retained_progress_or_known_none(
    tmp_path: Path, initialized_none: bool
) -> None:
    path = tmp_path / "carl.sqlite3"
    owner: ExecutionOwnerLease | None = None
    late_entered = anyio.Event()
    try:
        async with Database.managed(path, initialize=True) as database:
            storage, old = await _setup(database)
            _ = await storage.settle(
                old,
                command_identifier="retry",
                outcome="retry",
                result={"retained": "checkpoint"},
                now_utc_ns=NOW,
            )
            owner = ExecutionOwnerLease.acquire(path)

            def initial(work: WorkDefinition, identifier: str, operation: str) -> StageDefinition:
                stage = _stage(work, identifier, operation)
                if work.identifier == "work" and not initialized_none:
                    stage = stage.model_copy(update={"not_before_utc_ns": NOW + 10_000_000_000})
                return stage

            async def phase(
                payload: _Payload, context: StageAttemptContext
            ) -> WaitWork | CompletedWork:
                if context.work_item_identifier == "late":
                    late_entered.set()
                    await anyio.sleep_forever()
                assert initialized_none
                return WaitWork(
                    continuation=StageDefinition(
                        identifier="future",
                        work_item_identifier="work",
                        operation_identifier=context.operation_identifier,
                        kind=KIND,
                        payload=payload.model_dump(mode="json"),
                        not_before_utc_ns=NOW + 10_000_000_000,
                    ),
                    wait_kind=StageWaitKind.TIME,
                    result=None,
                )

            registry = StageHandlerRegistry(
                (WorkStageAdapter(CAPABILITY, COMPONENT, initial),),
                (TypedStageHandler(KIND, 1, _Payload, phase),),
            )
            async with _running(database, registry, owner, frontier=1) as runtime:
                with anyio.fail_after(4):
                    while (
                        "work" not in runtime.entries
                        or runtime.entries["work"].runner.definition.not_before_utc_ns <= NOW
                    ):
                        await anyio.sleep(0.001)
                    assert runtime.entries["work"].runner.progress_initialized is initialized_none
                    _ = await _seed(database, "late", root="late", workspace="late", register=False)
                    await late_entered.wait()
                    snapshot = await storage.load("work")
                    assert snapshot is not None and snapshot.execution.attempt == 2
                    assert snapshot.result == (
                        None if initialized_none else {"retained": "checkpoint"}
                    )
                    assert "work" not in runtime.entries
    finally:
        if owner is not None:
            owner.close()
