"""A parked progress subscription can expire without a child publication."""

# Reuse the actual single-owner integration harness and inspect parked timers.
# pyright: reportPrivateUsage=false

from pathlib import Path
from time import time_ns
from uuid import uuid4

import anyio
import pytest

from carl._tests.test_logical_runtime import _Payload, _running, _stage
from carl._tests.test_stage_storage import COMPONENT, KIND, NOW, _enqueue
from carl.core.stages import StageAttemptContext, StageWaitKind, WaitWork
from carl.core.work import WorkCapability
from carl.core.work_progress import ProgressWait, WorkProgressWatch
from carl.core.worker import CompletedWork
from carl.io.execution_owner import ExecutionOwnerLease
from carl.io.scheduler_benchmark import _terminal
from carl.io.sqlite import Database
from carl.io.stage_workers import StageHandlerRegistry, TypedStageHandler, WorkStageAdapter

pytestmark = pytest.mark.anyio


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


@pytest.mark.parametrize("restart", (False, True))
async def test_parked_deadline_wakes_without_child_revision(tmp_path: Path, restart: bool) -> None:
    path = tmp_path / "carl.sqlite3"
    now = NOW
    started = time_ns()
    clock = (lambda: now) if restart else (lambda: NOW + time_ns() - started)
    deadline = clock() + (100_000_000_000 if restart else 500_000_000)
    calls: list[str] = []
    async with Database.managed(path, initialize=True) as database:
        owner = ExecutionOwnerLease.acquire(path)
        try:
            await _enqueue(database, "parent", payload={"role": "parent"})

            async def phase(
                payload: _Payload, context: StageAttemptContext
            ) -> WaitWork | CompletedWork:
                nonlocal deadline
                calls.append(payload.role)
                if payload.role == "resume":
                    assert clock() >= deadline
                    return CompletedWork(result={"expired": True})
                deadline = clock() + (100_000_000_000 if restart else 500_000_000)
                return WaitWork(
                    continuation=_stage(
                        await database.work_definition("parent"),
                        str(uuid4()),
                        context.operation_identifier,
                    ).model_copy(
                        update={
                            "payload": {"role": "resume"},
                            "dependency_wait_deadline_utc_ns": deadline,
                        }
                    ),
                    wait_kind=StageWaitKind.DEPENDENCY,
                    progress_wait=ProgressWait(
                        observed_through_revision=await database.work_progress_watermark(),
                        watch=WorkProgressWatch(work_identifiers=("unchanged-child",)),
                    ),
                    result={"waiting": True},
                )

            registry = StageHandlerRegistry(
                (
                    WorkStageAdapter(
                        WorkCapability(kind=KIND, payload_schema_version=1), COMPONENT, _stage
                    ),
                ),
                (TypedStageHandler(KIND, 1, _Payload, phase),),
            )
            async with _running(database, registry, owner, poll=30, clock=clock) as runtime:
                with anyio.fail_after(5):
                    while "parent" not in runtime._dependency_deadlines:
                        await anyio.sleep(0.005)
                assert "parent" not in runtime.entries
                if not restart:
                    with anyio.fail_after(3):
                        rows = await _terminal(database, ("parent",))
                    assert rows[0]["state"] == "completed"
            if restart:
                now = deadline + 1
                async with _running(database, registry, owner, poll=30, clock=clock):
                    with anyio.fail_after(3):
                        rows = await _terminal(database, ("parent",))
                    assert rows[0]["state"] == "completed"
                    assert rows[0]["attempt"] == 1
            assert calls == ["parent", "resume"]
        finally:
            owner.close()
