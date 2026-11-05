"""Wait publication prepares once at each required durable transaction boundary."""

# Verify actual preparation ownership, durable watch rows, and publication rollback.
# pyright: reportPrivateUsage=false

from pathlib import Path
from time import time_ns
from uuid import uuid4

import anyio
import apsw
import pytest

from carl._tests.test_resident_sessions import _COMPONENT, _PROVENANCE, _initial
from carl.core.models import NamedOutput, RecordDraft
from carl.core.resources import ResourceRequest
from carl.core.stages import StageLease, StageWaitKind, WaitWork
from carl.core.work_progress import ProgressWait, WorkProgressWatch
from carl.core.worker import CompletedWork
from carl.io.sqlite import Database
from carl.io.stage_publication import ChildOperationDraft, StagePublication
from carl.io.stages import stage_manager

pytestmark = pytest.mark.anyio


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


def _child(record: RecordDraft) -> ChildOperationDraft:
    return ChildOperationDraft(
        identifier=str(uuid4()),
        component=_COMPONENT,
        configuration={},
        inputs=(),
        records=(record,),
        artifacts=(),
        outputs=(NamedOutput(name=("evidence",), object_identifier=record.identifier),),
        result={"saved": True},
        started_at_utc="2026-01-01T00:00:00+00:00",
        ended_at_utc="2026-01-01T00:00:01+00:00",
        duration_ns=1_000_000_000,
    )


def _observe_preparation(database: Database, monkeypatch: pytest.MonkeyPatch) -> list[bool]:
    original = database.prepare_stage_progress_wait
    ownership: list[bool] = []

    async def prepare(lease: StageLease, wait: WaitWork, *, now_utc_ns: int) -> None:
        ownership.append(
            database._connections._current_writer_task_identifier == anyio.get_current_task().id
        )
        await original(lease, wait, now_utc_ns=now_utc_ns)

    monkeypatch.setattr(database, "prepare_stage_progress_wait", prepare)
    return ownership


async def _drain(database: Database) -> None:
    for _ in range(30):
        if not (await database.drain_progress_notifications(now_utc_ns=time_ns())).more:
            return
    raise AssertionError("Progress metadata did not drain within its bounded turns")


@pytest.mark.parametrize("publication", (False, True))
@pytest.mark.parametrize("source_count", (1, 129))
async def test_wait_preparation_boundaries_retain_watch_and_same_attempt_wake(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, publication: bool, source_count: int
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        sources = tuple([await _initial(database, resources=()) for _ in range(source_count)])
        parent = await _initial(database, resources=(ResourceRequest(name="cpu"),))
        await database.register_stage(parent, created_at_utc_ns=time_ns())
        await database.register_stage(sources[0], created_at_utc_ns=time_ns())
        manager = stage_manager(database)
        evidence = RecordDraft(
            identifier="child-evidence", kind=("test", "child"), schema_version=1, value={}
        )
        child = _child(evidence)
        ownership = _observe_preparation(database, monkeypatch)
        continuation = parent.model_copy(update={"identifier": "continuation", "resources": ()})
        async with manager.admit(
            parent.identifier, component=_COMPONENT, provenance=_PROVENANCE, invocation={}
        ) as admission:
            execution = admission.execution
            assert execution is not None
            wait = WaitWork(
                continuation=continuation,
                wait_kind=StageWaitKind.DEPENDENCY,
                result={"waiting": True},
                progress_wait=ProgressWait(
                    observed_through_revision=await database.work_progress_watermark(),
                    watch=WorkProgressWatch(
                        work_identifiers=tuple(source.work_item_identifier for source in sources)
                    ),
                ),
            )
            await execution.apply(StagePublication(wait, (child,)) if publication else wait)
            assert ownership == ([False, True] if publication else [False])
            assert execution.finalized
        assert await database.resource_occupancy(manager.resources.scope) == {}
        async with database._connections.reader() as connection:
            build = await (
                await connection.execute(
                    "SELECT state,chunk_count FROM progress_wait_builds WHERE work_id=?",
                    (parent.work_item_identifier,),
                )
            ).fetchone()
        assert build is not None
        assert tuple(build) == (("building", 2) if source_count > 128 else ("armed", 1))
        if publication:
            assert (await database.get_record(evidence.identifier))[2] == {}
            assert (await database.operation(child.identifier))["state"] == "completed"
        await _drain(database)
        async with database._connections.reader() as connection:
            members = await (
                await connection.execute("SELECT count(*) FROM progress_wait_members")
            ).fetchone()
        assert members is not None and members[0] == source_count
        async with manager.admit(
            sources[0].identifier, component=_COMPONENT, provenance=_PROVENANCE, invocation={}
        ) as admission:
            assert admission.execution is not None
            await admission.execution.apply(CompletedWork(result={"changed": True}))
        await _drain(database)
        async with manager.admit(
            continuation.identifier, component=_COMPONENT, provenance=_PROVENANCE, invocation={}
        ) as admission:
            resumed = admission.execution
            assert resumed is not None
            assert resumed.lease.work_lease.attempt == 1
            assert resumed.lease.definition.operation_identifier == parent.operation_identifier
            await resumed.apply(CompletedWork(result={"done": True}))
        assert (await database.work(parent.work_item_identifier))["attempt"] == 1


async def test_large_publication_failure_preserves_prepared_sources_and_rolls_back_children(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        sources = tuple([await _initial(database, resources=()) for _ in range(129)])
        parent = await _initial(database, resources=())
        await database.register_stage(parent, created_at_utc_ns=time_ns())
        record = RecordDraft(identifier="duplicate", kind=("test",), schema_version=1, value={})
        child = _child(record)
        ownership = _observe_preparation(database, monkeypatch)
        manager = stage_manager(database)
        async with manager.admit(
            parent.identifier, component=_COMPONENT, provenance=_PROVENANCE, invocation={}
        ) as admission:
            execution = admission.execution
            assert execution is not None
            wait = WaitWork(
                continuation=parent.model_copy(update={"identifier": "continuation"}),
                wait_kind=StageWaitKind.DEPENDENCY,
                result={"waiting": True},
                records=(record,),
                progress_wait=ProgressWait(
                    observed_through_revision=await database.work_progress_watermark(),
                    watch=WorkProgressWatch(
                        work_identifiers=tuple(source.work_item_identifier for source in sources)
                    ),
                ),
            )
            with pytest.raises(apsw.ConstraintError):
                await execution.apply(StagePublication(wait, (child,)))
            assert ownership == [False, True]
            assert not execution.finalized
            assert await database.validate_stage(execution.lease, now_utc_ns=time_ns())
            assert (await database.work(parent.work_item_identifier))["result"] is None
            with pytest.raises(KeyError):
                await database.get_record(record.identifier)
            with pytest.raises(KeyError):
                await database.operation(child.identifier)
            async with database._connections.reader() as connection:
                prepared = await (
                    await connection.execute(
                        "SELECT state,chunk_count FROM progress_wait_builds WHERE work_id=?",
                        (parent.work_item_identifier,),
                    )
                ).fetchone()
                chunks = await (
                    await connection.execute("SELECT count(*) FROM progress_wait_source_chunks")
                ).fetchone()
            assert prepared is not None and tuple(prepared) == ("prepared", 2)
            assert chunks is not None and chunks[0] == 2
