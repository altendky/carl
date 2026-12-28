"""Bounded admission groups retain order, barriers and ownership cleanup."""

# Run the real inbox/storage boundary without starting physical handlers.
# pyright: reportPrivateUsage=false

from __future__ import annotations

from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from pathlib import Path
from uuid import uuid4

import anyio
import pytest

from carl._tests.test_fair_discovery_native import _controller as _controller
from carl._tests.test_fair_discovery_native import anyio_backend as anyio_backend
from carl._tests.test_fair_storage import _seed
from carl._tests.test_stage_storage import COMPONENT, KIND, NOW, _enqueue
from carl._tests.test_worker import _provenance
from carl.core.stages import StageDefinition
from carl.core.travel_data import TRAVEL_DATA_SETUP_WORK_KIND
from carl.core.work import WorkCapability, WorkDefinition
from carl.io.connectivity import ConnectivityMonitor
from carl.io.execution_owner import ExecutionOwnerLease
from carl.io.logical_execution_storage import AdmittedAttempt, PreparedBeginAttempt
from carl.io.logical_phase import current_resident_identity
from carl.io.logical_residents import LogicalResidentPool
from carl.io.logical_runtime import LogicalRuntime
from carl.io.logical_scheduler import LogicalScheduler
from carl.io.sqlite import Database
from carl.io.stage_policy import StagePolicy
from carl.io.stage_workers import StageHandlerRegistry, WorkStageAdapter

pytestmark = pytest.mark.anyio
IMAGE = ("carl", "ebay", "collect", "image")
type Factory = Callable[[WorkDefinition, str, str], StageDefinition]


def _stage(work: WorkDefinition, identifier: str, operation: str) -> StageDefinition:
    return StageDefinition(
        identifier=identifier,
        work_item_identifier=work.identifier,
        operation_identifier=operation,
        kind=work.kind,
        payload=work.payload,
    )


@asynccontextmanager
async def _runtime(
    database: Database, *, frontier: int = 32, factory: Factory = _stage
) -> AsyncIterator[LogicalRuntime]:
    owner = ExecutionOwnerLease.acquire(database.path)
    scheduler = LogicalScheduler(
        {
            "http": 25,
            "analysis": 10,
            "resident_sessions": 32,
            "resident_state_bytes": 128 * 1024 * 1024,
        },
        maximum_ready=frontier,
        unmetered_resources=frozenset({"cpu"}),
        utc_now_ns=lambda: NOW,
    )
    runtime = LogicalRuntime(
        database,
        StageHandlerRegistry(
            tuple(
                WorkStageAdapter(
                    WorkCapability(kind=kind, payload_schema_version=1), COMPONENT, factory
                )
                for kind in (KIND, IMAGE, TRAVEL_DATA_SETUP_WORK_KIND)
            ),
            (),
        ),
        scheduler,
        LogicalResidentPool(scheduler, current_resident_identity, utc_now_ns=lambda: NOW),
        owner,
        _provenance(),
        {},
        StagePolicy(ConnectivityMonitor(database, lambda: str(uuid4()), lambda: NOW)),
        utc_now_ns=lambda: NOW,
    )
    runtime.owner_epoch = await runtime.storage.next_epoch()
    await runtime.storage.activate_owner(runtime.owner_identifier, runtime.owner_epoch)
    try:
        yield runtime
    finally:
        await runtime.aclose()
        owner.close()


async def test_ordered_batches_keep_global_gate_and_build_each_stage_once(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    factories: list[str] = []

    def factory(work: WorkDefinition, identifier: str, operation: str) -> StageDefinition:
        factories.append(work.identifier)
        return _stage(work, identifier, operation)

    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        names = tuple(f"work-{i:02d}" for i in range(17))
        for name in names:
            await _enqueue(database, name)
        async with _runtime(database, factory=factory) as runtime:
            original = runtime.storage.begin_attempt_batch
            groups: list[tuple[str, ...]] = []

            async def batch(
                prepared: tuple[PreparedBeginAttempt, ...],
            ) -> tuple[AdmittedAttempt, ...]:
                assert runtime.scheduler._admission_pauses == 1
                groups.append(tuple(item.work for item in prepared))
                result = await original(prepared)
                assert runtime.scheduler._admission_pauses == 1
                return result

            monkeypatch.setattr(runtime.storage, "begin_attempt_batch", batch)
            await runtime._admit()
            assert groups == [names[:8], names[8:16], names[16:]]
            assert tuple(runtime.entries) == names
            assert factories == list(names)
            assert len(runtime.scheduler.ready_tasks) == 17
            assert runtime.scheduler.running_count == 0
            assert runtime.scheduler._admission_pauses == 0


async def test_pending_admissions_count_against_frontier_capacity(tmp_path: Path) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        for index in range(20):
            await _enqueue(database, f"work-{index:02d}")
        async with _runtime(database, frontier=3) as runtime:
            await runtime._admit()
            assert tuple(runtime.entries) == ("work-00", "work-01", "work-02")
            async with database._connections.reader() as connection:
                assert await (
                    await connection.execute("SELECT count(*) FROM logical_executions")
                ).fetchall() == [(3,)]


@pytest.mark.parametrize("barrier", ("dependency", "dataset"))
async def test_dependency_and_dataset_barriers_flush_in_original_order(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    barrier: str,
) -> None:
    events: list[str] = []

    def factory(work: WorkDefinition, identifier: str, operation: str) -> StageDefinition:
        events.append("factory:" + work.identifier)
        stage = _stage(work, identifier, operation)
        if barrier == "dependency" and work.identifier == "work-01":
            stage = stage.model_copy(update={"dependency_work_identifiers": ("missing-child",)})
        return stage

    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        for index in range(3):
            await _enqueue(
                database,
                f"work-{index:02d}",
                kind=(TRAVEL_DATA_SETUP_WORK_KIND if index == 1 and barrier == "dataset" else KIND),
            )
        async with _runtime(database, factory=factory) as runtime:
            original_batch = runtime.storage.begin_attempt_batch
            original_begin = runtime.storage.begin_attempt
            original_checkpoint = runtime.storage.checkpoint

            async def batch(
                prepared: tuple[PreparedBeginAttempt, ...],
            ) -> tuple[AdmittedAttempt, ...]:
                events.append("batch:" + ",".join(item.work for item in prepared))
                return await original_batch(prepared)

            async def begin(**kwargs: object) -> object:
                events.append("single:" + str(kwargs["work_item_identifier"]))
                return await original_begin(**kwargs)  # pyright: ignore[reportArgumentType]

            async def checkpoint(*args: object, **kwargs: object) -> object:
                events.append("checkpoint")
                return await original_checkpoint(*args, **kwargs)  # pyright: ignore[reportArgumentType]

            monkeypatch.setattr(runtime.storage, "begin_attempt_batch", batch)
            monkeypatch.setattr(runtime.storage, "begin_attempt", begin)
            monkeypatch.setattr(runtime.storage, "checkpoint", checkpoint)
            await runtime._admit()
            writes = [event for event in events if not event.startswith("factory:")]
            assert writes == [
                "batch:work-00",
                "single:work-01",
                *(["checkpoint"] if barrier == "dependency" else []),
                "batch:work-02",
            ]
            if barrier == "dependency":
                assert events.index("checkpoint") < events.index("factory:work-02")
                assert tuple(runtime.entries) == ("work-00", "work-02")
            else:
                assert runtime._datasets == {"work-01"}
                assert runtime.scheduler.occupied["dataset_workflows"] == 1


async def test_cancelled_middle_candidate_rolls_back_batch_then_retries_in_order(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        names = ("work-00", "work-01", "work-02")
        for name in names:
            await _enqueue(database, name)
        async with _runtime(database) as runtime:
            original = runtime.storage.begin_attempt_batch
            groups: list[tuple[str, ...]] = []

            async def batch(
                prepared: tuple[PreparedBeginAttempt, ...],
            ) -> tuple[AdmittedAttempt, ...]:
                groups.append(tuple(item.work for item in prepared))
                if len(groups) == 1:
                    _ = await database.cancel_work(
                        "work-01", reason="race", caller="fixture", requested_at_utc_ns=NOW
                    )
                return await original(prepared)

            monkeypatch.setattr(runtime.storage, "begin_attempt_batch", batch)
            await runtime._admit()
            assert groups == [names, (names[0],), (names[1],), (names[2],)]
            assert tuple(runtime.entries) == (names[0], names[2])
            async with database._connections.reader() as connection:
                assert await (
                    await connection.execute(
                        "SELECT work_item_id,attempt FROM work_operations ORDER BY work_item_id"
                    )
                ).fetchall() == [(names[0], 1), (names[2], 1)]


@pytest.mark.parametrize("fail", (False, True))
async def test_duplicate_acquisitions_stay_exclusive_and_failed_batch_unwinds_reservations(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    fail: bool,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        for index in range(2):
            await _enqueue(
                database,
                f"work-{index:02d}",
                kind=IMAGE,
                payload={"url": "https://i.ebayimg.com/images/g/shared/s-l100.jpg"},
            )
        async with _runtime(database) as runtime:
            if fail:

                async def broken(
                    _prepared: tuple[PreparedBeginAttempt, ...],
                ) -> tuple[AdmittedAttempt, ...]:
                    raise OSError("writer failed")

                monkeypatch.setattr(runtime.storage, "begin_attempt_batch", broken)
                with pytest.raises(OSError, match="writer failed"):
                    await runtime._admit()
                assert runtime._acquisitions == {} and runtime.entries == {}
                assert runtime.scheduler._admission_pauses == 0
            else:
                await runtime._admit()
                assert tuple(runtime.entries) == ("work-00",)
                assert tuple(runtime._acquisitions.values()) == ("work-00",)


async def test_lost_batch_ack_releases_memory_and_reuses_committed_attempts(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        for index in range(2):
            await _enqueue(
                database,
                f"work-{index:02d}",
                kind=IMAGE,
                payload={"url": f"https://i.ebayimg.com/images/g/photo{index}/s-l100.jpg"},
            )
        async with _runtime(database) as runtime:
            original = runtime.storage.begin_attempt_batch
            committed = anyio.Event()
            scopes: list[anyio.CancelScope] = []

            async def lose_ack(
                prepared: tuple[PreparedBeginAttempt, ...],
            ) -> tuple[AdmittedAttempt, ...]:
                _ = await original(prepared)
                committed.set()
                await anyio.sleep_forever()
                raise AssertionError("The cancelled acknowledgement waiter returned")

            async def admit() -> None:
                with anyio.CancelScope() as scope:
                    scopes.append(scope)
                    await runtime._admit()

            monkeypatch.setattr(runtime.storage, "begin_attempt_batch", lose_ack)
            async with anyio.create_task_group() as tasks:
                tasks.start_soon(admit)
                with anyio.fail_after(5):
                    await committed.wait()
                scopes[0].cancel()
            assert runtime.entries == {} and runtime._acquisitions == {}
            assert runtime.scheduler._admission_pauses == 0
            monkeypatch.setattr(runtime.storage, "begin_attempt_batch", original)
            await runtime._admit()
            assert tuple(runtime.entries) == ("work-00", "work-01")
            assert len(runtime._acquisitions) == 2
            async with database._connections.reader() as connection:
                assert await (
                    await connection.execute(
                        "SELECT attempt FROM work_operations ORDER BY work_item_id"
                    )
                ).fetchall() == [(1,), (1,)]


async def test_full_frontier_flushes_pending_and_rotates_only_once(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        for index in range(3):
            _ = await _seed(database, f"A-{index}", root="root-A", workspace="A", register=False)
        async with _runtime(database, frontier=3) as runtime:
            await runtime._admit()
            assert len(runtime.entries) == 3
            for index in range(3):
                _ = await _seed(
                    database, f"B-{index}", root="root-B", workspace="B", register=False
                )
            original = runtime._rotate_ready
            rotations = 0

            async def rotate(*args: object, **kwargs: object) -> bool:
                nonlocal rotations
                rotations += 1
                return await original(*args, **kwargs)  # pyright: ignore[reportArgumentType]

            monkeypatch.setattr(runtime, "_rotate_ready", rotate)
            await runtime._admit()
            assert rotations == 1
            assert len(runtime.entries) == 3
            assert [name for name in runtime.entries if name.startswith("B-")] == ["B-0"]
            assert len(runtime._parked_ready) == 1


async def test_same_owner_recovery_is_a_barrier_between_ordinary_batches(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        names = ("work-00", "work-01", "work-02")
        for name in names:
            await _enqueue(database, name)
        async with _runtime(database) as runtime:
            recovered = await runtime.storage.begin_attempt(
                work_item_identifier="work-01",
                operation_identifier="recovered-operation",
                token="recovered-token",
                owner_identifier=runtime.owner_identifier,
                owner_epoch=runtime.owner_epoch,
                command_identifier="recovered-command",
                component=COMPONENT,
                provenance=_provenance(),
                now_utc_ns=NOW,
            )
            candidates = database.logical_work_candidates
            original = runtime.storage.begin_attempt_batch
            groups: list[tuple[str, ...]] = []

            async def ordered(**kwargs: object) -> object:
                rows = await candidates(**kwargs)  # pyright: ignore[reportArgumentType]
                by_name = {
                    work.identifier: (work, context, snapshot) for work, context, snapshot in rows
                }
                return tuple(by_name[name] for name in names)

            async def batch(
                prepared: tuple[PreparedBeginAttempt, ...],
            ) -> tuple[AdmittedAttempt, ...]:
                groups.append(tuple(item.work for item in prepared))
                return await original(prepared)

            monkeypatch.setattr(database, "logical_work_candidates", ordered)
            monkeypatch.setattr(runtime.storage, "begin_attempt_batch", batch)
            await runtime._admit()
            assert groups == [("work-00",), ("work-02",)]
            assert tuple(runtime.entries) == names
            assert runtime.entries["work-01"].runner.execution == recovered
            async with database._connections.reader() as connection:
                assert await (
                    await connection.execute(
                        "SELECT count(*) FROM work_operations WHERE work_item_id='work-01'"
                    )
                ).fetchall() == [(1,)]
