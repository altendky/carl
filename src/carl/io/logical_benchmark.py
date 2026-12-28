"""Measure real Facebook image handlers on the private logical execution runtime."""

# Reuse the existing private benchmark fixture rather than duplicating its work.
# pyright: reportPrivateUsage=false

from __future__ import annotations

import argparse
import hashlib
import json
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager
from dataclasses import asdict, dataclass
from pathlib import Path
from time import perf_counter_ns
from typing import TYPE_CHECKING, Concatenate
from uuid import uuid4

import anyio

from carl.core.benchmark import BenchmarkConfig, BenchmarkMode, BenchmarkScenario
from carl.core.facebook_images import COLLECT_IMAGE_WORK_KIND
from carl.core.fair_scheduling import SchedulingContext
from carl.core.stages import StageDefinition
from carl.core.work import WorkCapability, WorkDefinition
from carl.facebook_stateless_stages import (
    FacebookStatelessStageDependencies,
    build_facebook_stateless_stage_registry,
)
from carl.io.db import DatabaseConnections
from carl.io.logical_execution_storage import LogicalExecutionStorage
from carl.io.logical_phase import LogicalPhaseHooks
from carl.io.logical_runner import LogicalRunner
from carl.io.logical_scheduler import LogicalScheduler, LogicalTask
from carl.io.proton import SharedProtonWireproxyManager
from carl.io.provenance import collect_code_provenance_async
from carl.io.resource_permits import current_resource_manager
from carl.io.scheduler_benchmark import (
    _directories,
    _enqueue,
    _images,
    _png,
    _State,
    _verify_images,
)
from carl.io.sqlite import Database
from carl.io.stage_workers import WorkStageAdapter

if TYPE_CHECKING:
    import apsw


@dataclass
class _WriterCost:
    transactions: int = 0
    transaction_ns: int = 0


@asynccontextmanager
async def _measure_writer(connections: DatabaseConnections) -> AsyncGenerator[_WriterCost]:
    """Measure outer transaction bodies/commit without SQL tracing or row polling."""

    original = connections.writer
    original_run_write = connections.run_write
    cost = _WriterCost()

    @asynccontextmanager
    async def writer():
        nested = connections._current_writer_task_identifier == anyio.get_current_task().id
        acquired: int | None = None
        try:
            async with original() as connection:
                acquired = perf_counter_ns()
                yield connection
        finally:
            if not nested and acquired is not None:
                cost.transactions += 1
                cost.transaction_ns += perf_counter_ns() - acquired

    async def run_write[**P, T](
        function: Callable[Concatenate[apsw.Connection, P], T],
        /,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> T:
        nested = connections._current_writer_task_identifier == anyio.get_current_task().id
        acquired: int | None = None

        def measured(connection: apsw.Connection) -> T:
            nonlocal acquired
            acquired = perf_counter_ns()
            return function(connection, *args, **kwargs)

        try:
            return await original_run_write(measured)
        finally:
            if not nested and acquired is not None:
                cost.transactions += 1
                cost.transaction_ns += perf_counter_ns() - acquired

    connections.writer = writer
    connections.run_write = run_write
    try:
        yield cost
    finally:
        connections.writer = original
        connections.run_write = original_run_write


@dataclass(frozen=True, slots=True)
class LogicalBenchmarkRun:
    runtime: str
    elapsed_ns: int
    completed: int
    capture_invocations: int
    verified_images: int
    body_sha256: str
    writer_transactions: int
    writer_transaction_ns: int
    ledger_rows: dict[str, int]


async def _ledger(database: Database) -> dict[str, int]:
    names = (
        "work_stages",
        "stage_attempts",
        "stage_events",
        "resource_permits",
        "fair_admissions",
        "logical_execution_commands",
        "logical_request_authorizations",
    )
    result: dict[str, int] = {}
    async with database._connections.reader() as connection:
        tables = {
            str(row[0])
            for row in await (
                await connection.execute("SELECT name FROM sqlite_schema WHERE type='table'")
            ).fetchall()
        }
        for name in names:
            if name in tables:
                row = await (await connection.execute(f"SELECT count(*) FROM {name}")).fetchone()
                assert row is not None
                assert isinstance(row[0], int)
                result[name] = row[0]
            else:
                result[name] = 0
    return result


async def _run(
    config: BenchmarkConfig,
    root: Path,
    repository_root: Path,
) -> LogicalBenchmarkRun:
    directories = _directories(root)
    directories.data.mkdir(parents=True, exist_ok=False)
    # Both fixtures use exactly the existing deterministic body and source data.
    # Generation is setup, outside either execution timer or resource ledger.
    body = await anyio.to_thread.run_sync(_png, config, abandon_on_cancel=False)
    provenance = await collect_code_provenance_async(repository_root)
    state = _State(config, root, body, provenance)
    state.http_gate.set()
    async with Database.managed(
        directories.database_file, initialize=True, resource_capacities=config.capacities
    ) as database:
        definitions = [
            definition
            for definition in await _images(database, state, config.items * 2)
            if definition.kind == COLLECT_IMAGE_WORK_KIND
        ]
        assert len(definitions) == config.items
        await _enqueue(database, state, definitions)
        manager = current_resource_manager()
        assert manager is not None
        store = LogicalExecutionStorage(database._connections)
        await store.initialize()
        epoch = await store.next_epoch()
        await store.activate_owner("private-logical-benchmark", epoch)
        scheduler = LogicalScheduler(manager.capacities)
        proton = SharedProtonWireproxyManager()
        registry = build_facebook_stateless_stage_registry(
            FacebookStatelessStageDependencies(
                database,
                directories,
                lambda: str(uuid4()),
                proton,
                acquirer=state.acquirer(),
                utc_now_ns=state.now,
            )
        )
        gate = anyio.Event()
        with manager.acquire_active_pool() as owner:
            for definition in definitions:
                adapter = registry.require_adapter(
                    WorkCapability(
                        kind=definition.kind,
                        payload_schema_version=definition.payload_schema_version,
                    )
                )
                stage = adapter.initial_stage(definition, str(uuid4()), str(uuid4()))

                async def begin(
                    definition: WorkDefinition = definition,
                    stage: StageDefinition = stage,
                    adapter: WorkStageAdapter = adapter,
                ) -> LogicalTask:
                    await gate.wait()
                    execution = await store.begin_attempt(
                        work_item_identifier=definition.identifier,
                        operation_identifier=stage.operation_identifier,
                        token=str(uuid4()),
                        owner_identifier="private-logical-benchmark",
                        owner_epoch=epoch,
                        command_identifier=str(uuid4()),
                        component=adapter.component,
                        provenance=provenance,
                        invocation={"synthetic_benchmark": True},
                        now_utc_ns=state.now(),
                    )
                    hooks = LogicalPhaseHooks(utc_now_ns=state.now)
                    runner = LogicalRunner(
                        store,
                        registry,
                        execution,
                        stage,
                        SchedulingContext(
                            root_request_identifier=definition.identifier,
                            workspace_identifier=definition.identifier,
                        ),
                        owner,
                        state.now(),
                        handler_authorizes_requests=True,
                        phase_scope=hooks.scope,
                        context_factory=hooks.context,
                        utc_now_ns=state.now,
                        child_provenance=provenance,
                        child_invocation={"synthetic_benchmark": True},
                    )
                    return runner.scheduled()

                scheduler.submit(
                    LogicalTask(
                        definition.identifier,
                        (),
                        SchedulingContext(
                            root_request_identifier=definition.identifier,
                            workspace_identifier=definition.identifier,
                        ),
                        begin,
                        state.now(),
                    )
                )
            async with (
                proton,
                scheduler.managed(),
                _measure_writer(database._connections) as cost,
            ):
                started = perf_counter_ns()
                gate.set()
                await scheduler.wait_idle()
                ended = perf_counter_ns()
            assert scheduler.occupied == {}
        rows = [await database.work(definition.identifier) for definition in definitions]
        await _verify_images(database, state, rows)
        if any(row["state"] != "completed" for row in rows):
            raise RuntimeError("The comparison workload did not complete every image")
        if len(state.calls) != config.items or any(count != 1 for count in state.calls.values()):
            raise RuntimeError("The comparison changed the paid capture count")
        if state.active_http or state.closed_http != config.items:
            raise RuntimeError("The comparison left physical HTTP work open")
        return LogicalBenchmarkRun(
            "logical",
            ended - started,
            len(rows),
            sum(state.calls.values()),
            state.counters["verified_image_outputs"],
            hashlib.sha256(body).hexdigest(),
            cost.transactions,
            cost.transaction_ns,
            await _ledger(database),
        )


async def run_logical_benchmark(
    config: BenchmarkConfig,
    *,
    root: Path,
    repository_root: Path,
) -> LogicalBenchmarkRun:
    """Run a fresh private fixture; leave its database for caller review.

    The caller owns ``root`` and its temporary-file lifecycle. Timers include
    logical attempt creation and terminal publication, and exclude common setup.
    Outer transaction timing excludes acquisition wait and BEGIN handoff.
    """

    if config.scenario is not BenchmarkScenario.HTTP_IMAGES or config.items > 256:
        raise ValueError("This benchmark requires2..256 HTTP image items")
    with anyio.fail_after(config.timeout_seconds):
        return await _run(config, root, repository_root)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    _ = parser.add_argument("--root", required=True, type=Path)
    _ = parser.add_argument("--repository-root", type=Path, default=Path.cwd())
    _ = parser.add_argument("--items", type=int, default=64)
    _ = parser.add_argument("--image-size", type=int, default=1024)
    args = parser.parse_args()
    config = BenchmarkConfig(
        scenario=BenchmarkScenario.HTTP_IMAGES,
        mode=BenchmarkMode.THROUGHPUT,
        items=args.items,
        image_width=args.image_size,
        image_height=args.image_size,
    )

    async def run() -> None:
        result = await run_logical_benchmark(
            config,
            root=args.root,
            repository_root=args.repository_root,
        )
        print(json.dumps(asdict(result), indent=2))

    anyio.run(run, backend="trio")


if __name__ == "__main__":
    main()
