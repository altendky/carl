"""Logical dataset phases retain file outcomes across missing SQLite receipts."""

# Private fixture storage verifies no legacy lease/admission ledgers are used.
# pyright: reportPrivateUsage=false

from pathlib import Path
from time import time_ns
from typing import cast, override

import anyio
import httpx
import pytest

from carl._tests.test_dataset_workflow_owner import _directories
from carl._tests.test_logical_runtime import _running
from carl._tests.test_stage_execution import _PROVENANCE
from carl._tests.test_stage_storage import _scalar
from carl.core.dataset_downloads import DatasetSource, DatasetTransfer
from carl.core.dataset_setup import DatasetSetupReference, DatasetSetupState
from carl.core.dataset_workflows import DatasetWorkflowDefinition
from carl.core.fair_scheduling import SchedulingContext
from carl.core.json import encode_json
from carl.core.models import JsonValue
from carl.core.stages import StageDefinition
from carl.core.travel_data import TravelDataSetupRequest, TravelDataSetupResult, travel_data_work
from carl.core.work import WorkRequester
from carl.dataset_setup_stages import (
    build_dataset_setup_logical_registry,
    finish_dataset_setup_logical,
    is_dataset_setup_owned_stage,
)
from carl.io.dataset_downloads import verify_dataset_file
from carl.io.dataset_setup import DatasetSetupEngine
from carl.io.dataset_setup_files import read_setup_state, read_setup_value
from carl.io.dataset_workflow_files import (
    active_journal,
    dataset_workflow_gate,
    read_journal,
    workflow_directory,
)
from carl.io.dataset_workflow_owner import DatasetWorkflowOwner, open_dataset_workflow
from carl.io.execution_owner import ExecutionOwnerLease
from carl.io.local_resources import current_local_execution
from carl.io.logical_execution_storage import LogicalExecutionStorage
from carl.io.logical_phase import LogicalPhaseHooks
from carl.io.logical_runner import LogicalRunner
from carl.io.logical_scheduler import LogicalScheduler
from carl.io.paths import CarlDirectories
from carl.io.sqlite import Database
from carl.io.stage_publication import StageHandlerResult

pytestmark = pytest.mark.anyio


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


class _Engine(DatasetSetupEngine):
    def __init__(
        self, directories: CarlDirectories, *, transport: httpx.AsyncBaseTransport
    ) -> None:
        super().__init__(directories, transport=transport)
        self.phases: list[str] = []

    @override
    async def step(
        self, owner: DatasetWorkflowOwner, state: DatasetSetupState
    ) -> DatasetSetupState:
        _ = owner.lock_fd
        assert current_local_execution() is not None
        self.phases.append(state.phase)
        if state.phase == "prepare":
            source = DatasetSource(
                identifier="fixture",
                name="source.zip",
                url="https://dataset.invalid/source.zip",
                maximum_bytes=1024,
            )
            return state.model_copy(
                update={
                    "phase": "capture_http",
                    "value": {
                        "capture": {
                            "source": source.model_dump(mode="json"),
                            "purpose": "fixture",
                            "key": "source",
                            "attempt": 0,
                        },
                    },
                }
            )
        if state.phase in ("capture_http", "capture_prepare"):
            return await super().step(owner, state)
        assert state.phase == "capture_verify"
        assert isinstance(state.value, dict)
        capture = cast("dict[str, JsonValue]", state.value)["capture"]
        assert isinstance(capture, dict)
        typed_capture = cast("dict[str, JsonValue]", capture)
        source = DatasetSource.model_validate_json(encode_json(typed_capture["source"]))
        reference = DatasetSetupReference.model_validate_json(
            encode_json(typed_capture["transfer"])
        )
        transfer = DatasetTransfer.model_validate_json(
            encode_json(read_setup_value(owner.directory, reference))
        )
        receipt = await verify_dataset_file(source, transfer, directory=owner.directory)
        assert receipt.bytes == len(b"fixture source data")
        result = TravelDataSetupResult(
            provider="geonames",
            dataset_identifier="fixture-dataset",
            manifest_path=str(owner.directory / "manifest.json"),
            activated=False,
            message="Fixture verified",
        )
        return state.model_copy(
            update={"phase": "done", "value": {"result": result.model_dump(mode="json")}}
        )


@pytest.mark.parametrize("crash_phase", (None, "capture_http", "capture_verify"))
async def test_file_phase_outcome_recovers_without_repeating_physical_work(
    tmp_path: Path,
    crash_phase: str | None,
) -> None:
    directories = _directories(tmp_path)
    directories.data.mkdir()
    captures: list[str] = []

    async def respond(request: httpx.Request) -> httpx.Response:
        captures.append(str(request.url))
        return httpx.Response(200, content=b"fixture source data")

    owner: ExecutionOwnerLease | None = None
    try:
        async with Database.managed(directories.database_file, initialize=True) as database:
            owner = ExecutionOwnerLease.acquire(directories.database_file)
            work = travel_data_work(
                TravelDataSetupRequest(
                    request_identifier="fixture", provider="geonames", activate=False
                )
            )
            _ = await database.enqueue_work(
                work,
                WorkRequester(
                    request_identifier="request", kind=("test",), identifier="fixture", context={}
                ),
                event_identifier="enqueue",
                enqueued_at_utc_ns=time_ns(),
            )
            store = LogicalExecutionStorage(database._connections)
            await store.initialize()
            engine = _Engine(directories, transport=httpx.MockTransport(respond))
            engine.phases = []
            registry = build_dataset_setup_logical_registry(database, engine)
            adapter = registry.adapters[0]
            definition = adapter.initial_stage(work, "initial", "operation")
            await store.activate_owner("owner", 1)
            execution = await store.begin_attempt(
                work_item_identifier=work.identifier,
                operation_identifier="operation",
                token="first",
                owner_identifier="owner",
                owner_epoch=1,
                command_identifier="begin",
                component=adapter.component,
                provenance=_PROVENANCE,
                now_utc_ns=time_ns(),
            )
            failed = False

            async def transform(
                stage: StageDefinition, result: StageHandlerResult
            ) -> StageHandlerResult:
                nonlocal failed
                if is_dataset_setup_owned_stage(stage):
                    state = read_setup_state(
                        directories.travel_data_directory,
                        DatasetSetupReference.model_validate_json(encode_json(stage.payload)),
                    )
                    if state.phase == crash_phase and not failed:
                        failed = True
                        raise RuntimeError("simulated process loss before SQLite publication")
                return result

            hooks = LogicalPhaseHooks()
            runner = LogicalRunner(
                store,
                registry,
                execution,
                definition,
                SchedulingContext(root_request_identifier="root"),
                owner,
                time_ns(),
                handler_authorizes_requests=True,
                phase_scope=hooks.scope,
                context_factory=hooks.context,
                durable_phase=is_dataset_setup_owned_stage,
                result_transform=transform,
            )
            scheduler = LogicalScheduler({"cpu": 1, "http": 1})
            scheduler.submit(runner.scheduled())
            if crash_phase is None:
                async with scheduler.managed():
                    with anyio.fail_after(5):
                        await scheduler.wait_idle()
            else:
                with pytest.raises(ExceptionGroup):
                    async with scheduler.managed():
                        with anyio.fail_after(5):
                            await scheduler.wait_idle()
                snapshot = await store.load(work.identifier)
                assert snapshot is not None and snapshot.state == "active"
                await store.activate_owner("owner", 2)
                execution = await store.begin_attempt(
                    work_item_identifier=work.identifier,
                    operation_identifier="operation",
                    token="second",
                    owner_identifier="owner",
                    owner_epoch=2,
                    command_identifier="adopt",
                    component=adapter.component,
                    provenance=_PROVENANCE,
                    now_utc_ns=time_ns(),
                )
                hooks = LogicalPhaseHooks(snapshot)
                runner = LogicalRunner(
                    store,
                    registry,
                    execution,
                    LogicalRunner.resume_stage(snapshot),
                    SchedulingContext(root_request_identifier="root"),
                    owner,
                    time_ns(),
                    handler_authorizes_requests=True,
                    phase_scope=hooks.scope,
                    context_factory=hooks.context,
                    durable_phase=is_dataset_setup_owned_stage,
                )
                scheduler = LogicalScheduler({"cpu": 1, "http": 1})
                scheduler.submit(runner.scheduled())
                async with scheduler.managed():
                    with anyio.fail_after(5):
                        await scheduler.wait_idle()
            assert captures == ["https://dataset.invalid/source.zip"]
            assert engine.phases == ["prepare", "capture_http", "capture_verify"]
            assert (await database.work(work.identifier))["state"] == "completed"
            journal = active_journal(directories)
            assert journal is not None and journal.state == "completed"
            assert journal.definition.binding is not None
            assert journal.definition.binding.operation_identifier == "operation"
            with dataset_workflow_gate(directories):
                pass
            assert await _scalar(database, "SELECT count(*) FROM work_stages") == 0
            assert await _scalar(database, "SELECT count(*) FROM resource_permits") == 0
            assert (
                await _scalar(database, "SELECT count(*) FROM logical_request_authorizations") == 1
            )
    finally:
        if owner is not None:
            owner.close()


async def test_other_file_owner_defers_durably_without_http_or_rapid_retry(tmp_path: Path) -> None:
    directories = _directories(tmp_path)
    directories.data.mkdir()
    owner: ExecutionOwnerLease | None = None
    captures: list[str] = []

    async def respond(request: httpx.Request) -> httpx.Response:
        captures.append(str(request.url))
        return httpx.Response(200, content=b"fixture source data")

    external = DatasetWorkflowDefinition(
        workflow_identifier="external",
        request=TravelDataSetupRequest(
            request_identifier="external", provider="geonames", activate=False
        ),
        recipe_identifier="fixture",
        configuration_identity="external",
    )
    try:
        async with Database.managed(directories.database_file, initialize=True) as database:
            owner = ExecutionOwnerLease.acquire(directories.database_file)
            engine = _Engine(directories, transport=httpx.MockTransport(respond))
            registry = build_dataset_setup_logical_registry(database, engine)
            work = travel_data_work(
                TravelDataSetupRequest(
                    request_identifier="queued", provider="geonames", activate=False
                )
            )
            _ = await database.enqueue_work(
                work,
                WorkRequester(
                    request_identifier="request", kind=("test",), identifier="fixture", context={}
                ),
                event_identifier="enqueue",
                enqueued_at_utc_ns=time_ns(),
            )
            async with open_dataset_workflow(directories, external) as external_owner:
                async with _running(database, registry, owner) as runtime:
                    runtime.durable_phase = is_dataset_setup_owned_stage
                    with anyio.fail_after(4):
                        while (
                            snapshot := await runtime.storage.load(work.identifier)
                        ) is None or snapshot.state != "retry":
                            await anyio.sleep(0.01)
                    assert snapshot is not None
                    assert snapshot.result == {"state": "waiting_for_dataset_workflow"}
                    await anyio.sleep(0.03)
                    assert (await database.work(work.identifier))["attempt"] == 1
                    assert runtime.scheduler.occupied.get("dataset_workflows", 0) == 0
                assert external_owner.journal.definition == external
                await external_owner.finish("cancelled")
            assert captures == [] and engine.phases == []
    finally:
        if owner is not None:
            owner.close()


async def test_runtime_serializes_workflows_and_cancellation_retires_bound_journal(
    tmp_path: Path,
) -> None:
    directories = _directories(tmp_path)
    directories.data.mkdir()
    entered = anyio.Event()
    captures: list[str] = []
    first: str | None = None
    first_workflows: list[str] = []
    seen: list[str] = []

    async def respond(request: httpx.Request) -> httpx.Response:
        captures.append(str(request.url))
        return httpx.Response(200, content=b"fixture source data")

    class Engine(_Engine):
        @override
        async def step(
            self, owner: DatasetWorkflowOwner, state: DatasetSetupState
        ) -> DatasetSetupState:
            assert state.definition.binding is not None
            work = state.definition.binding.work_item_identifier
            seen.append(work)
            if work == first and state.phase == "capture_verify":
                first_workflows.append(state.definition.workflow_identifier)
                entered.set()
                await anyio.sleep_forever()
            return await super().step(owner, state)

    owner: ExecutionOwnerLease | None = None
    try:
        async with Database.managed(directories.database_file, initialize=True) as database:
            owner = ExecutionOwnerLease.acquire(directories.database_file)
            engine = Engine(directories, transport=httpx.MockTransport(respond))
            registry = build_dataset_setup_logical_registry(database, engine)
            definitions = [
                travel_data_work(
                    TravelDataSetupRequest(
                        request_identifier=f"fixture-{index}", provider="geonames", activate=False
                    )
                )
                for index in range(2)
            ]
            first = definitions[0].identifier
            for index, work in enumerate(definitions):
                _ = await database.enqueue_work(
                    work,
                    WorkRequester(
                        request_identifier=f"request-{index}",
                        kind=("test",),
                        identifier="fixture",
                        context={},
                    ),
                    event_identifier=f"enqueue-{index}",
                    enqueued_at_utc_ns=time_ns() + index,
                )

            async def terminal(work: str, operation: str, state: str) -> None:
                await finish_dataset_setup_logical(
                    database,
                    engine,
                    work,
                    operation,
                    "completed"
                    if state == "completed"
                    else "cancelled"
                    if state == "cancelled"
                    else "failed",
                )

            async with _running(database, registry, owner, frontier=4) as runtime:
                runtime.durable_phase = is_dataset_setup_owned_stage
                runtime.dataset_terminal = terminal
                with anyio.fail_after(5):
                    await entered.wait()
                assert set(seen) == {first}
                assert runtime.scheduler.occupied["dataset_workflows"] == 1
                _ = await database.cancel_work(
                    first, reason="test", caller="fixture", requested_at_utc_ns=time_ns()
                )
                with anyio.fail_after(5):
                    while (await database.work(definitions[1].identifier))["state"] != "completed":
                        await anyio.sleep(0.01)
                assert (await database.work(first))["state"] == "cancelled"
                with anyio.fail_after(2):
                    while runtime.scheduler.occupied.get("dataset_workflows", 0):
                        await anyio.sleep(0.01)
            assert len(first_workflows) == 1
            journal = read_journal(workflow_directory(directories, first_workflows[0]))
            assert journal is not None and journal.state == "cancelled"
            assert len(captures) == 2
            assert set(seen) == {work.identifier for work in definitions}
            assert await _scalar(database, "SELECT count(*) FROM resource_permits") == 0
    finally:
        if owner is not None:
            owner.close()
