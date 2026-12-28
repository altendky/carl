"""The composed worker admits paid HTTP only after connectivity is known healthy."""

# Observe the real owner while bounded phases replace external marketplace calls.
# pyright: reportPrivateUsage=false

from dataclasses import replace
from pathlib import Path
from time import time_ns
from typing import cast
from uuid import uuid4

import anyio
import pytest

from carl import work_runtime
from carl._tests.test_ebay_workers import _directories
from carl._tests.test_worker import _provenance
from carl.core.ebay_items import (
    COLLECT_EBAY_DESCRIPTION_WORK_KIND,
    COLLECT_EBAY_IMAGE_WORK_KIND,
    EXTRACT_EBAY_ITEM_WORK_KIND,
)
from carl.core.models import CodeProvenance, JsonValue, StrictModel
from carl.core.resources import ResourceRequest
from carl.core.stages import StageAttemptContext, StageDefinition, WaitWork
from carl.core.work import SchedulingScope, SchedulingScopeKind, WorkDefinition, WorkRequester
from carl.core.worker import CompletedWork, RetryWork
from carl.io.connectivity import ConnectivityMonitor
from carl.io.logical_runtime import LogicalRuntime
from carl.io.network_activity import network_activity_definition
from carl.io.sqlite import Database
from carl.io.stage_policy import _RECORD, _REVIEW, StagePolicy, _Review
from carl.io.stage_workers import StageHandlerRegistry, TypedStageHandler

pytestmark = pytest.mark.anyio
_PHASE = ("test", "connectivity_admission")
_KINDS = {
    "http": COLLECT_EBAY_DESCRIPTION_WORK_KIND,
    "cpu": COLLECT_EBAY_IMAGE_WORK_KIND,
    "metadata": EXTRACT_EBAY_ITEM_WORK_KIND,
}
_RESOURCES: dict[tuple[str, ...], tuple[ResourceRequest, ...]] = {
    COLLECT_EBAY_DESCRIPTION_WORK_KIND: (ResourceRequest(name="http"),),
    COLLECT_EBAY_IMAGE_WORK_KIND: (ResourceRequest(name="cpu"),),
    EXTRACT_EBAY_ITEM_WORK_KIND: (),
}


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


class _Payload(StrictModel):
    role: str


async def _enqueue(database: Database, role: str, identifier: str) -> None:
    kind = _KINDS[role]
    _ = await database.enqueue_work(
        WorkDefinition(
            identifier=identifier,
            kind=kind,
            payload_schema_version=1,
            payload={"role": role},
            deduplication_identity=(identifier,),
            not_before_utc_ns=0,
            scopes=(
                SchedulingScope(kind=SchedulingScopeKind.OVERALL, identity=()),
                SchedulingScope(kind=SchedulingScopeKind.WORK_KIND, identity=kind),
            ),
        ),
        WorkRequester(
            request_identifier=str(uuid4()), kind=("test",), identifier=identifier, context={}
        ),
        event_identifier=str(uuid4()),
        enqueued_at_utc_ns=time_ns(),
    )


async def _completed(database: Database, identifier: str) -> None:
    with anyio.fail_after(5):
        while (state := await database.work_state(identifier)).value in {
            "pending",
            "leased",
            "cancelling",
        }:
            await anyio.sleep(0.01)
        assert state.value == "completed"


@pytest.mark.parametrize("paused_startup", (True, False))
async def test_pending_probe_blocks_paid_http_while_cpu_and_metadata_progress(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, paused_startup: bool
) -> None:
    probe_entered, release = anyio.Event(), anyio.Event()
    paid: list[str] = []
    runtimes: list[LogicalRuntime] = []
    original_build = work_runtime.build_stateless_stage_registry
    original_reconcile = LogicalRuntime._reconcile

    async def observe(runtime: LogicalRuntime) -> None:
        if not runtimes or runtimes[-1] is not runtime:
            runtimes.append(runtime)
        await original_reconcile(runtime)

    async def probe() -> dict[str, JsonValue]:
        probe_entered.set()
        await release.wait()
        return {"reachable": True}

    async def provenance(_root: Path) -> CodeProvenance:
        return _provenance()

    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        async with database._connections.writer() as connection:
            _ = await connection.execute(
                "INSERT INTO network_connectivity(singleton,paused,next_probe_utc_ns,checked_at_utc_ns) VALUES(1,?,0,0)",
                (int(paused_startup),),
            )

        def initial(work: WorkDefinition, identifier: str, operation: str) -> StageDefinition:
            return StageDefinition(
                identifier=identifier,
                work_item_identifier=work.identifier,
                operation_identifier=operation,
                kind=_PHASE,
                payload=work.payload,
                resources=_RESOURCES[work.kind],
                network_activity=network_activity_definition(
                    identifier=identifier,
                    kind=("test", "http"),
                    operation_identifier=operation,
                    network_session_identifier=work.identifier,
                    network_path=("test", "offline"),
                )
                if work.kind == _KINDS["http"]
                else None,
            )

        async def phase(payload: _Payload, context: StageAttemptContext) -> CompletedWork:
            if payload.role == "http":
                charge = await database.charge_stage_request(
                    context,
                    request_identity=("test", "paid"),
                    maximum_attempts=1,
                    now_utc_ns=time_ns(),
                )
                assert charge is not None and charge.newly_charged
                paid.append(context.work_item_identifier)
            return CompletedWork(result={"state": "completed"})

        def build(
            *,
            facebook: work_runtime.FacebookStatelessStageDependencies,
            ebay: work_runtime.EbayItemWorkerDependencies,
        ) -> StageHandlerRegistry:
            registry = original_build(facebook=facebook, ebay=ebay)
            return StageHandlerRegistry(
                tuple(
                    replace(
                        adapter,
                        initial_stage=initial,
                        initial_resources=_RESOURCES[adapter.capability.kind],
                    )
                    if adapter.capability.kind in _RESOURCES
                    else adapter
                    for adapter in registry.adapters
                ),
                (*registry.handlers, TypedStageHandler(_PHASE, 1, _Payload, phase)),
            )

        monkeypatch.setattr(LogicalRuntime, "_reconcile", observe)
        monkeypatch.setattr(work_runtime, "collect_code_provenance_async", provenance)
        composition = work_runtime.RuntimeComposition(_directories(tmp_path), build, probe)
        await _enqueue(database, "http", "initial-http")
        try:
            async with work_runtime.managed_worker_pool(
                database, tmp_path, composition=composition
            ):
                if not paused_startup:
                    await _completed(database, "initial-http")
                    runtimes[-1].policy.request()
                with anyio.fail_after(5):
                    await probe_entered.wait()
                await _enqueue(database, "http", "blocked-http")
                await _enqueue(database, "cpu", "cpu")
                await _enqueue(database, "metadata", "metadata")
                await _completed(database, "cpu")
                await _completed(database, "metadata")
                assert paid == ([] if paused_startup else ["initial-http"])
                assert (await database.work("blocked-http"))["state"] in {"pending", "leased"}
                assert not runtimes[-1].policy.available
                release.set()
                await _completed(database, "initial-http")
                await _completed(database, "blocked-http")
                assert sorted(paid) == ["blocked-http", "initial-http"]
        finally:
            release.set()


async def test_cached_healthy_check_reopens_without_probe_or_outage_delay(tmp_path: Path) -> None:
    async def forbidden_probe() -> dict[str, JsonValue]:
        raise AssertionError("A cached healthy result triggered a network probe")

    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        checked_at = time_ns()
        async with database._connections.writer() as connection:
            _ = await connection.execute(
                "INSERT INTO network_connectivity(singleton,paused,next_probe_utc_ns,checked_at_utc_ns) VALUES(1,0,0,?)",
                (checked_at,),
            )
        policy = StagePolicy(
            ConnectivityMonitor(database, lambda: str(uuid4()), time_ns, probe=forbidden_probe)
        )
        async with anyio.create_task_group() as tasks:
            tasks.start_soon(policy.run)
            with anyio.fail_after(1):
                while not policy.available:
                    await anyio.sleep(0.001)
            generation = policy.request()
            assert not policy.available
            with anyio.fail_after(1):
                while policy.generation < generation:
                    await anyio.sleep(0.001)
            assert policy.available
            tasks.cancel_scope.cancel()
        async with database._connections.reader() as connection:
            assert await (
                await connection.execute(
                    "SELECT paused,checked_at_utc_ns FROM network_connectivity"
                )
            ).fetchone() == (0, checked_at)


async def test_old_check_result_cannot_reopen_a_newer_pending_failure_request() -> None:
    initial_entered, initial_release = anyio.Event(), anyio.Event()
    requested_entered, requested_release = anyio.Event(), anyio.Event()

    class Monitor:
        async def available(self, *, after_failure: bool = False) -> bool:
            (requested_entered if after_failure else initial_entered).set()
            await (requested_release if after_failure else initial_release).wait()
            return True

    policy = StagePolicy(cast("ConnectivityMonitor", cast(object, Monitor())))
    async with anyio.create_task_group() as tasks:
        try:
            tasks.start_soon(policy.run)
            with anyio.fail_after(1):
                await initial_entered.wait()
                generation = policy.request()
                initial_release.set()
                await requested_entered.wait()
            assert not policy.available and policy.generation < generation
            requested_release.set()
            with anyio.fail_after(1):
                while policy.generation < generation:
                    await anyio.sleep(0.001)
            assert policy.available
        finally:
            initial_release.set()
            requested_release.set()
            tasks.cancel_scope.cancel()


async def test_failure_during_requested_probe_requires_a_newer_check_generation() -> None:
    initialized = anyio.Event()
    first_entered, first_release = anyio.Event(), anyio.Event()
    second_entered, second_release = anyio.Event(), anyio.Event()
    probes = 0

    class Monitor:
        async def available(self, *, after_failure: bool = False) -> bool:
            nonlocal probes
            if not after_failure:
                initialized.set()
                return True
            probes += 1
            (first_entered if probes == 1 else second_entered).set()
            await (first_release if probes == 1 else second_release).wait()
            return True

    policy = StagePolicy(cast("ConnectivityMonitor", cast(object, Monitor())))
    async with anyio.create_task_group() as tasks:
        try:
            tasks.start_soon(policy.run)
            with anyio.fail_after(1):
                await initialized.wait()
                first = policy.request()
                await first_entered.wait()
                second = policy.request()
                assert second > first
                first_release.set()
                await second_entered.wait()
            assert policy.generation == first and not policy.available
            second_release.set()
            with anyio.fail_after(1):
                while policy.generation < second:
                    await anyio.sleep(0.001)
            assert policy.available and probes == 2
        finally:
            first_release.set()
            second_release.set()
            tasks.cancel_scope.cancel()


async def test_pending_review_polls_do_not_request_additional_probe_generations() -> None:
    probe_entered, release = anyio.Event(), anyio.Event()
    outcome = RetryWork(delay_ns=7, reason={"kind": "original_failure"}, result={"saved": True})
    stage = StageDefinition(
        identifier="review",
        work_item_identifier="work",
        operation_identifier="operation",
        kind=_REVIEW,
        payload={},
    )

    class DatabaseView:
        async def stage(self, identifier: str) -> StageDefinition:
            assert identifier == stage.identifier
            return stage

        async def work_progress(
            self, identifiers: tuple[str, ...]
        ) -> tuple[dict[str, JsonValue], ...]:
            assert identifiers == ("work",)
            return ({"result": outcome.result},)

        async def get_record(self, identifier: str) -> tuple[tuple[str, ...], int, JsonValue]:
            assert identifier == "retained-failure"
            return _RECORD, 1, outcome.model_dump(mode="json")

        async def work_kind(self, identifier: str) -> tuple[str, ...]:
            assert identifier == "work"
            return ("test",)

    class Monitor:
        database = DatabaseView()
        probes = 0

        async def available(self, *, after_failure: bool = False) -> bool:
            if after_failure:
                self.probes += 1
                probe_entered.set()
                await release.wait()
            return True

    monitor = Monitor()
    policy = StagePolicy(cast("ConnectivityMonitor", cast(object, monitor)))
    context = StageAttemptContext(
        work_item_identifier="work",
        lease_token="token",
        worker_identifier="worker",
        attempt=1,
        operation_identifier="operation",
        stage_identifier=stage.identifier,
        execution=1,
    )
    async with anyio.create_task_group() as tasks:
        try:
            tasks.start_soon(policy.run)
            with anyio.fail_after(1):
                while not policy.available:
                    await anyio.sleep(0.001)
            pending = await policy.review(
                _Review(
                    record_identifier="retained-failure", epoch="previous-worker", generation=0
                ),
                context,
            )
            assert isinstance(pending, WaitWork)
            payload = _Review.model_validate(pending.continuation.payload)
            with anyio.fail_after(1):
                await probe_entered.wait()
            for _ in range(20):
                pending = await policy.review(payload, context)
                assert isinstance(pending, WaitWork)
                payload = _Review.model_validate(pending.continuation.payload)
                assert policy.requested == payload.generation == 1
                assert not policy.available
            release.set()
            with anyio.fail_after(1):
                while not policy.available:
                    await anyio.sleep(0.001)
            assert monitor.probes == 1 and policy.generation == 1
            assert await policy.review(payload, context) == outcome
        finally:
            release.set()
            tasks.cancel_scope.cancel()
