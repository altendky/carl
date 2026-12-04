"""The production dispatcher feeds physical CPU work without finite CPU credits."""

# Replace provider handlers while retaining production composition and guards.
# pyright: reportPrivateUsage=false

import threading
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import replace
from pathlib import Path
from time import time_ns

import anyio
import pytest

from carl import work_runtime
from carl._tests.test_production_fairness import _context, _Harness
from carl._tests.test_production_stage_runtime import _directories, _terminal
from carl._tests.test_production_stage_runtime import anyio_backend as anyio_backend
from carl.core.ebay_items import COLLECT_EBAY_DESCRIPTION_WORK_KIND
from carl.core.facebook_images import COLLECT_IMAGE_WORK_KIND
from carl.core.models import StrictModel
from carl.core.resources import ResourceRequest
from carl.core.stages import StageAttemptContext, StageDefinition
from carl.core.work import WorkDefinition
from carl.core.worker import CompletedWork
from carl.io.local_resources import current_local_execution
from carl.io.logical_runtime import LogicalRuntime
from carl.io.resource_permits import (
    cpu_reservation,
    current_resource_manager,
    run_cpu,
    validate_cpu_reservation,
)
from carl.io.sqlite import Database
from carl.io.stage_workers import StageHandlerRegistry, TypedStageHandler
from carl.stateless_stages import build_stateless_stage_registry

pytestmark = pytest.mark.anyio
_PHASE = ("test", "production", "unmetered")


class _Payload(StrictModel):
    identifier: str
    resource: str


async def test_production_unmeters_physical_cpu_but_keeps_http_and_reports_no_cpu_cap(
    tmp_path: Path,
) -> None:
    physical_release, physical_full = threading.Event(), threading.Event()
    physical_lock = threading.Lock()
    physical_active = physical_peak = 0
    thread_identifiers: set[int] = set()
    http_release, http_started = anyio.Event(), anyio.Event()
    http_active = http_peak = http_calls = 0
    runtimes: list[LogicalRuntime] = []

    def physical() -> None:
        nonlocal physical_active, physical_peak
        with physical_lock:
            thread_identifiers.add(threading.get_ident())
            physical_active += 1
            physical_peak = max(physical_peak, physical_active)
            if physical_active == 6:
                physical_full.set()
        try:
            assert physical_release.wait(20)
        finally:
            with physical_lock:
                physical_active -= 1

    async def phase(payload: _Payload, context: StageAttemptContext) -> CompletedWork:
        nonlocal http_active, http_peak, http_calls
        assert payload.identifier == context.work_item_identifier
        allocation = current_local_execution()
        manager = current_resource_manager()
        assert allocation is not None and manager is not None
        assert allocation.unmetered_resources == frozenset({"cpu"})
        assert manager.capacities["cpu"] == 1
        if payload.resource == "cpu":
            # Native callers validate weights before opening physical work.
            # The local unmetered policy must override the legacy manager cap
            # and the phase's one-unit vector in both APIs.
            assert validate_cpu_reservation(8) is manager
            async with cpu_reservation(8):
                await run_cpu(physical)
        else:
            async with allocation.borrow("http"):
                http_active += 1
                http_calls += 1
                http_peak = max(http_peak, http_active)
                http_started.set()
                try:
                    await http_release.wait()
                finally:
                    http_active -= 1
        return CompletedWork(result={"finished": payload.identifier})

    def initial(work: WorkDefinition, identifier: str, operation: str) -> StageDefinition:
        resource = "http" if work.kind == COLLECT_EBAY_DESCRIPTION_WORK_KIND else "cpu"
        return StageDefinition(
            identifier=identifier,
            work_item_identifier=work.identifier,
            operation_identifier=operation,
            kind=_PHASE,
            payload=_Payload(identifier=work.identifier, resource=resource).model_dump(mode="json"),
            resources=(ResourceRequest(name=resource),),
        )

    def build(
        *,
        facebook: work_runtime.FacebookStatelessStageDependencies,
        ebay: work_runtime.EbayItemWorkerDependencies,
    ) -> StageHandlerRegistry:
        original = build_stateless_stage_registry(facebook=facebook, ebay=ebay)
        return StageHandlerRegistry(
            tuple(
                replace(
                    adapter,
                    initial_stage=initial,
                    initial_resources=(
                        ResourceRequest(
                            name="http"
                            if adapter.capability.kind == COLLECT_EBAY_DESCRIPTION_WORK_KIND
                            else "cpu"
                        ),
                    ),
                )
                if adapter.capability.kind
                in {COLLECT_IMAGE_WORK_KIND, COLLECT_EBAY_DESCRIPTION_WORK_KIND}
                else adapter
                for adapter in original.adapters
            ),
            (*original.handlers, TypedStageHandler(_PHASE, 1, _Payload, phase)),
        )

    harness = _Harness()

    @asynccontextmanager
    async def release_on_exit() -> AsyncIterator[None]:
        try:
            yield
        finally:
            # Unblock physical threads before the pool's cancellation waits
            # for their guarded cleanup, including when an assertion fails.
            physical_release.set()
            http_release.set()

    try:
        async with Database.managed(
            tmp_path / "carl.sqlite3",
            initialize=True,
            resource_capacities={"cpu": 1, "http": 1},
        ) as database:
            for index in range(6):
                _ = await harness.enqueue(database, f"cpu-{index}", _context("cpu", f"cpu-{index}"))
            for index in range(2):
                _ = await harness.enqueue(
                    database, f"http-{index}", _context("http", f"http-{index}"), resource="http"
                )
            async with (
                work_runtime.managed_worker_pool(
                    database,
                    tmp_path,
                    composition=work_runtime.RuntimeComposition(
                        directories=_directories(tmp_path),
                        stateless_registry_builder=build,
                        runtime_ready=runtimes.append,
                    ),
                ),
                release_on_exit(),
            ):
                with anyio.fail_after(10):
                    while not physical_full.is_set():
                        await anyio.sleep(0.01)
                    await http_started.wait()
                runtime = runtimes[0]
                assert runtime.scheduler.unmetered_resources == frozenset({"cpu"})
                assert "cpu" not in runtime.scheduler.capacities
                assert runtime.scheduler.capacities["http"] == 1
                assert runtime.scheduler.occupied == {"cpu": 6, "http": 1}
                assert runtime.scheduler.running_count == 7
                assert runtime.scheduler.maximum_running == 64
                assert runtime.scheduler.maximum_ready == 256
                assert http_calls == http_active == http_peak == 1
                assert physical_peak == len(thread_identifiers) == 6
                # Let the ordinary coalesced publisher capture active work.
                with anyio.fail_after(5):
                    while True:
                        activity = await database.scheduler_activity(now_utc_ns=time_ns())
                        http = next(
                            resource for resource in activity.resources if resource.name == "http"
                        )
                        if http.held_units == 1:
                            break
                        await anyio.sleep(0.02)
                assert not any(resource.name == "cpu" for resource in activity.resources)
                assert http.capacity == 1 and http.complete
                physical_release.set()
                http_release.set()
                for identifier in (
                    *(f"cpu-{index}" for index in range(6)),
                    *(f"http-{index}" for index in range(2)),
                ):
                    assert (await _terminal(database, identifier))["state"] == "completed"
                assert physical_active == 0
                assert http_calls == 2 and http_peak == 1
    finally:
        physical_release.set()
        http_release.set()
