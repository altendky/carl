"""Long-lived ownership of Carl's durable work queue."""

from __future__ import annotations

from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from pathlib import Path
from time import perf_counter_ns, time_ns
from typing import Protocol
from uuid import uuid4

import anyio

from carl.analysis_batch_workers import (
    AnalysisBatchWorkerDependencies,
    build_analysis_batch_worker_registry,
)
from carl.coordinator_stages import build_coordinator_stage_registry
from carl.core.components import Component, ComponentId
from carl.core.legacy_capacity import (
    FACEBOOK_ROUTE_CAPACITY_FAMILIES,
    is_legacy_facebook_route_capacity_constraint,
    static_capacity_constraints,
)
from carl.core.models import CodeProvenance, JsonValue
from carl.core.resources import ResourceRequest
from carl.core.stages import StageDefinition
from carl.dataset_setup_stages import (
    OWNED_STAGE_KIND,
    build_dataset_setup_logical_registry,
    dataset_setup_phase_available,
    finish_dataset_setup_logical,
)
from carl.ebay_analysis_stages import build_ebay_analysis_stage_registry
from carl.ebay_analysis_workers import build_ebay_analysis_worker_registry
from carl.ebay_item_workers import EbayItemWorkerDependencies, build_ebay_item_worker_registry
from carl.ebay_refresh_workers import (
    EbayRefreshWorkerDependencies,
    build_ebay_refresh_worker_registry,
)
from carl.ebay_session_stages import (
    EBAY_CAPTURE_STAGE_KIND,
    EBAY_PAGE_WORK_KINDS,
    EbaySessionStageDependencies,
)
from carl.ebay_workers import EbaySearchWorkerDependencies, build_ebay_worker_registry
from carl.facebook_analysis_stages import build_facebook_analysis_stage_registry
from carl.facebook_analysis_workers import (
    AnalysisWorkerDependencies,
    build_analysis_worker_registry,
)
from carl.facebook_listing_workers import (
    FacebookListingWorkerDependencies,
    build_facebook_listing_worker_registry,
)
from carl.facebook_refresh_workers import (
    RefreshWorkerDependencies,
    build_refresh_worker_registry,
)
from carl.facebook_routed_workers import build_routed_facebook_worker_registry
from carl.facebook_session_stages import FacebookSessionStageDependencies
from carl.facebook_stateless_stages import FacebookStatelessStageDependencies
from carl.io.claude import ClaudeCli
from carl.io.connectivity import ConnectivityMonitor
from carl.io.cpu_work_stages import build_cpu_work_stage_registry
from carl.io.dataset_setup import DatasetSetupEngine
from carl.io.decodo_pool import DecodoStacks
from carl.io.execution_owner import ExecutionOwnerLease
from carl.io.logical_phase import current_resident_identity
from carl.io.logical_residents import LogicalResidentPool
from carl.io.logical_runtime import LogicalRuntime
from carl.io.logical_scheduler import SESSION_POOL_RESOURCE, LogicalScheduler
from carl.io.marketplace_timing_retirement import retire_marketplace_timing
from carl.io.native_routing_pool import managed_local_persistent_resources
from carl.io.paths import CarlDirectories, user_directories
from carl.io.proton import SharedProtonWireproxyManager
from carl.io.provenance import collect_code_provenance_async, process_invocation
from carl.io.resource_permits import current_resource_manager
from carl.io.routing import ConfiguredTravelService
from carl.io.sqlite import Database
from carl.io.stage_policy import StagePolicy, invalid_initial_handler
from carl.io.stage_workers import StageHandlerRegistry
from carl.io.travel_data import TravelDataManager
from carl.io.worker import WorkHandlerRegistry
from carl.io.worker_errors import (
    WorkerFailureContext,
    report_worker_failure,
    unexpected_worker_failure,
)
from carl.pipeline_listing_workers import (
    PipelineListingWorkerDependencies,
    build_pipeline_listing_worker_registry,
)
from carl.pipeline_workers import PipelineWorkerDependencies, build_pipeline_worker_registry
from carl.review import ReviewApplication
from carl.session_stages import build_session_stage_registry
from carl.stateless_stages import build_stateless_stage_registry
from carl.travel_data_workers import build_travel_data_worker_registry
from carl.travel_maintenance_workers import build_travel_maintenance_worker_registry
from carl.travel_stages import TravelStageDependencies, build_travel_stage_registry
from carl.travel_workers import TravelWorkerDependencies, build_travel_worker_registry
from carl.workspace_route_backfill_workers import (
    WorkspaceRouteBackfillDependencies,
    build_workspace_route_backfill_worker_registry,
)


def _identifier() -> str:
    return str(uuid4())


@dataclass(frozen=True, slots=True)
class WorkRuntime:
    """Resources owned by one bounded worker-pool lifetime."""

    database: Database
    registry: WorkHandlerRegistry
    stages: StageHandlerRegistry


class StatelessRegistryBuilder(Protocol):
    def __call__(
        self, *, facebook: FacebookStatelessStageDependencies, ebay: EbayItemWorkerDependencies
    ) -> StageHandlerRegistry: ...


@dataclass(frozen=True, slots=True)
class RuntimeComposition:
    """Explicit dependency composition; ordinary worker defaults remain unchanged."""

    directories: CarlDirectories
    stateless_registry_builder: StatelessRegistryBuilder = build_stateless_stage_registry
    connectivity_probe: Callable[[], Awaitable[dict[str, JsonValue]]] | None = None
    scheduling_utc_now_ns: Callable[[], int] = time_ns
    coordinator_registry_builder: (
        Callable[[Database, WorkHandlerRegistry], StageHandlerRegistry] | None
    ) = None
    dispatch_gate: anyio.Event | None = None
    runtime_ready: Callable[[LogicalRuntime], None] | None = None


# Enough waiting to use every session a site allows. The rest stay with the scheduler, which
# can reorder them, and so cannot crowd out other work.
_MAXIMUM_POOLED_STAGES = 16


async def prepare_worker_constraints(database: Database, repository_root: Path) -> None:
    """Upgrade immutable limits before workers can claim previously queued work."""

    retired_definitions = static_capacity_constraints()
    operation_identifier = _identifier()
    started = perf_counter_ns()
    provenance = await collect_code_provenance_async(repository_root)
    # Complete the policy's audit even when shutdown arrives during its upgrade.
    with anyio.CancelScope(shield=True):
        await database.begin_operation(
            operation_id=operation_identifier,
            component=Component(
                identifier=ComponentId(("carl", "work", "prepare_constraints")),
                output_schema_version=1,
                implementation=prepare_worker_constraints,
            ),
            provenance=provenance,
            invocation=process_invocation(),
            configuration={
                "retired_definitions": [
                    constraint.model_dump(mode="json") for constraint in retired_definitions
                ],
            },
            started_at_utc=datetime.now(UTC).isoformat(),
        )
        try:
            await database.supersede_constraints(
                retired_identifiers=(),
                replacements=(),
                operation_identifier=operation_identifier,
                at_utc_ns=time_ns(),
                reason=(
                    "Retire built-in static capacity caps superseded by staged host resource "
                    "budgets"
                ),
                retired_definitions=retired_definitions,
            )
            await database.complete_operation(
                operation_id=operation_identifier,
                records=(),
                artifacts=(),
                outputs=(),
                result={"state": "prepared"},
                ended_at_utc=datetime.now(UTC).isoformat(),
                duration_ns=perf_counter_ns() - started,
            )
        except BaseException as error:
            await database.fail_operation(
                operation_id=operation_identifier,
                error={"kind": "constraint_policy_failure", "type": type(error).__name__},
                result={"state": "failed"},
                ended_at_utc=datetime.now(UTC).isoformat(),
                duration_ns=perf_counter_ns() - started,
            )
            raise

    await _retire_facebook_route_capacity(database, provenance)
    await retire_marketplace_timing(
        database,
        provenance=provenance,
        invocation=process_invocation(),
        new_identifier=_identifier,
        now_utc_ns=time_ns(),
    )


async def _retire_facebook_route_capacity(database: Database, provenance: CodeProvenance) -> None:
    """Retire verified route caps in short audited batches before dispatch starts."""
    high_waters: list[tuple[tuple[str, ...], str | None]] = []
    for family in FACEBOOK_ROUTE_CAPACITY_FAMILIES:
        high_waters.append((family, await database.facebook_route_capacity_high_water(family)))
    for family, through in high_waters:
        if through is None:
            continue
        after: str | None = None
        while True:
            page = await database.facebook_route_capacity_constraint_page(
                family=family, through=through, after=after
            )
            if not page:
                break
            candidates = tuple(
                constraint
                for _, constraint, retired in page
                if not retired and is_legacy_facebook_route_capacity_constraint(constraint)
            )
            if candidates:
                operation_identifier = _identifier()
                started = perf_counter_ns()
                # Finish this bounded page's audit on cancellation. Between
                # pages shutdown can interrupt, and a later startup can replay.
                with anyio.CancelScope(shield=True):
                    await database.begin_operation(
                        operation_id=operation_identifier,
                        component=Component(
                            identifier=ComponentId(("carl", "work", "retire_route_capacity")),
                            output_schema_version=1,
                            implementation=_retire_facebook_route_capacity,
                        ),
                        provenance=provenance,
                        invocation=process_invocation(),
                        configuration={
                            "family": list(family),
                            "after": after,
                            "through": through,
                            "page_limit": 128,
                            "retired_definitions": [
                                constraint.model_dump(mode="json") for constraint in candidates
                            ],
                        },
                        started_at_utc=datetime.now(UTC).isoformat(),
                    )
                    try:
                        await database.supersede_constraints(
                            retired_identifiers=(),
                            replacements=(),
                            retired_definitions=candidates,
                            operation_identifier=operation_identifier,
                            at_utc_ns=time_ns(),
                            reason="Retire legacy Facebook route capacity in favor of staged resource budgets",
                        )
                        await database.complete_operation(
                            operation_id=operation_identifier,
                            records=(),
                            artifacts=(),
                            outputs=(),
                            result={
                                "state": "prepared",
                                "scanned": len(page),
                                "retired_candidates": len(candidates),
                            },
                            ended_at_utc=datetime.now(UTC).isoformat(),
                            duration_ns=perf_counter_ns() - started,
                        )
                    except BaseException as error:
                        await database.fail_operation(
                            operation_id=operation_identifier,
                            error={
                                "kind": "constraint_policy_failure",
                                "type": type(error).__name__,
                            },
                            result={"state": "failed"},
                            ended_at_utc=datetime.now(UTC).isoformat(),
                            duration_ns=perf_counter_ns() - started,
                        )
                        raise
            after = page[-1][0]
            await anyio.lowlevel.checkpoint()


@asynccontextmanager
async def managed_worker_pool(
    database: Database,
    repository_root: Path,
    *,
    eligible_identifiers: tuple[str, ...] | None = None,
    claude: ClaudeCli | None = None,
    composition: RuntimeComposition | None = None,
) -> AsyncGenerator[WorkRuntime]:
    """Own scheduling once per database, with concurrent in-memory phases."""

    manager = current_resource_manager()
    if manager is None or manager.database is not database:
        raise RuntimeError("An execution pool requires its managed database resources")
    failure_context = WorkerFailureContext()
    directories = user_directories() if composition is None else composition.directories
    try:
        with manager.acquire_active_pool() as owner:
            async with _managed_owned_worker_pool(
                database,
                repository_root,
                owner_identity=owner,
                eligible_identifiers=eligible_identifiers,
                claude=claude,
                composition=composition,
                failure_context=failure_context,
            ) as runtime:
                yield runtime
    except BaseException as error:
        if unexpected_worker_failure(error):
            # Fatal dispatch or cleanup may arrive inside a cancelled nursery.
            # Diagnostic failures must never replace the worker's original error.
            with anyio.CancelScope(shield=True), suppress(Exception):
                await report_worker_failure(
                    error,
                    log_path=directories.worker_error_log_file,
                    database_path=database.path,
                    worker_identifier=failure_context.worker_identifier,
                )
        raise


@asynccontextmanager
async def _managed_owned_worker_pool(
    database: Database,
    repository_root: Path,
    *,
    owner_identity: ExecutionOwnerLease,
    eligible_identifiers: tuple[str, ...] | None,
    claude: ClaudeCli | None,
    composition: RuntimeComposition | None,
    failure_context: WorkerFailureContext,
) -> AsyncGenerator[WorkRuntime]:

    directories = user_directories() if composition is None else composition.directories
    scheduling_now = time_ns if composition is None else composition.scheduling_utc_now_ns

    await prepare_worker_constraints(database, repository_root)
    _ = await database.reconcile_terminal_network_activities(recorded_at_utc_ns=time_ns())
    claude = ClaudeCli() if claude is None else claude
    analysis_registry = build_analysis_worker_registry(
        AnalysisWorkerDependencies(
            database=database,
            claude=claude,
            new_identifier=_identifier,
        )
    )
    refresh_registry = build_refresh_worker_registry(
        RefreshWorkerDependencies(
            database=database,
            new_identifier=_identifier,
            code_provenance=lambda: collect_code_provenance_async(repository_root),
        )
    )
    ebay_analysis_registry = build_ebay_analysis_worker_registry(
        AnalysisWorkerDependencies(database=database, claude=claude, new_identifier=_identifier)
    )
    ebay_refresh_registry = build_ebay_refresh_worker_registry(
        EbayRefreshWorkerDependencies(database=database, new_identifier=_identifier)
    )
    facebook_listing_registry = build_facebook_listing_worker_registry(
        FacebookListingWorkerDependencies(database=database, new_identifier=_identifier)
    )
    proton_manager = SharedProtonWireproxyManager()
    facebook_registry = build_routed_facebook_worker_registry(
        database=database,
        directories=directories,
        new_identifier=_identifier,
        proton_manager=proton_manager,
    )
    ebay_registry = build_ebay_worker_registry(
        EbaySearchWorkerDependencies(
            database=database,
            directories=directories,
            new_identifier=_identifier,
        )
    )
    analysis_batch_registry = build_analysis_batch_worker_registry(
        AnalysisBatchWorkerDependencies(
            database=database,
            application=ReviewApplication(
                database=database,
                repository_root=repository_root,
                claude=claude,
            ),
        )
    )
    pipeline_registry = build_pipeline_worker_registry(
        PipelineWorkerDependencies(database=database)
    )
    pipeline_listing_registry = build_pipeline_listing_worker_registry(
        PipelineListingWorkerDependencies(
            database=database,
            application=ReviewApplication(
                database=database,
                repository_root=repository_root,
                claude=claude,
            ),
        )
    )
    ebay_item_registry = build_ebay_item_worker_registry(
        EbayItemWorkerDependencies(
            database=database,
            directories=directories,
            new_identifier=_identifier,
            proton_manager=proton_manager,
        )
    )
    travel_registry = build_travel_worker_registry(
        TravelWorkerDependencies(
            service=ConfiguredTravelService(directories=directories),
            new_identifier=_identifier,
        )
    )
    maintenance = build_travel_maintenance_worker_registry(TravelDataManager(directories))
    route_backfill_registry = build_workspace_route_backfill_worker_registry(
        WorkspaceRouteBackfillDependencies(
            application=ReviewApplication(
                database=database,
                repository_root=repository_root,
                claude=claude,
                travel_service=ConfiguredTravelService(directories=directories),
            )
        )
    )
    registry = WorkHandlerRegistry(
        handlers=(
            *analysis_registry.handlers,
            *refresh_registry.handlers,
            *facebook_registry.handlers,
            *ebay_registry.handlers,
            *ebay_item_registry.handlers,
            *analysis_batch_registry.handlers,
            *ebay_analysis_registry.handlers,
            *ebay_refresh_registry.handlers,
            *facebook_listing_registry.handlers,
            *pipeline_registry.handlers,
            *pipeline_listing_registry.handlers,
            *travel_registry.handlers,
            *build_travel_data_worker_registry(TravelDataManager(directories)).handlers,
            *maintenance.handlers,
            *route_backfill_registry.handlers,
        )
    )
    manager = current_resource_manager()
    assert manager is not None
    scheduler = LogicalScheduler(
        {**manager.capacities, SESSION_POOL_RESOURCE: _MAXIMUM_POOLED_STAGES},
        unmetered_resources=frozenset({"cpu"}),
        utc_now_ns=scheduling_now,
    )
    provenance = await collect_code_provenance_async(repository_root)
    invocation = process_invocation()
    residents = LogicalResidentPool(scheduler, current_resident_identity, utc_now_ns=scheduling_now)
    engine = DatasetSetupEngine(directories, manager=TravelDataManager(directories))
    monitor = (
        ConnectivityMonitor(database, _identifier, scheduling_now)
        if composition is None or composition.connectivity_probe is None
        else ConnectivityMonitor(
            database, _identifier, scheduling_now, probe=composition.connectivity_probe
        )
    )
    policy = StagePolicy(monitor)
    stacks = DecodoStacks(directories)
    session_registry = build_session_stage_registry(
        facebook=FacebookSessionStageDependencies(
            database, directories, _identifier, proton_manager, residents
        ),
        ebay=EbaySessionStageDependencies(
            database, directories, _identifier, proton_manager, stacks
        ),
    )
    stage_registries = (
        (
            build_stateless_stage_registry
            if composition is None
            else composition.stateless_registry_builder
        )(
            facebook=FacebookStatelessStageDependencies(
                database, directories, _identifier, proton_manager, utc_now_ns=scheduling_now
            ),
            ebay=EbayItemWorkerDependencies(
                database, directories, _identifier, proton_manager=proton_manager
            ),
        ),
        session_registry,
        build_facebook_analysis_stage_registry(
            AnalysisWorkerDependencies(database, claude, _identifier)
        ),
        build_ebay_analysis_stage_registry(
            AnalysisWorkerDependencies(database, claude, _identifier)
        ),
        (
            composition.coordinator_registry_builder(database, registry)
            if composition is not None and composition.coordinator_registry_builder is not None
            else build_coordinator_stage_registry(database, registry)
            if composition is None
            else build_coordinator_stage_registry(database, registry, utc_now_ns=scheduling_now)
        ),
        build_travel_stage_registry(
            TravelStageDependencies(
                database, ConfiguredTravelService(directories=directories), _identifier
            )
        ),
        build_dataset_setup_logical_registry(database, engine),
        build_cpu_work_stage_registry(
            database,
            WorkHandlerRegistry(
                handlers=(*maintenance.handlers, *route_backfill_registry.handlers)
            ),
        ),
    )
    stages = StageHandlerRegistry(
        adapters=tuple(
            replace(adapter, initial_resources=(ResourceRequest(name="cpu"),))
            if adapter.initial_resources is None
            else adapter
            for stage_registry in stage_registries
            for adapter in stage_registry.adapters
        ),
        handlers=(
            *(
                handler
                for stage_registry in stage_registries
                for handler in stage_registry.handlers
            ),
            policy.handler(),
            invalid_initial_handler(),
        ),
    )
    # Internal session lanes have stage-only handlers. Every legacy capability
    # still requires a stage adapter, while lanes never use a legacy worker.
    if not {
        (capability.kind, capability.payload_schema_version) for capability in registry.capabilities
    } <= {
        (adapter.capability.kind, adapter.capability.payload_schema_version)
        for adapter in stages.adapters
    }:
        raise ValueError("The stage runtime must cover every supported work capability")
    # Durable request ownership provides indexed group heads for fair intake.
    # Resource admission and service turns remain local to this coordinator.
    await database.enable_fair_scheduling(
        manager.scope,
        scheduling_now(),
        initial_resources=tuple(
            (adapter.capability, adapter.initial_resources or ()) for adapter in stages.adapters
        ),
        resident_capabilities=tuple(
            adapter.capability
            for adapter in session_registry.adapters
            if adapter.capability.kind not in EBAY_PAGE_WORK_KINDS
        ),
        resident_state_bytes=residents.state_bytes,
    )

    async def finish_dataset(work_identifier: str, operation_identifier: str, state: str) -> None:
        await finish_dataset_setup_logical(
            database,
            engine,
            work_identifier,
            operation_identifier,
            "completed"
            if state == "completed"
            else "cancelled"
            if state == "cancelled"
            else "failed",
        )

    availability: dict[str, tuple[int, bool]] = {}

    def phase_available(definition: StageDefinition) -> bool:
        if definition.kind != OWNED_STAGE_KIND:
            return True
        now = scheduling_now()
        previous = availability.get(definition.identifier)
        if previous is not None and 0 <= now - previous[0] < 250_000_000:
            return previous[1]
        available = dataset_setup_phase_available(engine, definition)
        availability.clear()
        availability[definition.identifier] = now, available
        return available

    logical = LogicalRuntime(
        database,
        stages,
        scheduler,
        residents,
        owner_identity,
        provenance,
        invocation,
        policy,
        durable_phase=lambda definition: definition.kind[:3] == ("carl", "travel_data", "setup"),
        eligible_identifiers=eligible_identifiers,
        utc_now_ns=scheduling_now,
        dataset_terminal=finish_dataset,
        phase_available=phase_available,
        pooled_stage_kinds=frozenset({EBAY_CAPTURE_STAGE_KIND}),
    )
    failure_context.worker_identifier = logical.owner_identifier
    if composition is not None and composition.runtime_ready is not None:
        composition.runtime_ready(logical)
    async with (
        managed_local_persistent_resources(manager, scheduler),
        proton_manager,
        stacks.managed(),
        anyio.create_task_group() as provider_tasks,
    ):
        proton_manager.watcher_task_group = provider_tasks
        try:
            async with (
                residents.managed(),
                scheduler.managed(),
                anyio.create_task_group() as task_group,
            ):

                async def dispatch() -> None:
                    if composition is not None and composition.dispatch_gate is not None:
                        await composition.dispatch_gate.wait()
                    await logical.run()

                # Pool tasks own independent admission, even if a caller opens
                # this scope while holding an unrelated resource reservation.
                _ = task_group.start_soon(manager._run_background, policy.run, ())  # pyright: ignore[reportPrivateUsage]
                _ = task_group.start_soon(manager._run_background, dispatch, ())  # pyright: ignore[reportPrivateUsage]
                try:
                    yield WorkRuntime(database=database, registry=registry, stages=stages)
                finally:
                    task_group.cancel_scope.cancel()
        finally:
            try:
                with anyio.CancelScope(shield=True):
                    await logical.aclose()
            finally:
                provider_tasks.cancel_scope.cancel()


@asynccontextmanager
async def managed_work_runtime(
    database_path: Path,
    repository_root: Path,
) -> AsyncGenerator[WorkRuntime]:
    """Own a database and worker pool independently of an MCP client."""

    async with (
        Database.managed(database_path) as database,
        managed_worker_pool(database, repository_root) as runtime,
    ):
        yield runtime


async def work_forever(database_path: Path, repository_root: Path) -> None:
    """Process durable work until the foreground process is interrupted."""

    async with managed_work_runtime(database_path, repository_root):
        await anyio.sleep_forever()
