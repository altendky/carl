"""Coalesced advisory observations of the in-memory execution owner."""

from __future__ import annotations

import hashlib
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Protocol, cast

import anyio
from pydantic import Field

from carl.core.activity import ActivitySnapshot
from carl.core.models import StrictModel
from carl.core.scheduler_activity import (
    SchedulerActivity,
    SchedulerCoverage,
    SchedulerResourceActivity,
    SchedulerResourceName,
    SchedulerResourceRequirement,
    SchedulerStageCounts,
    SchedulerWorkCounts,
    SchedulerWorkStatus,
)
from carl.core.stages import StageDefinition, WaitWork
from carl.core.work import WorkState
from carl.io.execution_owner import execution_owner_active
from carl.io.scheduler_activity import RESOURCE_NAMES

if TYPE_CHECKING:
    from apsw import AsyncConnection

    from carl.io.db import DatabaseConnections
    from carl.io.logical_scheduler import LogicalScheduler

_INTERVAL_NS = 1_000_000_000
_STALE_NS = 5_000_000_000


class _Runner(Protocol):
    @property
    def definition(self) -> StageDefinition: ...

    @property
    def pending_wait(self) -> WaitWork | None: ...


class _Entry(Protocol):
    @property
    def runner(self) -> _Runner: ...


class _Policy(Protocol):
    @property
    def available(self) -> bool: ...


class RuntimeObservation(Protocol):
    @property
    def scheduler(self) -> LogicalScheduler: ...

    @property
    def entries(self) -> Mapping[str, _Entry]: ...

    @property
    def policy(self) -> _Policy: ...

    @property
    def owner_identifier(self) -> str: ...

    @property
    def owner_epoch(self) -> int: ...

    @property
    def completed_phases(self) -> int: ...

    @property
    def utc_now_ns(self) -> Callable[[], int]: ...


class _Snapshot(StrictModel):
    capacities: dict[str, int]
    occupied: dict[str, int]
    pending: int = Field(ge=0)
    running: int = Field(ge=0)
    samples: tuple[SchedulerWorkStatus, ...] = Field(max_length=8)
    completed_phases: int = Field(ge=0)


@dataclass
class LogicalStatusPublisher:
    connections: DatabaseConnections
    last_at_utc_ns: int | None = None

    async def capture(self, runtime: RuntimeObservation) -> None:
        """At most one bounded status transaction a second, independent of phase count."""
        now = runtime.utc_now_ns()
        if self.last_at_utc_ns is not None and now - self.last_at_utc_ns < _INTERVAL_NS:
            return
        scheduler = runtime.scheduler
        running = scheduler.running_tasks
        samples: list[SchedulerWorkStatus] = []
        for active, task in (
            *((True, task) for task in running),
            *((False, task) for task in scheduler.ready_tasks),
        ):
            entry = runtime.entries.get(task.identifier)
            if entry is None:
                continue
            definition = entry.runner.definition
            wait = entry.runner.pending_wait
            names = {resource.name for resource in definition.resources}
            family = (
                "http"
                if "http" in names
                else "analysis"
                if "analysis" in names
                else "dataset"
                if "travel_data" in definition.kind
                else "travel"
                if "travel" in definition.kind
                else "cpu"
                if "cpu" in names
                else "coordinator"
            )
            blockers = (
                ("running",)
                if active
                else ("time",)
                if definition.not_before_utc_ns > now
                else ("dependency",)
                if wait is not None and wait.progress_wait is not None
                else ("connectivity",)
                if not runtime.policy.available and "http" in names
                else ("resident_ownership",)
                if task.blocked
                else ("resource",)
            )
            samples.append(
                SchedulerWorkStatus(
                    work_handle="w:" + hashlib.sha256(task.identifier.encode()).hexdigest()[:24],
                    work_identifier=task.identifier[:128],
                    stage_identifier=definition.identifier[:128],
                    stage_handle="s:"
                    + hashlib.sha256(definition.identifier.encode()).hexdigest()[:24],
                    logical_state=WorkState.LEASED,
                    stage_state="running" if active else "pending",
                    phase_family=family,
                    resources=tuple(
                        SchedulerResourceRequirement(
                            name=cast("SchedulerResourceName", resource.name), units=resource.units
                        )
                        for resource in definition.resources
                        if resource.name in RESOURCE_NAMES
                    ),
                    recorded_wait_kind=None if wait is None else wait.wait_kind,
                    observed_blockers=blockers,
                    observed_at_utc_ns=now,
                    phase_ready_age_ns=max(0, now - task.ready_since_utc_ns),
                    checks_complete=False,
                )
            )
            if len(samples) == 8:
                break
        value = _Snapshot(
            capacities=scheduler.capacities,
            occupied=scheduler.occupied,
            pending=scheduler.pending_count,
            running=scheduler.running_count,
            samples=tuple(samples),
            completed_phases=runtime.completed_phases,
        ).model_dump_json()
        async with self.connections.writer() as connection:
            _ = await connection.execute(
                """INSERT INTO logical_runtime_status VALUES(1,?,?,?,?)
                   ON CONFLICT(singleton) DO UPDATE SET
                     owner_identifier=excluded.owner_identifier,owner_epoch=excluded.owner_epoch,
                     captured_at_utc_ns=excluded.captured_at_utc_ns,snapshot_json=excluded.snapshot_json
                   WHERE EXISTS(SELECT 1 FROM execution_coordinator
                     WHERE owner_identifier=excluded.owner_identifier AND owner_epoch=excluded.owner_epoch)""",
                (runtime.owner_identifier, runtime.owner_epoch, now, value),
            )
        self.last_at_utc_ns = now


async def project(
    connection: AsyncConnection,
    snapshot: SchedulerActivity,
    *,
    now_utc_ns: int,
    maximum_samples: int = 8,
) -> SchedulerActivity:
    """Merge observations into public status; this data grants no execution authority."""
    row = await (
        await connection.execute(
            """SELECT s.captured_at_utc_ns,s.snapshot_json FROM logical_runtime_status s
           JOIN execution_coordinator c USING(owner_identifier,owner_epoch) WHERE s.singleton=1"""
        )
    ).fetchone()
    if row is None:
        return snapshot
    captured = cast(int, row[0])
    value = _Snapshot.model_validate_json(cast(str, row[1]))
    fresh = 0 <= now_utc_ns - captured <= _STALE_NS
    # The main work row deliberately stays pending under a logical owner.
    # Correct the trigger-maintained legacy gauges with one small active index.
    counts = await (
        await connection.execute(
            "SELECT count(*),coalesce(sum(cancel_requested),0) FROM logical_executions WHERE state='active'"
        )
    ).fetchone()
    assert counts is not None
    active, cancelling = cast(int, counts[0]), cast(int, counts[1])
    previous = snapshot.work_counts
    work_counts = SchedulerWorkCounts(
        pending=max(0, previous.pending - active),
        leased=previous.leased + active - cancelling,
        cancelling=previous.cancelling + cancelling,
        completed=previous.completed,
        terminal_failure=previous.terminal_failure,
        cancelled=previous.cancelled,
        complete=previous.complete,
    )
    return snapshot.model_copy(
        update={
            "scope_configured": True,
            "resources": tuple(
                SchedulerResourceActivity(
                    name=cast("SchedulerResourceName", name),
                    capacity=value.capacities.get(name),
                    held_units=value.occupied.get(name, 0),
                    complete=fresh,
                )
                for name in RESOURCE_NAMES
                if name in value.capacities
            ),
            "work_counts": work_counts,
            "stage_counts": SchedulerStageCounts(
                pending=max(0, active - value.running),
                running=value.running,
                progress_waiting=max(0, active - value.pending - value.running),
                complete=fresh,
            ),
            "samples": value.samples[:maximum_samples] if fresh else (),
            "coverage": SchedulerCoverage(
                method="current_metadata" if fresh else "unavailable",
                examined_rows=min(len(value.samples), maximum_samples),
                row_limit=maximum_samples,
                truncated=active > min(len(value.samples), maximum_samples),
                instrumented_since_utc_ns=captured,
            ),
        }
    )


async def annotate_execution_owner(
    snapshot: ActivitySnapshot,
    database_path: Path,
    *,
    has_active_logical_executions: bool,
) -> ActivitySnapshot:
    """Report physical exclusion separately from retained logical ownership.

    Observation never expires an attempt or grants execution authority. A child
    can keep the owner lock after its coordinator dies; only a replacement
    worker that acquires the lock may adopt the durable checkpoints.
    """

    try:
        active = await anyio.to_thread.run_sync(execution_owner_active, database_path)
    except OSError as error:
        active = None
        hint = (
            f"Execution ownership could not be checked ({type(error).__name__}); "
            "worker availability is unknown. Retained work has not been reclaimed."
        )
    else:
        if active is False and has_active_logical_executions:
            hint = (
                "No execution owner is running. Retained logical ownership has no time expiry; "
                "start `carl monitor --work` or `carl work` with this database to resume its "
                "checkpoints under a new owner. MCP and monitors without work do not execute "
                "or reclaim jobs."
            )
        elif active is False and any(
            item.pending or item.leased or item.cancelling for item in snapshot.work_kinds
        ):
            hint = (
                "No execution owner is running. Start `carl monitor --work` or `carl work` "
                "with this database to process queued jobs."
            )
        elif (
            active
            and snapshot.scheduler is not None
            and (snapshot.scheduler.coverage.method == "unavailable")
        ):
            hint = (
                "The execution owner lock is held, but scheduler observations are unavailable. "
                "A worker or surviving physical child may hold the lock; process absence alone "
                "does not permit takeover."
            )
        else:
            hint = None
    scheduler = snapshot.scheduler
    if scheduler is not None and active is not True:
        scheduler = scheduler.model_copy(
            update={
                "resources": tuple(
                    resource.model_copy(update={"complete": False})
                    for resource in scheduler.resources
                ),
                "stage_counts": scheduler.stage_counts.model_copy(update={"complete": False}),
                "samples": (),
                "coverage": scheduler.coverage.model_copy(update={"method": "unavailable"}),
            }
        )
    return snapshot.model_copy(
        update={
            "execution_owner_active": active,
            "execution_recovery_required": active is False and has_active_logical_executions,
            "execution_status_hint": hint,
            "scheduler": scheduler,
        }
    )


async def project_work(
    connection: AsyncConnection,
    snapshot: SchedulerWorkStatus,
    *,
    work_identifier: str,
    now_utc_ns: int,
) -> SchedulerWorkStatus:
    """Never present retired phase leases as current logical execution detail."""
    active = await (
        await connection.execute(
            "SELECT cancel_requested FROM logical_executions WHERE work_item_id=? AND state='active'",
            (work_identifier,),
        )
    ).fetchone()
    if active is None:
        return snapshot
    state = WorkState.CANCELLING if active[0] else WorkState.LEASED
    row = await (
        await connection.execute(
            """SELECT s.captured_at_utc_ns,s.snapshot_json FROM logical_runtime_status s
               JOIN execution_coordinator c USING(owner_identifier,owner_epoch) WHERE s.singleton=1"""
        )
    ).fetchone()
    if row is not None:
        captured = cast(int, row[0])
        if 0 <= now_utc_ns - captured <= _STALE_NS:
            value = _Snapshot.model_validate_json(cast(str, row[1]))
            for sample in value.samples:
                if sample.work_identifier == work_identifier:
                    return sample.model_copy(update={"logical_state": state})
    return SchedulerWorkStatus(
        work_handle=snapshot.work_handle,
        work_identifier=snapshot.work_identifier,
        logical_state=state,
        stage_state="none",
        observed_blockers=("unknown",),
        observed_at_utc_ns=now_utc_ns,
        checks_complete=False,
    )
