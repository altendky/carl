"""Bind existing functional handlers to explicit logical ownership and request charges."""

from __future__ import annotations

from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from time import time_ns
from typing import TYPE_CHECKING, Literal, Protocol
from uuid import uuid4

from carl.core.executions import (
    ExecutionFenceError,
    LogicalExecution,
    LogicalExecutionSnapshot,
    LogicalNetworkAdmission,
    RequestAuthorization,
    RequestBudgetExceeded,
)
from carl.core.json import decode_json, encode_json
from carl.core.models import JsonValue
from carl.core.stages import StageAttemptContext, StageDefinition, StageRequestCharge

if TYPE_CHECKING:
    from carl.io.db import DatabaseConnections
    from carl.io.logical_execution_storage import LogicalExecutionStorage


class PhaseRunner(Protocol):
    execution: LogicalExecution
    storage: LogicalExecutionStorage
    progress_result: JsonValue
    progress_initialized: bool


@dataclass(slots=True)
class LogicalPhase:
    runner: PhaseRunner
    definition: StageDefinition
    resumed_request: dict[str, JsonValue] | None = None
    initial_revision: int = field(init=False)
    charged: dict[str, int] = field(default_factory=dict)

    def __post_init__(self) -> None:
        self.initial_revision = self.runner.execution.revision

    async def charge(
        self,
        context: StageAttemptContext,
        *,
        request_identity: tuple[str, ...],
        maximum_attempts: int,
        now_utc_ns: int,
        dispatch_resource: Literal["http", "analysis"],
    ) -> StageRequestCharge | None:
        execution = self.runner.execution
        if (
            context.work_item_identifier,
            context.operation_identifier,
            context.lease_token,
            context.worker_identifier,
            context.attempt,
            context.stage_identifier,
            context.resident_session_identifier,
        ) != (
            execution.work_item_identifier,
            execution.operation_identifier,
            execution.token,
            execution.owner_identifier,
            execution.attempt,
            self.definition.identifier,
            self.definition.resident_session_identifier,
        ):
            raise ExecutionFenceError("Request authorization does not own this logical phase")
        if not any(request.name == dispatch_resource for request in self.definition.resources):
            raise ValueError("Request authorization requires its physical resource reservation")
        if dispatch_resource == "http":
            admission = context.network_admission
            if (
                not isinstance(admission, LogicalNetworkAdmission)
                or admission.token != execution.token
                or admission.owner_epoch != execution.owner_epoch
            ):
                raise ExecutionFenceError("HTTP authorization requires its logical admission")
        elif context.network_admission is not None:
            raise ValueError("Analysis authorization must be offline")
        budget = encode_json([execution.operation_identifier, list(request_identity)])
        if budget in self.charged:
            return StageRequestCharge(ordinal=self.charged[budget], newly_charged=False)
        request = encode_json(
            [
                execution.operation_identifier,
                self.definition.identifier,
                self.initial_revision,
                budget,
            ]
        )
        retained = self.resumed_request
        if retained is not None and retained.get("budget") == budget:
            old_request = retained.get("request")
            if not isinstance(old_request, str) or retained.get("maximum") != maximum_attempts:
                raise ValueError("A recovered request cannot change its authorization policy")
            request = old_request
        descriptor: JsonValue = {
            "stage": self.definition.model_dump(mode="json"),
            "logical_request": {
                "request": request,
                "budget": budget,
                "maximum": maximum_attempts,
            },
        }
        try:
            authorization = await self.runner.storage.authorize_request(
                execution,
                command_identifier=str(uuid4()),
                request_identifier=request,
                budget_identifier=budget,
                maximum_attempts=maximum_attempts,
                resume_descriptor=descriptor,
                now_utc_ns=now_utc_ns,
            )
        except RequestBudgetExceeded:
            return None
        self.runner.execution = authorization.execution
        self.charged[budget] = authorization.ordinal
        return StageRequestCharge(
            ordinal=authorization.ordinal, newly_charged=authorization.newly_authorized
        )


_CURRENT: ContextVar[LogicalPhase | None] = ContextVar("carl_logical_phase", default=None)


def current_logical_phase() -> LogicalPhase | None:
    return _CURRENT.get()


def logical_work_result(
    connections: DatabaseConnections, work_item_identifier: str, retained_json: str | None
) -> JsonValue:
    """Overlay this phase's own progress, seeding unknown state from its existing read."""

    phase = _CURRENT.get()
    if (
        phase is None
        or phase.runner.storage.connections is not connections
        or phase.runner.execution.work_item_identifier != work_item_identifier
    ):
        return None if retained_json is None else decode_json(retained_json)
    if not phase.runner.progress_initialized:
        phase.runner.progress_result = None if retained_json is None else decode_json(retained_json)
        phase.runner.progress_initialized = True
    return phase.runner.progress_result


def current_resident_identity() -> tuple[str, str, str] | None:
    phase = _CURRENT.get()
    if phase is None or phase.definition.resident_session_identifier is None:
        return None
    return (
        phase.runner.execution.work_item_identifier,
        phase.runner.execution.operation_identifier,
        phase.definition.resident_session_identifier,
    )


@dataclass(slots=True)
class LogicalPhaseHooks:
    snapshot: LogicalExecutionSnapshot | None = None
    utc_now_ns: Callable[[], int] = time_ns
    outage_attempts: tuple[int, ...] = ()
    retry_budget_start_attempt: int = 0
    _first: bool = True

    @asynccontextmanager
    async def scope(self, runner: PhaseRunner, definition: StageDefinition) -> AsyncIterator[None]:
        if _CURRENT.get() is not None:
            raise RuntimeError("Logical phases cannot be nested")
        retained: dict[str, JsonValue] | None = None
        if self._first and self.snapshot is not None:
            descriptor = self.snapshot.resume_descriptor
            if isinstance(descriptor, dict):
                pending = descriptor.get("logical_request")
                if isinstance(pending, dict):
                    retained = pending
        self._first = False
        token = _CURRENT.set(LogicalPhase(runner, definition, retained))
        try:
            yield
        finally:
            _CURRENT.reset(token)

    def context(
        self,
        execution: LogicalExecution,
        definition: StageDefinition,
        ordinal: int,
        _authorization: RequestAuthorization | None,
    ) -> StageAttemptContext:
        activity = definition.network_activity
        admission = (
            None
            if activity is None
            else LogicalNetworkAdmission(
                activity_identifier=f"{activity.identifier}:stage:{definition.identifier}",
                token=execution.token,
                admitted_at_utc_ns=self.utc_now_ns(),
                owner_epoch=execution.owner_epoch,
            )
        )
        return StageAttemptContext(
            work_item_identifier=execution.work_item_identifier,
            lease_token=execution.token,
            worker_identifier=execution.owner_identifier,
            attempt=execution.attempt,
            operation_identifier=execution.operation_identifier,
            outage_attempts=self.outage_attempts,
            retry_budget_start_attempt=self.retry_budget_start_attempt,
            stage_identifier=definition.identifier,
            execution=ordinal,
            resident_session_identifier=definition.resident_session_identifier,
            network_admission=admission,
        )
