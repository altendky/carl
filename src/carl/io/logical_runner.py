"""Execute functional phase handlers between sparse durable logical milestones."""

from __future__ import annotations

from dataclasses import dataclass, field
from time import time_ns
from typing import TYPE_CHECKING, cast
from uuid import uuid4

import anyio

from carl.core.executions import (
    ExecutionCancelled,
    ExecutionFenceError,
    LogicalExecution,
    LogicalExecutionSnapshot,
    RequestAuthorization,
)
from carl.core.fair_scheduling import SchedulingContext
from carl.core.json import encode_json
from carl.core.models import CodeProvenance, JsonValue
from carl.core.stages import StageAttemptContext, StageDefinition, StageWaitKind, WaitWork
from carl.core.worker import CompletedWork, RetryWork, TerminalFailureWork
from carl.io.local_resources import local_execution_resources
from carl.io.logical_scheduler import LogicalTask, release_current_resources
from carl.io.stage_publication import ChildOperationDraft, StageHandlerResult, StagePublication
from carl.io.stage_workers import StageHandlerRegistry

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable
    from contextlib import AbstractAsyncContextManager

    from carl.io.execution_owner import ExecutionOwnerLease
    from carl.io.logical_execution_storage import LogicalExecutionStorage


def _request_identity(execution: LogicalExecution, definition: StageDefinition) -> tuple[str, str]:
    return (
        encode_json([execution.operation_identifier, definition.identifier]),
        encode_json([execution.operation_identifier, list(definition.kind)]),
    )


@dataclass
class LogicalRunner:
    storage: LogicalExecutionStorage
    registry: StageHandlerRegistry
    execution: LogicalExecution
    definition: StageDefinition
    scheduling: SchedulingContext
    owner_identity: ExecutionOwnerLease
    ready_since_utc_ns: int
    priority: int = 0
    handler_authorizes_requests: bool = False
    phase_scope: (
        Callable[[LogicalRunner, StageDefinition], AbstractAsyncContextManager[None]] | None
    ) = None
    child_provenance: CodeProvenance | None = None
    child_invocation: dict[str, JsonValue] | None = None
    utc_now_ns: Callable[[], int] = time_ns
    request_identity: Callable[[LogicalExecution, StageDefinition], tuple[str, str]] = (
        _request_identity
    )
    context_factory: (
        Callable[
            [LogicalExecution, StageDefinition, int, RequestAuthorization | None],
            StageAttemptContext,
        ]
        | None
    ) = None
    result_transform: (
        Callable[[StageDefinition, StageHandlerResult], Awaitable[StageHandlerResult]] | None
    ) = None
    durable_phase: Callable[[StageDefinition], bool] | None = None
    unmetered_resources: frozenset[str] = frozenset()
    progress_result: JsonValue = None
    progress_initialized: bool = True
    pending_wait: WaitWork | None = field(default=None, init=False)
    _phase: int = field(default=0, init=False)
    _settled: bool = field(default=False, init=False)
    _received_outcome: WaitWork | CompletedWork | RetryWork | TerminalFailureWork | None = field(
        default=None, init=False
    )
    _received_children: tuple[ChildOperationDraft, ...] = field(default=(), init=False)

    @staticmethod
    def resume_stage(snapshot: LogicalExecutionSnapshot) -> StageDefinition:
        descriptor = snapshot.resume_descriptor
        if not isinstance(descriptor, dict) or "stage" not in descriptor:
            raise ValueError("The logical attempt has no resumable phase checkpoint")
        return StageDefinition.model_validate_json(
            encode_json(cast("JsonValue", descriptor["stage"]))
        )

    def scheduled(self) -> LogicalTask:
        blocked = self.pending_wait is not None and self.pending_wait.wait_kind in (
            StageWaitKind.DEPENDENCY,
            StageWaitKind.CONNECTIVITY,
        )
        return LogicalTask(
            identifier=self.execution.work_item_identifier,
            resources=self.definition.resources,
            scheduling=self.scheduling,
            run=self.run_phase,
            ready_since_utc_ns=max(self.ready_since_utc_ns, self.definition.not_before_utc_ns),
            not_before_utc_ns=self.definition.not_before_utc_ns,
            priority=self.priority,
            signature=self.definition.model_dump_json(),
            blocked=blocked,
            on_cancel=self.cancel,
        )

    def _context(self, authorization: RequestAuthorization | None) -> StageAttemptContext:
        if self.context_factory is not None:
            return self.context_factory(self.execution, self.definition, self._phase, authorization)
        return StageAttemptContext(
            work_item_identifier=self.execution.work_item_identifier,
            lease_token=self.execution.token,
            worker_identifier=self.execution.owner_identifier,
            attempt=self.execution.attempt,
            operation_identifier=self.execution.operation_identifier,
            stage_identifier=self.definition.identifier,
            execution=self._phase,
            resident_session_identifier=self.definition.resident_session_identifier,
        )

    async def run_phase(self) -> LogicalTask | None:
        definition = self.definition
        if (definition.work_item_identifier, definition.operation_identifier) != (
            self.execution.work_item_identifier,
            self.execution.operation_identifier,
        ):
            raise ValueError("An in-memory phase must retain its logical work and operation")
        self.pending_wait = None
        self._phase += 1
        try:
            authorization = None
            if not self.handler_authorizes_requests and any(
                request.name == "http" for request in definition.resources
            ):
                request, budget = self.request_identity(self.execution, definition)
                with anyio.CancelScope(shield=True):
                    authorization = await self.storage.authorize_request(
                        self.execution,
                        command_identifier=str(uuid4()),
                        request_identifier=request,
                        budget_identifier=budget,
                        maximum_attempts=7,
                        now_utc_ns=self.utc_now_ns(),
                        resume_descriptor={"stage": definition.model_dump(mode="json")},
                    )
                assert authorization is not None
                self.execution = authorization.execution
                if not authorization.newly_authorized:
                    raise ExecutionFenceError(
                        "A previously authorized request has an uncertain outcome"
                    )
                await anyio.lowlevel.checkpoint_if_cancelled()
            if self.phase_scope is None:
                async with local_execution_resources(
                    definition.resources,
                    self.owner_identity,
                    unmetered_resources=self.unmetered_resources,
                ):
                    result = await self.registry.require_stage(definition).execute(
                        definition.payload, self._context(authorization)
                    )
            else:
                async with (
                    self.phase_scope(self, definition),
                    local_execution_resources(
                        definition.resources,
                        self.owner_identity,
                        unmetered_resources=self.unmetered_resources,
                    ),
                ):
                    result = await self.registry.require_stage(definition).execute(
                        definition.payload, self._context(authorization)
                    )
            release_current_resources()
            if self.result_transform is not None:
                with anyio.CancelScope(shield=True):
                    result = await self.result_transform(definition, result)
            outcome = result.outcome if isinstance(result, StagePublication) else result
            children = result.children if isinstance(result, StagePublication) else ()
            self._received_outcome = outcome
            self._received_children = children
            self.progress_result = outcome.result
            self.progress_initialized = True
            if isinstance(outcome, WaitWork):
                continuation = outcome.continuation
                if (continuation.work_item_identifier, continuation.operation_identifier) != (
                    self.execution.work_item_identifier,
                    self.execution.operation_identifier,
                ):
                    raise ValueError("A continuation must retain its logical work and operation")
                if (
                    authorization is not None
                    or (self.durable_phase is not None and self.durable_phase(definition))
                    or outcome.wait_kind is StageWaitKind.DEPENDENCY
                    or continuation.dependency_work_identifiers
                    or any(request.name == "http" for request in definition.resources)
                    or outcome.records
                    or outcome.artifacts
                    or outcome.outputs
                    or outcome.inputs
                    or children
                ):
                    with anyio.CancelScope(shield=True):
                        self.execution = await self.storage.checkpoint(
                            self.execution,
                            command_identifier=str(uuid4()),
                            result=outcome.result,
                            resume_descriptor={
                                "stage": continuation.model_dump(mode="json"),
                                "wait_kind": outcome.wait_kind.value,
                                "progress_wait": None
                                if outcome.progress_wait is None
                                else outcome.progress_wait.model_dump(mode="json"),
                            },
                            records=outcome.records,
                            artifacts=outcome.artifacts,
                            outputs=outcome.outputs,
                            inputs=outcome.inputs,
                            now_utc_ns=self.utc_now_ns(),
                            children=children,
                            child_provenance=self.child_provenance,
                            child_invocation=self.child_invocation,
                        )
                self._received_outcome = None
                self._received_children = ()
                self.definition = continuation
                self.pending_wait = outcome
                return self.scheduled()
            if isinstance(outcome, CompletedWork):
                state, error, retry_at = "completed", None, 0
            elif isinstance(outcome, TerminalFailureWork):
                state, error, retry_at = "failed", outcome.error, 0
            else:
                state, error, retry_at = (
                    "retry",
                    outcome.reason,
                    self.utc_now_ns() + outcome.delay_ns,
                )
            with anyio.CancelScope(shield=True):
                self.execution = await self.storage.settle(
                    self.execution,
                    command_identifier=str(uuid4()),
                    outcome=state,
                    result=outcome.result,
                    error=error,
                    retry_at_utc_ns=retry_at,
                    records=outcome.records,
                    artifacts=outcome.artifacts,
                    outputs=outcome.outputs,
                    inputs=outcome.inputs,
                    now_utc_ns=self.utc_now_ns(),
                    children=children,
                    child_provenance=self.child_provenance,
                    child_invocation=self.child_invocation,
                    follow_on_work=outcome.follow_on_work
                    if isinstance(outcome, CompletedWork)
                    else (),
                )
            self._received_outcome = None
            self._received_children = ()
            self._settled = True
            return None
        except ExecutionCancelled:
            release_current_resources()
            await self.cancel()
            return None

    async def cancel(self) -> None:
        if self._settled:
            return
        with anyio.CancelScope(shield=True):
            outcome = self._received_outcome
            self.execution = await self.storage.settle(
                self.execution,
                command_identifier=str(uuid4()),
                outcome="cancelled",
                result={
                    "state": "cancelled",
                    "completed_phase": None if outcome is None else outcome.result,
                },
                records=() if outcome is None else outcome.records,
                artifacts=() if outcome is None else outcome.artifacts,
                outputs=() if outcome is None else outcome.outputs,
                inputs=() if outcome is None else outcome.inputs,
                now_utc_ns=self.utc_now_ns(),
                children=self._received_children,
                child_provenance=self.child_provenance,
                child_invocation=self.child_invocation,
            )
        self._received_outcome = None
        self._received_children = ()
        self._settled = True
