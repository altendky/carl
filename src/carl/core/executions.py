"""Explicit logical-attempt ownership for one physically fenced execution owner."""

from typing import Literal

from pydantic import Field

from carl.core.models import JsonValue, StrictModel


class ExecutionFenceError(RuntimeError):
    """A command no longer owns its coordinator, attempt, or revision."""


class ExecutionCancelled(ExecutionFenceError):
    """Cancellation prevents further execution or ordinary publication."""


class RequestBudgetExceeded(RuntimeError):
    """The durable request budget cannot authorize another physical request."""


class LogicalExecution(StrictModel):
    work_item_identifier: str = Field(min_length=1)
    operation_identifier: str = Field(min_length=1)
    attempt: int = Field(ge=1)
    token: str = Field(min_length=1)
    owner_identifier: str = Field(min_length=1)
    owner_epoch: int = Field(ge=1)
    revision: int = Field(ge=0)


class RequestAuthorization(StrictModel):
    execution: LogicalExecution
    ordinal: int = Field(ge=1, le=1000)
    newly_authorized: bool


class LogicalNetworkAdmission(StrictModel):
    """Physical-request evidence owned by a coordinator epoch, without expiry."""

    activity_identifier: str = Field(min_length=1)
    token: str = Field(min_length=1)
    admitted_at_utc_ns: int = Field(ge=0)
    owner_epoch: int = Field(ge=1)


type ExecutionState = Literal["active", "completed", "failed", "retry", "cancelled"]
type ExecutionOutcome = Literal["completed", "failed", "retry", "cancelled"]


class LogicalExecutionSnapshot(StrictModel):
    execution: LogicalExecution
    state: ExecutionState
    resume_descriptor: JsonValue = None
    result: JsonValue = None
    cancel_requested: bool = False
