"""Retain intermediate coordinator plans under real logical ownership."""

# The bridge checks the existing writer owner before changing runner state.
# pyright: reportPrivateUsage=false

from __future__ import annotations

from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING, Protocol
from uuid import uuid4

import anyio

from carl.core.json import decode_json, encode_json
from carl.core.resources import ResourceRequest

if TYPE_CHECKING:
    from carl.core.models import ArtifactDraft, JsonValue, NamedInput, NamedOutput, RecordDraft
    from carl.io.db import DatabaseConnections
    from carl.io.logical_phase import LogicalPhase


class _Database(Protocol):
    _connections: DatabaseConnections


async def publish(
    database: _Database,
    phase: LogicalPhase,
    *,
    work_item_identifier: str,
    lease_token: str,
    worker_identifier: str,
    utc_now_ns: Callable[[], int],
    operation_id: str,
    records: Sequence[RecordDraft],
    artifacts: Sequence[ArtifactDraft],
    outputs: Sequence[NamedOutput],
    checkpoint_result: JsonValue,
    inputs: Sequence[NamedInput],
    fence_error: type[RuntimeError],
) -> None:
    execution, definition = phase.runner.execution, phase.definition
    if (
        phase.runner.storage.connections is not database._connections
        or (work_item_identifier, operation_id, lease_token, worker_identifier)
        != (
            execution.work_item_identifier,
            execution.operation_identifier,
            execution.token,
            execution.owner_identifier,
        )
        or (definition.work_item_identifier, definition.operation_identifier)
        != (execution.work_item_identifier, execution.operation_identifier)
    ):
        raise fence_error("Coordinator checkpoint does not own the current logical phase")
    resources: dict[tuple[str, ...], tuple[ResourceRequest, ...]] = {
        ("carl", "coordinator", "select"): (),
        ("carl", "coordinator", "cpu"): (ResourceRequest(name="cpu"),),
    }
    if (
        definition.kind not in resources
        or definition.resources != resources[definition.kind]
        or definition.network_activity is not None
        or phase.charged
        or phase.resumed_request is not None
    ):
        raise fence_error("Logical checkpoints require an offline coordinator phase")
    connections = database._connections
    if connections._current_writer_task_identifier == connections._task_identifier():
        raise RuntimeError(
            "Logical coordinator checkpoints cannot join an outer writer transaction"
        )
    # The durable checkpoint and the local revision/progress must advance
    # together. An outer rollback or cancellation cannot leave them divergent.
    result = decode_json(encode_json(checkpoint_result))
    with anyio.CancelScope(shield=True):
        updated = await phase.runner.storage.checkpoint(
            execution,
            command_identifier=str(uuid4()),
            result=result,
            resume_descriptor={
                "stage": definition.model_dump(mode="json"),
                "wait_kind": None,
                "progress_wait": None,
            },
            records=records,
            artifacts=artifacts,
            outputs=outputs,
            inputs=inputs,
            now_utc_ns=utc_now_ns(),
        )
        phase.runner.execution = updated
        phase.runner.progress_result = result
        phase.runner.progress_initialized = True
