"""Sparse, epoch-fenced execution milestones inside one existing SQLite database.

The caller must prove exclusive physical execution ownership before activating
an epoch. This module does not start workers or replace that physical fence.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import TYPE_CHECKING, cast
from uuid import uuid4

from carl.core.components import Component
from carl.core.executions import (
    ExecutionCancelled,
    ExecutionFenceError,
    ExecutionOutcome,
    ExecutionState,
    LogicalExecution,
    LogicalExecutionSnapshot,
    RequestAuthorization,
    RequestBudgetExceeded,
)
from carl.core.json import decode_json, encode_json
from carl.core.models import (
    ArtifactDraft,
    CodeProvenance,
    ExternalFileDraft,
    JsonValue,
    NamedInput,
    NamedOutput,
    RecordDraft,
)
from carl.core.worker import FollowOnWork
from carl.io import checkpoint_publication, logical_waits, retry_history
from carl.io.db import DatabaseConnections
from carl.io.stage_publication import ChildOperationDraft

if TYPE_CHECKING:
    from apsw import Connection


LOGICAL_EXECUTION_SCHEMA = (
    """
CREATE TABLE IF NOT EXISTS logical_runtime_status (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
    owner_identifier TEXT NOT NULL,
    owner_epoch INTEGER NOT NULL,
    captured_at_utc_ns INTEGER NOT NULL,
    snapshot_json TEXT NOT NULL CHECK(json_valid(snapshot_json))
) STRICT;
CREATE TABLE IF NOT EXISTS execution_coordinator (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
    owner_identifier TEXT NOT NULL CHECK(length(owner_identifier)>0),
    owner_epoch INTEGER NOT NULL CHECK(owner_epoch>=1)
) STRICT;
CREATE INDEX IF NOT EXISTS fair_workspace_intake_turn
ON fair_workspace_service(scope,sequence,workspace_key,lane,service_class) WHERE ready_count>0;
CREATE TABLE IF NOT EXISTS logical_executions (
    work_item_id TEXT PRIMARY KEY REFERENCES work_items(id),
    operation_id TEXT NOT NULL UNIQUE REFERENCES operations(id),
    attempt INTEGER NOT NULL CHECK(attempt>=1),
    token TEXT NOT NULL UNIQUE CHECK(length(token)>0),
    owner_identifier TEXT NOT NULL,
    owner_epoch INTEGER NOT NULL CHECK(owner_epoch>=1),
    revision INTEGER NOT NULL CHECK(revision>=0),
    state TEXT NOT NULL CHECK(state IN ('active','completed','failed','retry','cancelled')),
    started_ns INTEGER NOT NULL CHECK(started_ns>=0),
    resume_json TEXT CHECK(resume_json IS NULL OR json_valid(resume_json)),
    cancel_requested INTEGER NOT NULL DEFAULT 0 CHECK(cancel_requested IN (0,1)),
    acquisition_key_json TEXT CHECK(acquisition_key_json IS NULL OR json_valid(acquisition_key_json))
) STRICT;
CREATE INDEX IF NOT EXISTS logical_executions_active
ON logical_executions(work_item_id) WHERE state='active';
CREATE INDEX IF NOT EXISTS logical_executions_active_acquisition
ON logical_executions(acquisition_key_json,started_ns,work_item_id)
WHERE state='active' AND acquisition_key_json IS NOT NULL;
CREATE TRIGGER IF NOT EXISTS logical_acquisition_projection_insert AFTER INSERT ON logical_executions
BEGIN UPDATE logical_executions SET acquisition_key_json=(
    SELECT CASE WHEN work.acquisition_resource_identity_json IS NULL THEN NULL
        ELSE json_array(work.kind_parts_json,work.acquisition_resource_identity_json) END
    FROM work_items work WHERE work.id=NEW.work_item_id) WHERE work_item_id=NEW.work_item_id; END;
CREATE TRIGGER IF NOT EXISTS logical_acquisition_projection_update AFTER UPDATE OF operation_id ON logical_executions
BEGIN UPDATE logical_executions SET acquisition_key_json=(
    SELECT CASE WHEN work.acquisition_resource_identity_json IS NULL THEN NULL
        ELSE json_array(work.kind_parts_json,work.acquisition_resource_identity_json) END
    FROM work_items work WHERE work.id=NEW.work_item_id) WHERE work_item_id=NEW.work_item_id; END;
CREATE TRIGGER IF NOT EXISTS logical_cancel_projection_insert AFTER INSERT ON logical_executions
BEGIN UPDATE work_items SET logical_cancel_pending=(NEW.state='active' AND NEW.cancel_requested=1)
    WHERE id=NEW.work_item_id AND logical_cancel_pending!=(NEW.state='active' AND NEW.cancel_requested=1); END;
CREATE TRIGGER IF NOT EXISTS logical_cancel_projection_update AFTER UPDATE OF state,cancel_requested ON logical_executions
BEGIN UPDATE work_items SET logical_cancel_pending=(NEW.state='active' AND NEW.cancel_requested=1)
    WHERE id=NEW.work_item_id AND logical_cancel_pending!=(NEW.state='active' AND NEW.cancel_requested=1); END;
CREATE TABLE IF NOT EXISTS logical_execution_commands (
    work_item_id TEXT NOT NULL REFERENCES work_items(id),
    command_identifier TEXT NOT NULL CHECK(length(command_identifier)>0),
    fingerprint TEXT NOT NULL,
    receipt_json TEXT NOT NULL CHECK(json_valid(receipt_json)),
    PRIMARY KEY(work_item_id,command_identifier)
) STRICT, WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS logical_request_budgets (
    work_item_id TEXT NOT NULL REFERENCES work_items(id),
    budget_identifier TEXT NOT NULL CHECK(length(budget_identifier)>0),
    maximum_attempts INTEGER NOT NULL CHECK(maximum_attempts BETWEEN 1 AND 1000),
    authorized_count INTEGER NOT NULL DEFAULT 0 CHECK(authorized_count>=0),
    PRIMARY KEY(work_item_id,budget_identifier)
) STRICT, WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS logical_request_authorizations (
    work_item_id TEXT NOT NULL REFERENCES work_items(id),
    request_identifier TEXT NOT NULL CHECK(length(request_identifier)>0),
    budget_identifier TEXT NOT NULL,
    ordinal INTEGER NOT NULL CHECK(ordinal BETWEEN 1 AND 1000),
    authorized_at_ns INTEGER NOT NULL CHECK(authorized_at_ns>=0),
    PRIMARY KEY(work_item_id,request_identifier),
    UNIQUE(work_item_id,budget_identifier,ordinal),
    FOREIGN KEY(work_item_id,budget_identifier)
        REFERENCES logical_request_budgets(work_item_id,budget_identifier)
) STRICT, WITHOUT ROWID;
"""
    + logical_waits.SCHEMA
)


@dataclass(frozen=True, slots=True)
class PreparedChild:
    draft: ChildOperationDraft
    component_json: str
    configuration_json: str
    error_json: str
    publication: checkpoint_publication.PreparedCheckpointPublication


@dataclass(frozen=True, slots=True)
class PublishedMilestone:
    execution: LogicalExecution
    replayed: bool


@dataclass(frozen=True, slots=True)
class PreparedBeginAttempt:
    work: str
    operation: str
    token: str
    owner: str
    epoch: int
    command: str
    fingerprint: str
    component_json: str
    schema_version: int
    provenance_json: str
    invocation_json: str
    now: int


@dataclass(frozen=True, slots=True)
class AdmittedAttempt:
    execution: LogicalExecution
    outage_attempts: tuple[int, ...]
    retry_budget_start_attempt: int


def next_epoch(connection: Connection) -> int:
    row = connection.execute(
        "SELECT owner_epoch FROM execution_coordinator WHERE singleton=1"
    ).fetchone()
    epoch = 1 if row is None else cast(int, row[0]) + 1
    if epoch > 9_223_372_036_854_775_807:
        raise ExecutionFenceError("Coordinator epochs are exhausted")
    return epoch


def active_snapshots(
    connection: Connection, *, after: str | None, limit: int
) -> tuple[LogicalExecutionSnapshot, ...]:
    identifiers = tuple(
        cast(str, row[0])
        for row in connection.execute(
            "SELECT work_item_id FROM logical_executions WHERE state='active' AND (? IS NULL OR work_item_id>?) ORDER BY work_item_id LIMIT ?",
            (after, after, limit),
        )
    )
    snapshots = tuple(load(connection, identifier) for identifier in identifiers)
    assert all(snapshot is not None for snapshot in snapshots)
    return cast(tuple[LogicalExecutionSnapshot, ...], snapshots)


def _evidence_intent(
    records: Sequence[RecordDraft],
    artifacts: Sequence[ArtifactDraft],
    inputs: Sequence[NamedInput],
    outputs: Sequence[NamedOutput],
    prepared: checkpoint_publication.PreparedCheckpointPublication,
) -> dict[str, object]:
    result = decode_json(prepared.checkpoint_result)
    record_intents: list[dict[str, JsonValue]] = []
    for index, record in enumerate(records):
        if prepared.record_value_snapshots is None or type(record) is not RecordDraft:
            record_intents.append(record.model_dump(mode="json"))
        else:
            intent = record.model_dump(mode="json", exclude={"value"})
            intent["value"] = prepared.record_value_snapshots[index]
            record_intents.append(intent)
    return {
        "result": result,
        "records": record_intents,
        "artifacts": [
            [
                a.identifier,
                a.kind,
                a.media_type,
                decode_json(prepared.artifact_representations[i]),
                a.sha256 if isinstance(a, ExternalFileDraft) else prepared.artifact_digests[i],
                a.size if isinstance(a, ExternalFileDraft) else len(a.content),
                a.locator if isinstance(a, ExternalFileDraft) else None,
            ]
            for i, a in enumerate(artifacts)
        ],
        "inputs": [i.model_dump(mode="json") for i in inputs],
        "outputs": [o.model_dump(mode="json") for o in outputs],
    }


def _publish_child(
    connection: Connection,
    child: PreparedChild,
    parent: str,
    provenance_json: str | None,
    invocation_json: str | None,
) -> None:
    draft = child.draft
    _ = connection.execute(
        """INSERT INTO operations(id,component_parts_json,output_schema_version,
               code_provenance_json,invocation_json,configuration_json,state,started_at_utc,code_state_id)
           SELECT ?,?,?,coalesce(?,code_provenance_json),coalesce(?,invocation_json),?,'started',?,
                  CASE WHEN ? IS NULL THEN code_state_id ELSE NULL END
           FROM operations WHERE id=? AND state='started'""",
        (
            draft.identifier,
            child.component_json,
            draft.component.output_schema_version,
            provenance_json,
            invocation_json,
            child.configuration_json,
            draft.started_at_utc,
            provenance_json,
            parent,
        ),
    )
    if connection.changes() != 1:
        raise ExecutionFenceError("The logical parent operation no longer owns child publication")
    checkpoint_publication.publish_objects(
        connection,
        operation_id=draft.identifier,
        records=draft.records,
        artifacts=draft.artifacts,
        outputs=draft.outputs,
        inputs=draft.inputs,
        prepared=child.publication,
    )
    _ = connection.execute(
        """UPDATE operations SET state=?,ended_at_utc=?,duration_ns=?,result_json=?,error_json=?
           WHERE id=? AND state='started'""",
        (
            "completed" if draft.error is None else "failed",
            draft.ended_at_utc,
            draft.duration_ns,
            child.publication.checkpoint_result,
            None if draft.error is None else child.error_json,
            draft.identifier,
        ),
    )
    if connection.changes() != 1:
        raise ExecutionFenceError("The logical child operation no longer owns publication")


def _identity(value: object) -> None:
    if not isinstance(value, str) or not value:
        raise ValueError("Execution identities must be nonempty strings")


def _time(now: int) -> None:
    if type(now) is not int or not 0 <= now <= 9_223_372_036_854_775_807:
        raise ValueError("Execution timestamps must be nonnegative SQLite integers")


def _utc(now: int) -> str:
    return datetime.fromtimestamp(now / 1_000_000_000, tz=UTC).isoformat()


def _fingerprint(value: object) -> str:
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    ).hexdigest()


def _owner(connection: Connection, owner: str, epoch: int) -> None:
    row = connection.execute(
        "SELECT owner_identifier,owner_epoch FROM execution_coordinator WHERE singleton=1"
    ).fetchone()
    if row is None or tuple(row) != (owner, epoch):
        raise ExecutionFenceError("The coordinator epoch no longer owns execution")


def activate_owner(connection: Connection, owner: str, epoch: int) -> None:
    row = connection.execute(
        "SELECT owner_identifier,owner_epoch FROM execution_coordinator WHERE singleton=1"
    ).fetchone()
    if row is not None:
        if tuple(row) == (owner, epoch):
            return
        if epoch <= cast(int, row[1]):
            raise ExecutionFenceError("A coordinator takeover requires a newer epoch")
    _ = connection.execute(
        "INSERT INTO execution_coordinator VALUES(1,?,?) ON CONFLICT(singleton) DO UPDATE SET owner_identifier=excluded.owner_identifier,owner_epoch=excluded.owner_epoch",
        (owner, epoch),
    )


def load(connection: Connection, work: str) -> LogicalExecutionSnapshot | None:
    row = connection.execute(
        """SELECT e.work_item_id,e.operation_id,e.attempt,e.token,e.owner_identifier,
                  e.owner_epoch,e.revision,e.state,e.resume_json,e.cancel_requested,o.result_json
           FROM logical_executions e JOIN operations o ON o.id=e.operation_id
           WHERE e.work_item_id=?""",
        (work,),
    ).fetchone()
    if row is None:
        return None
    return LogicalExecutionSnapshot(
        execution=LogicalExecution(
            work_item_identifier=cast(str, row[0]),
            operation_identifier=cast(str, row[1]),
            attempt=cast(int, row[2]),
            token=cast(str, row[3]),
            owner_identifier=cast(str, row[4]),
            owner_epoch=cast(int, row[5]),
            revision=cast(int, row[6]),
        ),
        state=cast(ExecutionState, row[7]),
        resume_descriptor=None if row[8] is None else decode_json(cast(str, row[8])),
        cancel_requested=bool(row[9]),
        result=None if row[10] is None else decode_json(cast(str, row[10])),
    )


def _replay(connection: Connection, work: str, command: str, fingerprint: str) -> str | None:
    row = connection.execute(
        "SELECT fingerprint,receipt_json FROM logical_execution_commands WHERE work_item_id=? AND command_identifier=?",
        (work, command),
    ).fetchone()
    if row is None:
        return None
    if row[0] != fingerprint:
        raise ValueError("An execution command identifier cannot change its intent")
    return cast(str, row[1])


def _receipt(
    connection: Connection,
    work: str,
    command: str,
    fingerprint: str,
    value: LogicalExecution | RequestAuthorization,
) -> None:
    _ = connection.execute(
        "INSERT INTO logical_execution_commands VALUES(?,?,?,?)",
        (work, command, fingerprint, value.model_dump_json()),
    )


def _active(
    connection: Connection, execution: LogicalExecution, *, allow_cancelled: bool = False
) -> None:
    # Fencing needs ownership and state, never the potentially large checkpoint
    # result or resume descriptor. Keep those payloads outside this writer path.
    row = connection.execute(
        """SELECT e.work_item_id,e.operation_id,e.attempt,e.token,e.owner_identifier,
                  e.owner_epoch,e.revision,e.state,e.cancel_requested,
                  work.id,work.state,o.state,binding.operation_id
           FROM logical_executions e JOIN operations o ON o.id=e.operation_id
           LEFT JOIN work_items work ON work.id=e.work_item_id
           LEFT JOIN work_operations binding
             ON binding.operation_id=e.operation_id AND binding.work_item_id=e.work_item_id
            AND binding.attempt=e.attempt AND binding.lease_token=e.token
            AND binding.worker_identifier=e.owner_identifier
           WHERE e.work_item_id=?""",
        (execution.work_item_identifier,),
    ).fetchone()
    current = (
        None
        if row is None
        else LogicalExecutionSnapshot(
            execution=LogicalExecution(
                work_item_identifier=cast(str, row[0]),
                operation_identifier=cast(str, row[1]),
                attempt=cast(int, row[2]),
                token=cast(str, row[3]),
                owner_identifier=cast(str, row[4]),
                owner_epoch=cast(int, row[5]),
                revision=cast(int, row[6]),
            ),
            state=cast(ExecutionState, row[7]),
            cancel_requested=bool(row[8]),
        )
    )
    if current is None or current.execution != execution or current.state != "active":

        def public_identity(value: LogicalExecution) -> dict[str, JsonValue]:
            # Execution tokens are credentials. Stable public identities and
            # revision numbers are sufficient to diagnose stale publication.
            return {
                "work": value.work_item_identifier[:200],
                "operation": value.operation_identifier[:200],
                "owner": value.owner_identifier[:200],
                "attempt": value.attempt,
                "epoch": value.owner_epoch,
                "revision": value.revision,
            }

        raise ExecutionFenceError(
            "The logical execution or revision no longer owns publication: "
            + encode_json(
                {
                    "expected": public_identity(execution),
                    "current": None
                    if current is None
                    else {**public_identity(current.execution), "state": current.state},
                }
            )
        )
    assert row is not None and row[9] is not None
    if (current.cancel_requested or row[10] == "cancelled") and not allow_cancelled:
        raise ExecutionCancelled("The logical execution was cancelled")
    if row[10] != "pending" and not (allow_cancelled and row[10] == "cancelled"):
        raise ExecutionFenceError("Logical work is no longer pending under this execution")
    if row[11] != "started" or row[12] is None:
        raise ExecutionFenceError("The logical operation binding no longer owns publication")


def _advance(connection: Connection, execution: LogicalExecution) -> LogicalExecution:
    updated = execution.model_copy(update={"revision": execution.revision + 1})
    _ = connection.execute(
        "UPDATE logical_executions SET revision=? WHERE work_item_id=?",
        (updated.revision, updated.work_item_identifier),
    )
    return updated


def _project_continuation(connection: Connection, work: str, resume_json: str) -> None:
    """Maintain sparse durable lane headers, never admission/service authority."""
    _ = connection.execute(
        """WITH continuation AS (
            SELECT CASE
                WHEN EXISTS(SELECT 1 FROM json_each(?,'$.stage.resources') WHERE json_extract(value,'$.name')='analysis') THEN 'analysis'
                WHEN EXISTS(SELECT 1 FROM json_each(?,'$.stage.resources') WHERE json_extract(value,'$.name')='http') THEN 'http'
                WHEN EXISTS(SELECT 1 FROM json_each(?,'$.stage.resources') WHERE json_extract(value,'$.name')='cpu') THEN 'cpu'
                ELSE 'metadata' END AS lane,
                coalesce(json_extract(?,'$.stage.not_before_utc_ns'),0) AS ready_at
        ) UPDATE fair_ready SET lane=(SELECT lane FROM continuation),
            available_at_utc_ns=max(work_eligible_at_utc_ns,(SELECT ready_at FROM continuation)),
            ready_since_utc_ns=max(ready_since_utc_ns,(SELECT ready_at FROM continuation))
          WHERE work_item_id=? AND json_type(?,'$.stage')='object'
            AND (lane!=(SELECT lane FROM continuation)
              OR available_at_utc_ns!=max(work_eligible_at_utc_ns,(SELECT ready_at FROM continuation))
              OR ready_since_utc_ns<(SELECT ready_at FROM continuation))""",
        (resume_json, resume_json, resume_json, resume_json, work, resume_json),
    )
    logical_waits.project(connection, work, resume_json)


def begin_attempt(
    connection: Connection,
    *,
    work: str,
    operation: str,
    token: str,
    owner: str,
    epoch: int,
    command: str,
    fingerprint: str,
    component_json: str,
    schema_version: int,
    provenance_json: str,
    invocation_json: str,
    now: int,
) -> LogicalExecution:
    _owner(connection, owner, epoch)
    replay = _replay(connection, work, command, fingerprint)
    if replay is not None:
        return LogicalExecution.model_validate_json(replay)
    row = connection.execute(
        "SELECT state,attempt,eligible_at_utc_ns,result_json FROM work_items WHERE id=?", (work,)
    ).fetchone()
    if row is None:
        raise KeyError(work)
    if row[0] != "pending" or cast(int, row[2]) > now:
        raise ExecutionFenceError("Only eligible pending work can begin logical execution")
    existing = load(connection, work)
    if existing is not None and existing.state == "active":
        previous = existing.execution
        if previous.owner_epoch == epoch or previous.operation_identifier != operation:
            raise ExecutionFenceError("Logical work already has an active execution")
        _ = _active(connection, previous, allow_cancelled=True)
        _ = connection.execute(
            "UPDATE logical_executions SET token=?,owner_identifier=?,owner_epoch=?,revision=revision+1 WHERE work_item_id=?",
            (token, owner, epoch, work),
        )
        _ = connection.execute(
            "UPDATE work_operations SET lease_token=?,worker_identifier=? WHERE operation_id=? AND work_item_id=? AND attempt=?",
            (token, owner, operation, work, previous.attempt),
        )
        if connection.changes() != 1:
            raise ExecutionFenceError("Logical operation binding no longer exists")
        value = previous.model_copy(
            update={
                "token": token,
                "owner_identifier": owner,
                "owner_epoch": epoch,
                "revision": previous.revision + 1,
            }
        )
    else:
        legacy = connection.execute(
            "SELECT 1 FROM stage_attempts WHERE work_item_id=? AND state IN ('pending','active') LIMIT 1",
            (work,),
        ).fetchone()
        if legacy is not None:
            raise ExecutionFenceError("Legacy stage ownership must be migrated before execution")
        logical_waits.clear(connection, work)
        attempt = cast(int, row[1]) + 1
        _ = connection.execute(
            """INSERT INTO operations(id,component_parts_json,output_schema_version,
                code_provenance_json,invocation_json,configuration_json,state,started_at_utc,result_json)
               VALUES(?,?,?,?,?,?,'started',?,?)""",
            (
                operation,
                component_json,
                schema_version,
                provenance_json,
                invocation_json,
                '{"execution":"logical"}',
                _utc(now),
                row[3],
            ),
        )
        _ = connection.execute(
            "INSERT INTO work_operations VALUES(?,?,?,?,?)",
            (operation, work, attempt, token, owner),
        )
        _ = connection.execute(
            """INSERT INTO logical_executions(work_item_id,operation_id,attempt,token,owner_identifier,owner_epoch,revision,state,started_ns,resume_json,cancel_requested) VALUES(?,?,?,?,?,?,0,'active',?,NULL,0)
               ON CONFLICT(work_item_id) DO UPDATE SET operation_id=excluded.operation_id,
                 attempt=excluded.attempt,token=excluded.token,owner_identifier=excluded.owner_identifier,
                 owner_epoch=excluded.owner_epoch,revision=0,state='active',started_ns=excluded.started_ns,
                 resume_json=NULL,cancel_requested=0""",
            (work, operation, attempt, token, owner, epoch, now),
        )
        _ = connection.execute(
            "UPDATE work_items SET attempt=?,error_json=NULL WHERE id=?",
            (attempt, work),
        )
        value = LogicalExecution(
            work_item_identifier=work,
            operation_identifier=operation,
            attempt=attempt,
            token=token,
            owner_identifier=owner,
            owner_epoch=epoch,
            revision=0,
        )
    _ = connection.execute(
        "INSERT INTO work_events(id,work_item_id,event_kind,recorded_at_utc_ns,data_json) VALUES(?,?,'claimed',?,json_object('attempt',?,'operation_identifier',?,'worker_identifier',?,'owner_epoch',?,'ownership_kind','logical'))",
        (
            str(uuid4()),
            work,
            now,
            value.attempt,
            value.operation_identifier,
            value.owner_identifier,
            value.owner_epoch,
        ),
    )
    _receipt(connection, work, command, fingerprint, value)
    return value


def _begin_prepared(connection: Connection, prepared: PreparedBeginAttempt) -> LogicalExecution:
    return begin_attempt(
        connection,
        work=prepared.work,
        operation=prepared.operation,
        token=prepared.token,
        owner=prepared.owner,
        epoch=prepared.epoch,
        command=prepared.command,
        fingerprint=prepared.fingerprint,
        component_json=prepared.component_json,
        schema_version=prepared.schema_version,
        provenance_json=prepared.provenance_json,
        invocation_json=prepared.invocation_json,
        now=prepared.now,
    )


def _begin_batch(
    connection: Connection, prepared: tuple[PreparedBeginAttempt, ...]
) -> tuple[AdmittedAttempt, ...]:
    admitted: list[AdmittedAttempt] = []
    for attempt in prepared:
        execution = _begin_prepared(connection, attempt)
        outages, start = retry_history.read_work_retry_budget(connection, attempt.work)
        admitted.append(AdmittedAttempt(execution, outages, start))
    return tuple(admitted)


def authorize_request(
    connection: Connection,
    execution: LogicalExecution,
    *,
    command: str,
    fingerprint: str,
    request: str,
    budget: str,
    maximum: int,
    resume_json: str,
    now: int,
) -> RequestAuthorization:
    _owner(connection, execution.owner_identifier, execution.owner_epoch)
    replay = _replay(connection, execution.work_item_identifier, command, fingerprint)
    if replay is not None:
        return RequestAuthorization.model_validate_json(replay).model_copy(
            update={"newly_authorized": False}
        )
    _ = _active(connection, execution)
    work = execution.work_item_identifier
    configured = connection.execute(
        "SELECT maximum_attempts,authorized_count FROM logical_request_budgets WHERE work_item_id=? AND budget_identifier=?",
        (work, budget),
    ).fetchone()
    if configured is not None and configured[0] != maximum:
        raise ValueError("A logical request budget cannot change its maximum")
    existing = connection.execute(
        "SELECT budget_identifier,ordinal FROM logical_request_authorizations WHERE work_item_id=? AND request_identifier=?",
        (work, request),
    ).fetchone()
    if existing is not None:
        if existing[0] != budget:
            raise ValueError("A request identifier cannot change its budget")
        value = RequestAuthorization(
            execution=execution, ordinal=cast(int, existing[1]), newly_authorized=False
        )
    else:
        count = 0 if configured is None else cast(int, configured[1])
        if count >= maximum:
            raise RequestBudgetExceeded("The logical request budget is exhausted")
        _ = connection.execute(
            "INSERT INTO logical_request_budgets VALUES(?,?,?,1) ON CONFLICT(work_item_id,budget_identifier) DO UPDATE SET authorized_count=authorized_count+1",
            (work, budget, maximum),
        )
        _ = connection.execute(
            "INSERT INTO logical_request_authorizations VALUES(?,?,?,?,?)",
            (work, request, budget, count + 1, now),
        )
        _ = connection.execute(
            "UPDATE logical_executions SET resume_json=? WHERE work_item_id=?", (resume_json, work)
        )
        _project_continuation(connection, work, resume_json)
        value = RequestAuthorization(
            execution=_advance(connection, execution), ordinal=count + 1, newly_authorized=True
        )
    _receipt(connection, work, command, fingerprint, value)
    return value


def publish(
    connection: Connection,
    execution: LogicalExecution,
    *,
    command: str,
    fingerprint: str,
    records: Sequence[RecordDraft],
    artifacts: Sequence[ArtifactDraft],
    outputs: Sequence[NamedOutput],
    inputs: Sequence[NamedInput],
    prepared: checkpoint_publication.PreparedCheckpointPublication,
    children: tuple[PreparedChild, ...],
    child_provenance_json: str | None,
    child_invocation_json: str | None,
    resume_json: str,
    outcome: ExecutionOutcome | None,
    error_json: str,
    retry_at: int,
    now: int,
) -> PublishedMilestone:
    _owner(connection, execution.owner_identifier, execution.owner_epoch)
    replay = _replay(connection, execution.work_item_identifier, command, fingerprint)
    if replay is not None:
        return PublishedMilestone(LogicalExecution.model_validate_json(replay), True)
    _ = _active(connection, execution, allow_cancelled=outcome == "cancelled")
    for child in children:
        _publish_child(
            connection,
            child,
            execution.operation_identifier,
            child_provenance_json,
            child_invocation_json,
        )
    checkpoint_publication.publish_objects(
        connection,
        operation_id=execution.operation_identifier,
        records=records,
        artifacts=artifacts,
        outputs=outputs,
        inputs=inputs,
        prepared=prepared,
    )
    result = prepared.checkpoint_result
    work = execution.work_item_identifier
    if outcome is None:
        _ = connection.execute(
            "UPDATE operations SET result_json=? WHERE id=? AND state='started'",
            (result, execution.operation_identifier),
        )
        if connection.changes() != 1:
            raise ExecutionFenceError("The logical operation is no longer active")
        _ = connection.execute("UPDATE work_items SET result_json=? WHERE id=?", (result, work))
        _ = connection.execute(
            "UPDATE logical_executions SET resume_json=? WHERE work_item_id=?", (resume_json, work)
        )
        _project_continuation(connection, work, resume_json)
    else:
        logical_waits.clear(connection, work)
        started = connection.execute(
            "SELECT started_ns FROM logical_executions WHERE work_item_id=?", (work,)
        ).fetchone()
        assert started is not None
        completed = outcome == "completed"
        _ = connection.execute(
            "UPDATE operations SET state=?,ended_at_utc=?,duration_ns=?,result_json=?,error_json=? WHERE id=? AND state='started'",
            (
                "completed" if completed else "failed",
                _utc(now),
                max(0, now - cast(int, started[0])),
                result,
                None if completed else error_json,
                execution.operation_identifier,
            ),
        )
        if connection.changes() != 1:
            raise ExecutionFenceError("The logical operation is no longer active")
        state = {
            "completed": "completed",
            "failed": "terminal_failure",
            "retry": "pending",
            "cancelled": "cancelled",
        }[outcome]
        _ = connection.execute(
            "UPDATE work_items SET state=?,result_json=?,error_json=?,eligible_at_utc_ns=? WHERE id=?",
            (
                state,
                result,
                None if completed or outcome == "cancelled" else error_json,
                max(now, retry_at) if outcome == "retry" else now,
                work,
            ),
        )
        _ = connection.execute(
            "UPDATE logical_executions SET state=? WHERE work_item_id=?", (outcome, work)
        )
    value = _advance(connection, execution)
    if outcome is not None:
        event_kind = {
            "completed": "completed",
            "failed": "terminal_failure",
            "retry": "released",
            "cancelled": "cancelled",
        }[outcome]
        _ = connection.execute(
            "INSERT INTO work_events(id,work_item_id,event_kind,recorded_at_utc_ns,data_json) VALUES(?,?,?,?,json_object('attempt',?,'operation_identifier',?,'ownership_kind','logical','reason',json(?),'error',json(?),'eligible_at_utc_ns',?))",
            (
                str(uuid4()),
                work,
                event_kind,
                now,
                execution.attempt,
                execution.operation_identifier,
                error_json if outcome == "retry" else "null",
                error_json if outcome == "failed" else "null",
                max(now, retry_at) if outcome == "retry" else now,
            ),
        )
    _receipt(connection, work, command, fingerprint, value)
    return PublishedMilestone(value, False)


def request_cancellation(connection: Connection, work: str) -> bool:
    _ = connection.execute(
        "UPDATE logical_executions SET cancel_requested=1 WHERE work_item_id=? AND state='active'",
        (work,),
    )
    return connection.changes() == 1


class LogicalExecutionStorage:
    """Short native commands; callers can join their existing writer transaction.

    Replays require the original execution/revision and unchanged intent. Request
    authorization replays never authorize a second physical dispatch. Optional
    intake uses the existing enqueue API on these same connections, inside the
    milestone transaction, and is skipped on replay. Evidence, child publication,
    and each prepared intake command run as native callbacks.
    """

    def __init__(
        self,
        connections: DatabaseConnections,
        *,
        intake: Callable[[FollowOnWork, int], Awaitable[object]] | None = None,
    ) -> None:
        self.connections: DatabaseConnections = connections
        self._intake: Callable[[FollowOnWork, int], Awaitable[object]] | None = intake

    async def next_epoch(self) -> int:
        """Suggest the next epoch; activation still requires the physical owner guard."""
        async with self.connections.reader() as connection:
            return await connection.async_run(  # pyright: ignore[reportUnknownMemberType]
                next_epoch, cast("Connection", cast(object, connection))
            )

    async def active_snapshots(
        self, *, after_work_item_identifier: str | None = None, limit: int = 256
    ) -> tuple[LogicalExecutionSnapshot, ...]:
        """Read one bounded recovery page, including retained cancellation intents."""
        if type(limit) is not int or not 1 <= limit <= 256:
            raise ValueError("Logical recovery page limits must be between one and 256")
        async with self.connections.reader() as connection:
            return await connection.async_run(  # pyright: ignore[reportUnknownMemberType]
                active_snapshots,
                cast("Connection", cast(object, connection)),
                after=after_work_item_identifier,
                limit=limit,
            )

    async def initialize(self) -> None:
        """Explicit private-schema setup; production migration is a separate integration."""
        async with self.connections.writer() as connection:
            _ = await connection.execute(LOGICAL_EXECUTION_SCHEMA)

    async def activate_owner(self, owner_identifier: str, owner_epoch: int) -> None:
        _identity(owner_identifier)
        if type(owner_epoch) is not int or not 1 <= owner_epoch <= 9_223_372_036_854_775_807:
            raise ValueError("Coordinator epochs must be positive integers")
        async with self.connections.writer() as connection:
            await connection.async_run(  # pyright: ignore[reportUnknownMemberType]
                activate_owner,
                cast("Connection", cast(object, connection)),
                owner_identifier,
                owner_epoch,
            )

    async def load(self, work_item_identifier: str) -> LogicalExecutionSnapshot | None:
        async with self.connections.reader() as connection:
            return await connection.async_run(  # pyright: ignore[reportUnknownMemberType]
                load, cast("Connection", cast(object, connection)), work_item_identifier
            )

    def prepare_begin_attempt(
        self,
        *,
        work_item_identifier: str,
        operation_identifier: str,
        token: str,
        owner_identifier: str,
        owner_epoch: int,
        command_identifier: str,
        component: Component,
        provenance: CodeProvenance,
        now_utc_ns: int,
        invocation: dict[str, JsonValue] | None = None,
    ) -> PreparedBeginAttempt:
        for value in (
            work_item_identifier,
            operation_identifier,
            token,
            owner_identifier,
            command_identifier,
        ):
            _identity(value)
        _time(now_utc_ns)
        if type(owner_epoch) is not int or not 1 <= owner_epoch <= 9_223_372_036_854_775_807:
            raise ValueError("Coordinator epochs must be positive integers")
        component_json = encode_json(list(component.identifier.parts))
        provenance_json = encode_json(provenance.as_json())
        invocation_json = encode_json(invocation or {})
        intent = {
            "kind": "begin",
            "work": work_item_identifier,
            "operation": operation_identifier,
            "token": token,
            "owner": owner_identifier,
            "epoch": owner_epoch,
            "component": list(component.identifier.parts),
            "schema": component.output_schema_version,
            "provenance": provenance.as_json(),
            "invocation": invocation or {},
        }
        fingerprint = _fingerprint(intent)
        return PreparedBeginAttempt(
            work=work_item_identifier,
            operation=operation_identifier,
            token=token,
            owner=owner_identifier,
            epoch=owner_epoch,
            command=command_identifier,
            fingerprint=fingerprint,
            component_json=component_json,
            schema_version=component.output_schema_version,
            provenance_json=provenance_json,
            invocation_json=invocation_json,
            now=now_utc_ns,
        )

    async def begin_attempt(
        self,
        *,
        work_item_identifier: str,
        operation_identifier: str,
        token: str,
        owner_identifier: str,
        owner_epoch: int,
        command_identifier: str,
        component: Component,
        provenance: CodeProvenance,
        now_utc_ns: int,
        invocation: dict[str, JsonValue] | None = None,
    ) -> LogicalExecution:
        prepared = self.prepare_begin_attempt(
            work_item_identifier=work_item_identifier,
            operation_identifier=operation_identifier,
            token=token,
            owner_identifier=owner_identifier,
            owner_epoch=owner_epoch,
            command_identifier=command_identifier,
            component=component,
            provenance=provenance,
            now_utc_ns=now_utc_ns,
            invocation=invocation,
        )
        return await self.connections.run_write(_begin_prepared, prepared)

    async def begin_attempt_batch(
        self, prepared: tuple[PreparedBeginAttempt, ...]
    ) -> tuple[AdmittedAttempt, ...]:
        """Commit up to eight ordered claims and retry budgets in one short write.

        Any failure or pre-commit cancellation rolls back the whole batch.
        Callers may retry known fence failures one prepared command at a time;
        command identifiers, fingerprints, and durable receipts stay unchanged.
        No result is acknowledged until the transaction has finished.
        """
        prepared = tuple(prepared)
        if len(prepared) > 8:
            raise ValueError("Logical admission batches accept at most eight attempts")
        if len({attempt.work for attempt in prepared}) != len(prepared):
            raise ValueError("Logical admission batches require unique work identifiers")
        if not prepared:
            return ()
        return await self.connections.run_write(_begin_batch, prepared)

    async def authorize_request(
        self,
        execution: LogicalExecution,
        *,
        command_identifier: str,
        request_identifier: str,
        budget_identifier: str,
        now_utc_ns: int,
        maximum_attempts: int = 7,
        resume_descriptor: JsonValue = None,
    ) -> RequestAuthorization:
        for value in (command_identifier, request_identifier, budget_identifier):
            _identity(value)
        _time(now_utc_ns)
        if type(maximum_attempts) is not int or not 1 <= maximum_attempts <= 1000:
            raise ValueError("Request budgets must be integers between one and 1000")
        fingerprint = _fingerprint(
            {
                "kind": "request",
                "execution": execution.model_dump(mode="json"),
                "request": request_identifier,
                "budget": budget_identifier,
                "maximum": maximum_attempts,
                "resume": resume_descriptor,
            }
        )
        resume_json = encode_json(resume_descriptor)
        return await self.connections.run_write(
            authorize_request,
            execution,
            command=command_identifier,
            fingerprint=fingerprint,
            request=request_identifier,
            budget=budget_identifier,
            maximum=maximum_attempts,
            resume_json=resume_json,
            now=now_utc_ns,
        )

    async def checkpoint(
        self,
        execution: LogicalExecution,
        *,
        command_identifier: str,
        result: JsonValue,
        resume_descriptor: JsonValue,
        now_utc_ns: int,
        records: Sequence[RecordDraft] = (),
        artifacts: Sequence[ArtifactDraft] = (),
        outputs: Sequence[NamedOutput] = (),
        inputs: Sequence[NamedInput] = (),
        children: Sequence[ChildOperationDraft] = (),
        child_provenance: CodeProvenance | None = None,
        child_invocation: dict[str, JsonValue] | None = None,
        follow_on_work: Sequence[FollowOnWork] = (),
    ) -> LogicalExecution:
        return await self._publish(
            execution,
            command_identifier=command_identifier,
            result=result,
            resume_descriptor=resume_descriptor,
            now_utc_ns=now_utc_ns,
            records=records,
            artifacts=artifacts,
            outputs=outputs,
            inputs=inputs,
            children=children,
            child_provenance=child_provenance,
            child_invocation=child_invocation,
            follow_on_work=follow_on_work,
            outcome=None,
            error=None,
            retry_at=0,
        )

    async def settle(
        self,
        execution: LogicalExecution,
        *,
        command_identifier: str,
        outcome: ExecutionOutcome,
        result: JsonValue,
        now_utc_ns: int,
        error: JsonValue = None,
        retry_at_utc_ns: int = 0,
        records: Sequence[RecordDraft] = (),
        artifacts: Sequence[ArtifactDraft] = (),
        outputs: Sequence[NamedOutput] = (),
        inputs: Sequence[NamedInput] = (),
        children: Sequence[ChildOperationDraft] = (),
        child_provenance: CodeProvenance | None = None,
        child_invocation: dict[str, JsonValue] | None = None,
        follow_on_work: Sequence[FollowOnWork] = (),
    ) -> LogicalExecution:
        if outcome not in {"completed", "failed", "retry", "cancelled"}:
            raise ValueError("Unknown logical execution outcome")
        _time(retry_at_utc_ns)
        return await self._publish(
            execution,
            command_identifier=command_identifier,
            result=result,
            resume_descriptor=None,
            now_utc_ns=now_utc_ns,
            records=records,
            artifacts=artifacts,
            outputs=outputs,
            inputs=inputs,
            children=children,
            child_provenance=child_provenance,
            child_invocation=child_invocation,
            follow_on_work=follow_on_work,
            outcome=outcome,
            error=error,
            retry_at=retry_at_utc_ns,
        )

    async def _publish(
        self,
        execution: LogicalExecution,
        *,
        command_identifier: str,
        result: JsonValue,
        resume_descriptor: JsonValue,
        now_utc_ns: int,
        records: Sequence[RecordDraft],
        artifacts: Sequence[ArtifactDraft],
        outputs: Sequence[NamedOutput],
        inputs: Sequence[NamedInput],
        children: Sequence[ChildOperationDraft],
        child_provenance: CodeProvenance | None,
        child_invocation: dict[str, JsonValue] | None,
        follow_on_work: Sequence[FollowOnWork],
        outcome: ExecutionOutcome | None,
        error: JsonValue,
        retry_at: int,
    ) -> LogicalExecution:
        _identity(command_identifier)
        _time(now_utc_ns)
        follow_on_work = tuple(follow_on_work)
        if len(follow_on_work) > 32:
            raise ValueError("Logical follow-on intake exceeds its 32-work/1MiB milestone bound")
        # Detach mutable JSON payloads from the handler before awaiting the writer.
        follow_on_json = tuple(submission.model_dump_json() for submission in follow_on_work)
        if (
            sum(len(value.encode()) for value in follow_on_json) + len(follow_on_json) + 1
            > 1_048_576
        ):
            raise ValueError("Logical follow-on intake exceeds its 32-work/1MiB milestone bound")
        follow_on_work = tuple(FollowOnWork.model_validate_json(value) for value in follow_on_json)
        follow_on_intent = [submission.model_dump(mode="json") for submission in follow_on_work]
        if follow_on_work and outcome not in (None, "completed"):
            raise ValueError(
                "Only checkpoints and successful completion may enqueue follow-on work"
            )
        if follow_on_work and self._intake is None:
            raise ValueError("Logical follow-on work requires the existing atomic intake callback")
        records, artifacts, outputs, inputs = (
            tuple(records),
            tuple(artifacts),
            tuple(outputs),
            tuple(inputs),
        )
        prepared = checkpoint_publication.prepare(
            records=records,
            artifacts=artifacts,
            outputs=outputs,
            inputs=inputs,
            checkpoint_result=result,
            saved_image_lookup_rows=checkpoint_publication.saved_image_lookup_rows,
            retain_record_snapshots=True,
        )
        if prepared is None:
            raise ValueError("Logical evidence publication could not be prepared")
        children = tuple(children)
        if len(children) > 32 or len({child.identifier for child in children}) != len(children):
            raise ValueError("A milestone accepts at most 32 uniquely identified child operations")
        prepared_children: list[PreparedChild] = []
        for child in children:
            _identity(child.identifier)
            _time(child.duration_ns)
            publication = checkpoint_publication.prepare(
                records=child.records,
                artifacts=child.artifacts,
                inputs=child.inputs,
                outputs=child.outputs,
                checkpoint_result=child.result,
                saved_image_lookup_rows=checkpoint_publication.saved_image_lookup_rows,
                retain_record_snapshots=True,
            )
            if publication is None:
                raise ValueError("Logical child evidence publication could not be prepared")
            prepared_children.append(
                PreparedChild(
                    child,
                    encode_json(list(child.component.identifier.parts)),
                    encode_json(child.configuration),
                    encode_json(child.error),
                    publication,
                )
            )
        child_provenance_json = (
            None if child_provenance is None else encode_json(child_provenance.as_json())
        )
        child_invocation_json = None if child_invocation is None else encode_json(child_invocation)
        resume_json, error_json = encode_json(resume_descriptor), encode_json(error)
        fingerprint = _fingerprint(
            {
                "kind": "publish",
                "execution": execution.model_dump(mode="json"),
                "outcome": outcome,
                "resume": resume_descriptor,
                "error": error,
                "retry_at": retry_at,
                "evidence": _evidence_intent(records, artifacts, inputs, outputs, prepared),
                "child_provenance": child_provenance_json,
                "child_invocation": child_invocation_json,
                "follow_on_work": follow_on_intent,
                "children": [
                    {
                        "identifier": child.draft.identifier,
                        "component": child.component_json,
                        "schema": child.draft.component.output_schema_version,
                        "configuration": child.configuration_json,
                        "error": child.error_json,
                        "started": child.draft.started_at_utc,
                        "ended": child.draft.ended_at_utc,
                        "duration": child.draft.duration_ns,
                        "evidence": _evidence_intent(
                            child.draft.records,
                            child.draft.artifacts,
                            child.draft.inputs,
                            child.draft.outputs,
                            child.publication,
                        ),
                    }
                    for child in prepared_children
                ],
            }
        )
        # The fingerprint has consumed these detached trees. Only immutable SQL
        # bindings may remain while this publication waits for the writer.
        prepared = replace(prepared, record_value_snapshots=None)
        prepared_children = [
            replace(
                child,
                publication=replace(child.publication, record_value_snapshots=None),
            )
            for child in prepared_children
        ]
        publication = None  # Drop the last child's preparation temporary too.
        if not follow_on_work:
            publication = await self.connections.run_write(
                publish,
                execution,
                command=command_identifier,
                fingerprint=fingerprint,
                records=records,
                artifacts=artifacts,
                outputs=outputs,
                inputs=inputs,
                prepared=prepared,
                children=tuple(prepared_children),
                child_provenance_json=child_provenance_json,
                child_invocation_json=child_invocation_json,
                resume_json=resume_json,
                outcome=outcome,
                error_json=error_json,
                retry_at=retry_at,
                now=now_utc_ns,
            )
            return publication.execution
        async with self.connections.writer() as connection:
            publication = await connection.async_run(  # pyright: ignore[reportUnknownMemberType]
                publish,
                cast("Connection", cast(object, connection)),
                execution,
                command=command_identifier,
                fingerprint=fingerprint,
                records=records,
                artifacts=artifacts,
                outputs=outputs,
                inputs=inputs,
                prepared=prepared,
                children=tuple(prepared_children),
                child_provenance_json=child_provenance_json,
                child_invocation_json=child_invocation_json,
                resume_json=resume_json,
                outcome=outcome,
                error_json=error_json,
                retry_at=retry_at,
                now=now_utc_ns,
            )
            # Follow-ons retain intake validation, deduplication and cancellation
            # in this transaction; replay skips their already published requests.
            if not publication.replayed:
                for submission in follow_on_work:
                    assert self._intake is not None
                    _ = await self._intake(submission, now_utc_ns)
            return publication.execution

    async def request_cancellation(self, work_item_identifier: str) -> bool:
        async with self.connections.writer() as connection:
            return await connection.async_run(  # pyright: ignore[reportUnknownMemberType]
                request_cancellation,
                cast("Connection", cast(object, connection)),
                work_item_identifier,
            )
