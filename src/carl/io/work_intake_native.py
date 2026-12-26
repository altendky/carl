"""Prepared durable intake on the caller's existing SQLite writer thread."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from time import time_ns
from typing import TYPE_CHECKING, cast

from pydantic import TypeAdapter

from carl.core.acquisition_identity import acquisition_resource_identity_json
from carl.core.json import encode_json
from carl.core.models import JsonValue
from carl.core.review_errors import ReviewInputError
from carl.core.review_workspace import WORKSPACE_SEARCH_TRACK_SPECIFICATION_KIND
from carl.core.work import (
    CONSTRAINT_ADAPTER,  # pyright: ignore[reportUnknownVariableType]
    Constraint,
    EnqueueResult,
    HoldoffDecision,
    UniformHoldoffConstraint,
    WorkCancellationRequestedError,
    WorkDefinition,
    WorkRequester,
)
from carl.io import fair_owner_native, work_progress_native

if TYPE_CHECKING:
    from apsw import Connection

MAXIMUM_REQUESTS = 32
MAXIMUM_COMMAND_BYTES = 1_048_576
_CONSTRAINT_ADAPTER = cast("TypeAdapter[Constraint]", CONSTRAINT_ADAPTER)


@dataclass(frozen=True, slots=True)
class PreparedRequest:
    requester: WorkRequester
    kind_json: str
    context_json: str
    scheduling_json: str | None
    event_identifier: str
    requested_at: int


@dataclass(frozen=True, slots=True)
class PreparedEnqueue:
    definition: WorkDefinition
    kind_json: str
    payload_json: str
    acquisition_json: str | None
    deduplication_json: str
    scopes: tuple[tuple[str, str], ...]
    holdoffs: tuple[HoldoffDecision, ...]
    holdoffs_json: str


def prepare_request(requester: WorkRequester, event_identifier: str, now: int) -> PreparedRequest:
    detached = WorkRequester.model_validate_json(requester.model_dump_json())
    return PreparedRequest(
        detached,
        encode_json(list(detached.kind)),
        encode_json(detached.context),
        None if detached.scheduling is None else detached.scheduling.model_dump_json(),
        event_identifier,
        now,
    )


def prepare_enqueue(
    definition: WorkDefinition, holdoff_decisions: Sequence[HoldoffDecision]
) -> PreparedEnqueue:
    detached = WorkDefinition.model_validate_json(definition.model_dump_json())
    holdoffs = tuple(holdoff_decisions)
    return PreparedEnqueue(
        detached,
        encode_json(list(detached.kind)),
        encode_json(detached.payload),
        acquisition_resource_identity_json(detached.kind, detached.payload),
        encode_json(list(detached.deduplication_identity)),
        tuple((scope.kind.value, encode_json(list(scope.identity))) for scope in detached.scopes),
        holdoffs,
        encode_json([decision.model_dump(mode="json") for decision in holdoffs]),
    )


def require_requester_not_cancelled(connection: Connection, request: str) -> None:
    row = connection.execute(
        """WITH request AS (SELECT * FROM work_requests WHERE id=?), immediate(id) AS (
            SELECT parent_work_identifier FROM request WHERE parent_work_identifier IS NOT NULL
            UNION SELECT work.id FROM request JOIN work_items work ON work.id=request.requester_identifier
            UNION SELECT owner.work_item_id FROM request
                JOIN objects object ON object.id=request.requester_identifier
                JOIN work_operations owner ON owner.operation_id=object.created_by_operation_id
            UNION SELECT owner.work_item_id FROM request,json_tree(request.context_json) context
                JOIN work_operations owner ON owner.operation_id=context.value
                WHERE context.key IN ('operation_identifier','source_operation_identifier')
        ), parents(id) AS (
            SELECT id FROM immediate
            UNION SELECT context.value FROM request,json_tree(request.context_json) context
                WHERE context.type='text' AND NOT EXISTS(SELECT 1 FROM immediate)
        ) SELECT parent.id FROM parents JOIN work_items parent ON parent.id=parents.id
        LEFT JOIN logical_executions execution ON execution.work_item_id=parent.id
        WHERE parent.state IN ('cancelled','cancelling')
          OR (execution.state='active' AND execution.cancel_requested=1) LIMIT 1""",
        (request,),
    ).fetchone()
    if row is not None:
        raise WorkCancellationRequestedError(str(row[0]))


def publish_dependencies(connection: Connection, request: str | None, now: int) -> None:
    predicate = "" if request is None else "WHERE id=?"
    _ = connection.execute(
        f"""WITH requested AS (SELECT * FROM work_requests {predicate}), edges(parent,child) AS (
            SELECT requester_identifier,work_item_id FROM requested
            UNION SELECT parent_work_identifier,work_item_id FROM requested WHERE parent_work_identifier IS NOT NULL
            UNION SELECT owner.work_item_id,request.work_item_id FROM requested request
                JOIN objects object ON object.id=request.requester_identifier
                JOIN work_operations owner ON owner.operation_id=object.created_by_operation_id
            UNION SELECT context.value,request.work_item_id FROM requested request,json_tree(request.context_json) context WHERE context.type='text'
            UNION SELECT owner.work_item_id,request.work_item_id FROM requested request,json_tree(request.context_json) context
                JOIN work_operations owner ON owner.operation_id=context.value WHERE context.type='text'
        ) INSERT OR IGNORE INTO work_dependencies SELECT parent,child FROM edges
            JOIN work_items ON work_items.id=edges.parent WHERE parent!=child""",
        () if request is None else (request,),
    )
    if request is not None:
        work_progress_native.publish_consumer_edge(connection, request, now)


def _request(
    connection: Connection, work: str, prepared: PreparedRequest, event: str, data: str
) -> None:
    requester = prepared.requester
    _ = connection.execute(
        """INSERT INTO work_requests(id,work_item_id,requester_kind_parts_json,
            requester_identifier,requested_at_utc_ns,context_json,scheduling_json,parent_work_identifier)
            VALUES(?,?,?,?,?,?,?,?)""",
        (
            requester.request_identifier,
            work,
            prepared.kind_json,
            requester.identifier,
            prepared.requested_at,
            prepared.context_json,
            prepared.scheduling_json,
            requester.parent_work_identifier,
        ),
    )
    publish_dependencies(connection, requester.request_identifier, time_ns())
    fair_owner_native.assign_owner(connection, work, requester)
    require_requester_not_cancelled(connection, requester.request_identifier)
    # Intake event kinds have no scheduler rollup/cooldown side effects.
    _ = connection.execute(
        "INSERT INTO work_events(id,work_item_id,event_kind,recorded_at_utc_ns,data_json) VALUES(?,?,?,?,?)",
        (prepared.event_identifier, work, event, prepared.requested_at, data),
    )


def _track_version(connection: Connection, prepared: PreparedRequest) -> None:
    requester = prepared.requester
    if requester.kind not in {
        ("carl", "mcp", "request_workspace_refresh"),
        ("carl", "mcp", "create_workspace_search_revision"),
    } or not isinstance(requester.context, dict):
        return
    context = cast(dict[str, JsonValue], requester.context)
    track, version = context.get("track_identifier"), context.get("search_specification_version")
    if not isinstance(track, str) or not isinstance(version, int) or isinstance(version, bool):
        return
    row = connection.execute(
        """SELECT coalesce(max(json_extract(record.value_json,'$.version')),1)
        FROM records record JOIN objects object ON object.id=record.object_id
        WHERE object.kind_parts_json=? AND json_extract(record.value_json,'$.workspace_record_identifier')=?
          AND json_extract(record.value_json,'$.track_identifier')=?""",
        (encode_json(list(WORKSPACE_SEARCH_TRACK_SPECIFICATION_KIND)), requester.identifier, track),
    ).fetchone()
    assert row is not None
    current = cast(int, row[0])
    if current != version:
        raise ReviewInputError(
            f"Search track version conflict: expected {version}, current {current}; read the current track before revising or refreshing"
        )


def enqueue(
    connection: Connection, prepared: PreparedEnqueue, request: PreparedRequest
) -> EnqueueResult:
    _track_version(connection, request)
    definition, now = prepared.definition, request.requested_at
    eligible = max(definition.not_before_utc_ns, now)
    row = connection.execute(
        """SELECT id,eligible_at_utc_ns FROM work_items WHERE kind_parts_json=?
        AND deduplication_identity_json=? AND state IN ('pending','leased') AND logical_cancel_pending=0""",
        (prepared.kind_json, prepared.deduplication_json),
    ).fetchone()
    created = row is None
    if row is None:
        work = definition.identifier
        _ = connection.execute(
            """INSERT INTO work_items(id,kind_parts_json,payload_schema_version,payload_json,
            acquisition_resource_identity_json,deduplication_identity_json,state,priority,
            eligible_at_utc_ns,created_at_utc_ns) VALUES(?,?,?,?,?,?,'pending',?,?,?)""",
            (
                work,
                prepared.kind_json,
                definition.payload_schema_version,
                prepared.payload_json,
                prepared.acquisition_json,
                prepared.deduplication_json,
                definition.priority,
                eligible,
                now,
            ),
        )
        _ = connection.executemany(
            "INSERT INTO work_scopes VALUES(?,?,?)",
            ((work, kind, identity) for kind, identity in prepared.scopes),
        )
        rows = connection.execute(
            """SELECT DISTINCT scheduling_constraints.definition_json FROM scheduling_constraints
            JOIN work_scopes ON work_scopes.scope_kind=scheduling_constraints.scope_kind
              AND work_scopes.scope_identity_json=scheduling_constraints.scope_identity_json
            WHERE work_scopes.work_item_id=? AND scheduling_constraints.subject_kind='work_item'
              AND NOT EXISTS(SELECT 1 FROM scheduling_constraint_retirements
                WHERE scheduling_constraint_retirements.identifier_parts_json=scheduling_constraints.identifier_parts_json)
            ORDER BY scheduling_constraints.identifier_parts_json""",
            (work,),
        ).fetchall()
        constraints = tuple(_CONSTRAINT_ADAPTER.validate_json(str(row[0])) for row in rows)
        holdoffs = {
            constraint.identifier: constraint
            for constraint in constraints
            if isinstance(constraint, UniformHoldoffConstraint)
        }
        decisions = {decision.constraint_identifier: decision for decision in prepared.holdoffs}
        if len(decisions) != len(prepared.holdoffs):
            raise ValueError("Holdoff constraints may be sampled only once")
        if decisions.keys() != holdoffs.keys():
            raise ValueError("Holdoff decisions must exactly match applicable holdoff constraints")
        for identity, constraint in holdoffs.items():
            delay = decisions[identity].sampled_delay_ns
            if not constraint.minimum_ns <= delay <= constraint.maximum_ns:
                raise ValueError("Sampled holdoff is outside the registered range")
            eligible = max(eligible, now + delay)
        _ = connection.execute(
            "UPDATE work_items SET eligible_at_utc_ns=? WHERE id=?", (eligible, work)
        )
        event = "enqueued"
        # Shared marketplace cooldown queries deliberately return empty mappings;
        # keep their existing audit fields without restoring retired timing policy.
        data = encode_json(
            {
                "request_identifier": request.requester.request_identifier,
                "holdoff_decisions": [
                    decision.model_dump(mode="json") for decision in prepared.holdoffs
                ],
                "effective_eligible_at_utc_ns": eligible,
                "own_eligible_at_utc_ns": eligible,
                "shared_cooldown_until_utc_ns": 0,
            }
        )
    else:
        work, eligible = str(row[0]), cast(int, row[1])
        if prepared.holdoffs:
            raise ValueError("Holdoff is not resampled when work is deduplicated")
        event = "requester_attached"
        data = encode_json({"request_identifier": request.requester.request_identifier})
    _request(connection, work, request, event, data)
    return EnqueueResult(work_item_identifier=work, created=created, eligible_at_utc_ns=eligible)


def attach(connection: Connection, work: str, request: PreparedRequest) -> None:
    if connection.execute("SELECT 1 FROM work_items WHERE id=?", (work,)).fetchone() is None:
        raise KeyError(work)
    _request(
        connection,
        work,
        request,
        "requester_attached",
        encode_json({"request_identifier": request.requester.request_identifier}),
    )


def enqueue_with_requests(
    connection: Connection, prepared: PreparedEnqueue, requests: tuple[PreparedRequest, ...]
) -> EnqueueResult:
    result = enqueue(connection, prepared, requests[0])
    for request in requests[1:]:
        attach(connection, result.work_item_identifier, request)
    return result


def validate_batch(prepared: PreparedEnqueue, requests: tuple[PreparedRequest, ...]) -> None:
    if not 1 <= len(requests) <= MAXIMUM_REQUESTS:
        raise ValueError(f"An intake command requires 1..{MAXIMUM_REQUESTS} requester edges")
    size = len(prepared.definition.model_dump_json().encode()) + len(
        prepared.holdoffs_json.encode()
    )
    size += sum(
        len(request.requester.model_dump_json().encode()) + len(request.event_identifier.encode())
        for request in requests
    )
    if size > MAXIMUM_COMMAND_BYTES:
        raise ValueError("An intake command exceeds the 1 MiB prepared-input limit")
