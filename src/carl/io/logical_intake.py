"""Read-only indexed workspace/root heads for a single in-memory scheduler."""

from __future__ import annotations

from collections import deque
from collections.abc import Sequence
from typing import TYPE_CHECKING, cast

from carl.core.executions import LogicalExecutionSnapshot
from carl.core.fair_scheduling import FAIR_AGING_NS, FairLane, SchedulingContext
from carl.core.json import decode_json, encode_json
from carl.core.work import SchedulingScope, SchedulingScopeKind, WorkDefinition
from carl.io import fair_scheduling as fair_sql
from carl.io import logical_execution_storage

if TYPE_CHECKING:
    from apsw import Connection, SQLiteValue

    from carl.core.models import JsonValue

type Candidate = tuple[WorkDefinition, SchedulingContext, LogicalExecutionSnapshot | None]

_COLUMNS = """SELECT work.id,work.kind_parts_json,work.payload_schema_version,work.payload_json,
                          work.deduplication_identity_json,work.priority,work.eligible_at_utc_ns,
                          owner.scheduling_json,execution.state
"""

_FROM = """FROM work_items AS work
                   LEFT JOIN work_scheduling AS owner ON owner.work_item_id=work.id
                   LEFT JOIN logical_executions AS execution ON execution.work_item_id=work.id
                   WHERE EXISTS(SELECT 1 FROM json_each(:supported) AS capability
                         WHERE json_extract(capability.value,'$[0]')=work.kind_parts_json
                           AND json_extract(capability.value,'$[1]')=work.payload_schema_version)
                     AND work.id NOT IN(SELECT value FROM json_each(:excluded))
                     AND (:eligible IS NULL OR work.id IN(SELECT value FROM json_each(:eligible))
                       OR (work.kind_parts_json='["carl","facebook","work","collect_search_lane"]'
                         AND EXISTS(SELECT 1 FROM work_requests request
                           WHERE request.work_item_id=work.id
                             AND request.parent_work_identifier IN(SELECT value FROM json_each(:eligible)))))
                     AND (work.acquisition_resource_identity_json IS NULL
                       OR execution.cancel_requested=1 OR NOT EXISTS (
                         SELECT 1 FROM logical_executions AS peer INDEXED BY logical_executions_active_acquisition
                         WHERE peer.acquisition_key_json=json_array(work.kind_parts_json,work.acquisition_resource_identity_json)
                           AND peer.acquisition_key_json IS NOT NULL AND peer.state='active'
                           AND peer.work_item_id!=work.id
                           AND (coalesce(execution.state,'')!='active'
                             OR (peer.started_ns,peer.work_item_id)<(execution.started_ns,work.id))))
                     AND (execution.state='active' OR (
                         work.state='pending' AND work.eligible_at_utc_ns<=:now
                         AND NOT EXISTS(SELECT 1 FROM work_cancellation_requests WHERE work_item_id=work.id)
                         AND NOT EXISTS(SELECT 1 FROM stage_attempts WHERE work_item_id=work.id AND state IN ('pending','active'))))
                     AND (execution.state IS NULL OR execution.state!='active' OR execution.cancel_requested=1 OR (
                         coalesce(json_extract(execution.resume_json,'$.stage.not_before_utc_ns'),0)<=:now
                         AND NOT EXISTS(
                             SELECT 1 FROM json_each(execution.resume_json,'$.stage.dependency_work_identifiers') AS dependency
                             LEFT JOIN logical_work_public_state AS dependency_state ON dependency_state.id=dependency.value
                             WHERE dependency_state.state IS NULL OR dependency_state.state NOT IN ('completed','terminal_failure','cancelled'))
                         AND (coalesce(json_extract(execution.resume_json,'$.wait_kind'),'')!='dependency'
                           OR json_extract(execution.resume_json,'$.stage.dependency_wait_deadline_utc_ns')<=:now
                           OR json_type(execution.resume_json,'$.progress_wait') IS NULL
                           OR json_type(execution.resume_json,'$.progress_wait')='null'
                           OR EXISTS(
                               SELECT 1 FROM json_each(execution.resume_json,'$.progress_wait.watch.work_identifiers') AS member
                               JOIN work_progress_revisions AS revision ON revision.work_id=member.value
                               WHERE revision.revision>json_extract(execution.resume_json,'$.progress_wait.observed_through_revision'))
                           OR EXISTS(
                               SELECT 1 FROM json_each(execution.resume_json,'$.progress_wait.watch.consumer_requester_kinds') AS kind
                               JOIN consumer_group_progress AS progress ON progress.parent_work_id=work.id AND progress.kind_json=kind.value
                               WHERE progress.revision>json_extract(execution.resume_json,'$.progress_wait.observed_through_revision'))
                           OR EXISTS(
                               SELECT 1 FROM json_each(execution.resume_json,'$.progress_wait.watch.consumer_requester_kinds') AS kind
                               JOIN work_consumer_edges AS edge ON edge.parent_work_id=work.id AND edge.kind_json=kind.value
                               JOIN work_progress_revisions AS revision ON revision.work_id=edge.child_work_id
                               WHERE revision.revision>json_extract(execution.resume_json,'$.progress_wait.observed_through_revision')))))
"""


def _text(value: SQLiteValue) -> str:
    assert isinstance(value, str)
    return value


def _integer(value: SQLiteValue) -> int:
    assert isinstance(value, int)
    return value


def _indexed_from(index: str) -> str:
    return _FROM.replace(
        "FROM work_items AS work",
        f"FROM fair_ready AS ready INDEXED BY {index} JOIN work_items AS work ON work.id=ready.work_item_id",
        1,
    )


def _heads(
    connection: Connection, parameters: dict[str, SQLiteValue], limit: int
) -> tuple[str, ...]:
    # Cancellation can retire parked work independently of its old resource lane.
    selected = [
        _text(row[0])
        for row in connection.execute(
            "SELECT work.id "
            + _FROM.replace(
                "FROM work_items AS work",
                "FROM logical_executions AS cancelled INDEXED BY logical_executions_cancelled JOIN work_items AS work ON work.id=cancelled.work_item_id",
                1,
            )
            + " AND cancelled.state='active' AND cancelled.cancel_requested=1 ORDER BY work.created_at_utc_ns,work.id LIMIT :limit",
            parameters,
        )
    ]
    if len(selected) == limit:
        return tuple(selected)
    original_excluded = cast(list[str], decode_json(_text(parameters["excluded"])))
    parameters["excluded"] = encode_json([*original_excluded, *selected])
    group_membership = (
        _indexed_from("fair_ready_workspace")
        + " AND ready.active=1 AND ready.workspace_key=workspace.workspace_key AND ready.service_class=workspace.service_class AND ready.lane=workspace.lane"
    )
    root_membership = (
        _indexed_from("fair_ready_group")
        + " AND ready.active=1 AND ready.root_request_identifier=root.root_request_identifier AND ready.lane=root.lane"
    )
    rotation_only = parameters.get("rotation_only", False) == 1
    rotation_group = ""
    if rotation_only:
        # A full frontier can only rotate for a new group or root. Check the
        # sparse root headers before evaluating eligibility against backlog
        # rows in an already represented group. Initial resident headers use a
        # different lane from their physical phase, so retain their old path.
        rotation_group = f"""AND (workspace.lane='resident'
            OR json_array(workspace.lane,workspace.service_class,workspace.workspace_key) NOT IN(SELECT value FROM json_each(:represented_workspaces))
            OR EXISTS(SELECT 1 FROM fair_root_service AS root INDEXED BY fair_root_ready_turn
                WHERE root.scope=workspace.scope AND root.lane=workspace.lane
                  AND root.service_class=workspace.service_class AND root.workspace_key=workspace.workspace_key
                  AND root.ready_count>0
                  AND json_array(root.lane,root.root_request_identifier) NOT IN(SELECT value FROM json_each(:represented_roots))
                  AND EXISTS(SELECT 1 {root_membership})))"""
    groups: list[tuple[SQLiteValue, ...]] = []
    for represented in (False, True):
        parameters["group_limit"] = limit - len(selected) - len(groups)
        if parameters["group_limit"] <= 0:
            break
        membership = "IN" if represented else "NOT IN"
        groups.extend(
            connection.execute(
                f"""SELECT workspace.lane,workspace.service_class,workspace.workspace_key
            FROM fair_workspace_service AS workspace INDEXED BY fair_workspace_intake_turn
            WHERE workspace.scope=:scope AND workspace.ready_count>0
              AND json_array(workspace.lane,workspace.service_class,workspace.workspace_key) {membership}(SELECT value FROM json_each(:represented_workspaces))
              {rotation_group}
              AND EXISTS(SELECT 1 {group_membership})
            ORDER BY workspace.sequence,workspace.workspace_key,workspace.lane,workspace.service_class LIMIT :group_limit""",
                parameters,
            ).fetchall()
        )
    if not groups:
        return tuple(selected)
    queues: dict[tuple[str, str, str], deque[str]] = {}
    exhausted: set[tuple[str, str, str]] = set()
    candidate_queues: dict[tuple[str, str], deque[str]] = {}
    candidate_exhausted: set[tuple[str, str]] = set()
    cached_count = 0
    represented_workspaces = {
        value if isinstance(value, str) else encode_json(value)
        for value in cast(
            "list[JsonValue]", decode_json(_text(parameters["represented_workspaces"]))
        )
    }

    def roots(group: tuple[str, str, str]) -> deque[str]:
        parameters["excluded"] = encode_json([*original_excluded, *selected])
        parameters.update(lane=group[0], service=group[1], workspace=group[2])
        result: list[str] = []
        maximum = max(1, (limit - len(selected) + len(groups) - 1) // len(groups))
        for represented in (False, True):
            if (
                represented
                and rotation_only
                and group[0] != "resident"
                and encode_json(list(group)) in represented_workspaces
            ):
                break
            parameters["root_limit"] = maximum - len(result)
            if parameters["root_limit"] <= 0:
                break
            membership = "IN" if represented else "NOT IN"
            result.extend(
                _text(row[0])
                for row in connection.execute(
                    f"""SELECT root.root_request_identifier
                FROM fair_root_service AS root INDEXED BY fair_root_ready_turn
                WHERE root.scope=:scope AND root.lane=:lane AND root.service_class=:service AND root.workspace_key=:workspace AND root.ready_count>0
                  AND json_array(root.lane,root.root_request_identifier) {membership}(SELECT value FROM json_each(:represented_roots))
                  AND EXISTS(SELECT 1 {root_membership})
                ORDER BY root.sequence,root.root_request_identifier LIMIT :root_limit""",
                    parameters,
                )
            )
        return deque(result)

    def candidate(root: str, lane: str) -> str | None:
        nonlocal cached_count
        key = (root, lane)
        queue = candidate_queues.setdefault(key, deque())
        if queue:
            cached_count -= 1
            return queue.popleft()
        if key in candidate_exhausted:
            return None
        remaining = limit - len(selected)
        # The first row is consumed immediately; retained lookahead never
        # exceeds the inbox limit. Selection still follows the original root
        # round robin, independently of how much of a root page is prefetched.
        # Selected plus retained candidates contain at most 2 * limit IDs.
        page_limit = min(
            remaining,
            limit - cached_count + 1,
        )
        parameters.update(
            root=root,
            excluded=encode_json([*original_excluded, *selected]),
            candidate_limit=page_limit,
        )
        aged = connection.execute(
            "SELECT work.id "
            + _indexed_from("fair_ready_age")
            + " AND ready.active=1 AND ready.root_request_identifier=:root AND ready.lane=:lane AND ready.ready_since_utc_ns<=:aged"
            + " ORDER BY ready.ready_since_utc_ns,ready.work_item_id LIMIT :candidate_limit",
            parameters,
        ).fetchall()
        page = [_text(row[0]) for row in aged]
        if len(page) < page_limit:
            parameters["candidate_limit"] = page_limit - len(page)
            page.extend(
                _text(row[0])
                for row in connection.execute(
                    "SELECT work.id "
                    + _indexed_from("fair_ready_priority")
                    + " AND ready.active=1 AND ready.root_request_identifier=:root AND ready.lane=:lane AND ready.ready_since_utc_ns>:aged"
                    + " ORDER BY ready.priority DESC,ready.available_at_utc_ns,ready.created_at_utc_ns,ready.work_item_id LIMIT :candidate_limit",
                    parameters,
                )
            )
        if len(page) < page_limit:
            candidate_exhausted.add(key)
        if not page:
            return None
        queue.extend(page[1:])
        cached_count += len(page) - 1
        return page[0]

    while len(selected) < limit:
        progress = False
        for group_row in groups:
            group = (_text(group_row[0]), _text(group_row[1]), _text(group_row[2]))
            if group in exhausted:
                continue
            queue = queues.setdefault(group, deque())
            if not queue:
                queue.extend(roots(group))
                if not queue:
                    exhausted.add(group)
                    continue
            parameters.update(lane=group[0], service=group[1], workspace=group[2])
            while queue:
                root = queue.popleft()
                identifier = candidate(root, group[0])
                if identifier is None:
                    continue
                selected.append(identifier)
                queue.append(root)
                progress = True
                break
            if len(selected) == limit:
                break
        if not progress:
            # A bounded root page can drain before another workspace uses its
            # share. Fetch further heads before declaring the whole inbox idle.
            for group_row in groups:
                group = (_text(group_row[0]), _text(group_row[1]), _text(group_row[2]))
                if group not in exhausted:
                    queues[group].extend(roots(group))
                    if queues[group]:
                        progress = True
                    else:
                        exhausted.add(group)
            if not progress:
                break
    return tuple(selected)


def read(
    connection: Connection,
    *,
    supported: str,
    excluded: str,
    eligible: str | None,
    now: int,
    limit: int,
    scope: str,
    represented_groups: Sequence[tuple[FairLane, SchedulingContext]],
    rotation_only: bool = False,
) -> tuple[Candidate, ...]:
    workspaces: set[str] = set()
    roots: set[str] = set()
    for lane, context in represented_groups:
        keys = {fair_sql.workspace_key(context)}
        root_keys = {encode_json(["root", context.root_request_identifier])}
        if context == fair_sql.LEGACY_CONTEXT:
            keys.add('["legacy"]')
            root_keys.add('["legacy"]')
        workspaces.update(
            encode_json([lane.value, context.service_class.value, key]) for key in keys
        )
        roots.update(encode_json([lane.value, key]) for key in root_keys)
    parameters: dict[str, SQLiteValue] = dict(
        supported=supported,
        excluded=excluded,
        eligible=eligible,
        now=now,
        limit=limit,
        scope=scope,
        aged=now - FAIR_AGING_NS,
        represented_workspaces=encode_json(sorted(workspaces)),
        represented_roots=encode_json(sorted(roots)),
        rotation_only=rotation_only,
    )
    enabled = connection.execute(
        "SELECT enabled FROM fair_scopes WHERE scope=?", (scope,)
    ).fetchone()
    if enabled is None or enabled[0] != 1:
        rows = connection.execute(
            _COLUMNS
            + _FROM
            + " ORDER BY CASE WHEN execution.state='active' THEN 0 ELSE 1 END,work.priority DESC,work.created_at_utc_ns,work.id LIMIT :limit",
            parameters,
        ).fetchall()
    else:
        identifiers = _heads(connection, parameters, limit)
        if not identifiers:
            return ()
        parameters["excluded"] = excluded
        parameters["selected"] = encode_json(list(identifiers))
        # Discovery applied every eligibility/capability predicate in this same
        # reader snapshot; hydration only retrieves those selected identifiers.
        selected_rows = connection.execute(
            _COLUMNS
            + """FROM work_items AS work
                LEFT JOIN work_scheduling AS owner ON owner.work_item_id=work.id
                LEFT JOIN logical_executions AS execution ON execution.work_item_id=work.id
                WHERE work.id IN(SELECT value FROM json_each(:selected))""",
            parameters,
        ).fetchall()
        by_identifier = {_text(row[0]): row for row in selected_rows}
        rows = [by_identifier[identifier] for identifier in identifiers]
    result: list[Candidate] = []
    for row in rows:
        identifier = _text(row[0])
        scopes = tuple(
            SchedulingScope(
                kind=SchedulingScopeKind(_text(item[0])),
                identity=tuple(cast(list[str], decode_json(_text(item[1])))),
            )
            for item in connection.execute(
                "SELECT scope_kind,scope_identity_json FROM work_scopes WHERE work_item_id=? ORDER BY scope_kind,scope_identity_json",
                (identifier,),
            )
        )
        definition = WorkDefinition(
            identifier=identifier,
            kind=tuple(cast(list[str], decode_json(_text(row[1])))),
            payload_schema_version=_integer(row[2]),
            payload=decode_json(_text(row[3])),
            deduplication_identity=tuple(cast(list[str], decode_json(_text(row[4])))),
            priority=_integer(row[5]),
            not_before_utc_ns=_integer(row[6]),
            scopes=scopes,
        )
        context = (
            fair_sql.LEGACY_CONTEXT
            if row[7] is None
            else SchedulingContext.model_validate_json(_text(row[7]))
        )
        snapshot = (
            logical_execution_storage.load(connection, identifier) if row[8] == "active" else None
        )
        result.append((definition, context, snapshot))
    return tuple(result)
