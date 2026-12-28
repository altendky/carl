"""Canonical work ownership on the existing SQLite writer thread."""

from __future__ import annotations

from typing import TYPE_CHECKING, cast

from carl.core.fair_scheduling import SchedulingContext
from carl.core.json import encode_json
from carl.core.models import JsonValue
from carl.core.work import WorkRequester

if TYPE_CHECKING:
    from apsw import Connection


LEGACY_CONTEXT = SchedulingContext(root_request_identifier="legacy")


def workspace_key(context: SchedulingContext) -> str:
    return encode_json(
        ["workspace", context.workspace_identifier]
        if context.workspace_identifier is not None
        else ["root", context.root_request_identifier]
    )


def _immediate_parent_kind(kind: tuple[str, ...]) -> bool:
    return kind[:3] in {
        ("carl", "facebook", "search_refresh"),
        ("carl", "ebay", "search_refresh"),
        ("carl", "facebook", "listing_details"),
        ("carl", "marketplace", "pipeline_listing"),
    } or kind in {("carl", "facebook", "analysis_batch"), ("carl", "ebay", "followup")}


def ensure_services(
    connection: Connection, context: SchedulingContext, root_key: str, key: str
) -> None:
    _ = connection.execute(
        "INSERT OR IGNORE INTO fair_workspace_service\n        (scope,lane,service_class,workspace_key,sequence,ready_count)\n        SELECT l.scope,l.lane,?,?,l.sequence,\n            (SELECT count(*) FROM fair_ready f WHERE f.workspace_key=?\n                AND f.service_class=? AND f.lane=l.lane AND f.active=1)\n        FROM fair_lanes l WHERE NOT EXISTS(SELECT 1 FROM fair_workspace_service s\n            WHERE s.scope=l.scope AND s.lane=l.lane AND s.service_class=? AND s.workspace_key=?)",
        (
            context.service_class.value,
            key,
            key,
            context.service_class.value,
            context.service_class.value,
            key,
        ),
    )
    _ = connection.execute(
        "INSERT OR IGNORE INTO fair_root_service\n        (scope,lane,service_class,workspace_key,root_request_identifier,sequence,ready_count)\n        SELECT l.scope,l.lane,?,?,?,l.sequence,\n            (SELECT count(*) FROM fair_ready f WHERE f.root_request_identifier=?\n                AND f.lane=l.lane AND f.active=1)\n        FROM fair_lanes l WHERE NOT EXISTS(SELECT 1 FROM fair_root_service s\n            WHERE s.scope=l.scope AND s.lane=l.lane AND s.root_request_identifier=?)",
        (context.service_class.value, key, root_key, root_key, root_key),
    )


def _scheduling_owner(
    connection: Connection, work_identifier: str
) -> tuple[SchedulingContext, str, str]:
    row = connection.execute(
        "SELECT scheduling_json,root_request_identifier,workspace_key FROM work_scheduling WHERE work_item_id=?",
        (work_identifier,),
    ).fetchone()
    if row is None:
        exists = connection.execute(
            "SELECT 1 FROM work_items WHERE id=?", (work_identifier,)
        ).fetchone()
        if exists is None:
            raise KeyError(work_identifier)
        return (LEGACY_CONTEXT, '["legacy"]', '["legacy"]')
    return (SchedulingContext.model_validate_json(str(row[0])), str(row[1]), str(row[2]))


def assign_owner(connection: Connection, work_identifier: str, requester: WorkRequester) -> None:
    context = requester.scheduling
    context_json = encode_json(requester.context)
    inherited_key: str | None = None
    inherited_workspace: str | None = None
    if requester.parent_work_identifier is not None:
        parent, inherited_key, inherited_workspace = _scheduling_owner(
            connection, requester.parent_work_identifier
        )
        if context is not None and context != parent:
            raise ValueError(
                "Scheduling context differs from the explicit parent's canonical owner"
            )
        context = parent
    existing = connection.execute(
        "SELECT 1 FROM work_scheduling WHERE work_item_id=?", (work_identifier,)
    ).fetchone()
    if existing is not None:
        return
    if context is None:
        identifier_is_parent = _immediate_parent_kind(requester.kind)
        request_context = (
            cast(dict[str, JsonValue], requester.context)
            if isinstance(requester.context, dict)
            else {}
        )
        operation = request_context.get("operation_identifier")
        row = connection.execute(
            "SELECT work.id FROM work_items work WHERE work.id!=? AND work.id IN (\n                ?,json_extract(?,'$.search_refresh_work_identifier'),\n                json_extract(?,'$.root_work_identifier'),json_extract(?,'$.listing_details_work_identifier'),\n                (SELECT work_item_id FROM work_operations WHERE operation_id=?))\n                ORDER BY work.created_at_utc_ns,work.id LIMIT 1",
            (
                work_identifier,
                requester.identifier if identifier_is_parent else None,
                context_json,
                context_json,
                context_json,
                operation
                if requester.kind == ("carl", "http", "acquisition") and isinstance(operation, str)
                else None,
            ),
        ).fetchone()
        if row is not None:
            context, inherited_key, inherited_workspace = _scheduling_owner(connection, str(row[0]))
        elif requester.kind in {
            ("carl", "mcp", "create_workspace_search"),
            ("carl", "mcp", "create_workspace_search_revision"),
            ("carl", "mcp", "request_workspace_refresh"),
            ("carl", "mcp", "request_selection_analyses"),
        }:
            context = SchedulingContext(
                root_request_identifier=work_identifier, workspace_identifier=requester.identifier
            )
        elif requester.kind[:2] == ("carl", "mcp"):
            workspace = None
            if requester.kind[-1] == "request_listing_route_refresh":
                route = connection.execute(
                    "SELECT json_extract(payload_json,'$.request.workspace_record_identifier') FROM work_items WHERE id=?",
                    (work_identifier,),
                ).fetchone()
                workspace = None if route is None or route[0] is None else str(route[0])
            context = SchedulingContext(
                root_request_identifier=work_identifier, workspace_identifier=workspace
            )
        else:
            context = LEGACY_CONTEXT
            inherited_key, inherited_workspace = ('["legacy"]', '["legacy"]')
    store_owner(connection, work_identifier, context, inherited_key, inherited_workspace)


def store_owner(
    connection: Connection,
    work_identifier: str,
    context: SchedulingContext,
    root_key: str | None = None,
    key: str | None = None,
) -> None:
    root_key = (
        encode_json(["root", context.root_request_identifier]) if root_key is None else root_key
    )
    key = workspace_key(context) if key is None else key
    row = connection.execute(
        "SELECT scheduling_json FROM fair_roots WHERE root_request_identifier=?", (root_key,)
    ).fetchone()
    if row is not None and SchedulingContext.model_validate_json(str(row[0])) != context:
        raise ValueError("A scheduling root cannot change workspace or service class")
    _ = connection.execute(
        "INSERT OR IGNORE INTO fair_roots VALUES (?,?,?,?)",
        (root_key, key, context.service_class.value, context.model_dump_json()),
    )
    _ = connection.execute(
        "INSERT OR IGNORE INTO work_scheduling VALUES (?,?,?,?,?)",
        (work_identifier, root_key, key, context.service_class.value, context.model_dump_json()),
    )
    ensure_services(connection, context, root_key, key)
