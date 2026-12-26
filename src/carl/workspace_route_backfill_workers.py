"""Route current workspace members that a search refresh did not observe."""

from __future__ import annotations

from dataclasses import dataclass

from carl.core.fair_scheduling import SchedulingServiceClass
from carl.core.models import JsonValue
from carl.core.review_errors import ReviewInputError
from carl.core.work import WorkCapability
from carl.core.worker import AttemptContext, CompletedWork, RetryWork, WorkOutcome
from carl.core.workspace_route_refresh import (
    WORKSPACE_ROUTE_BACKFILL_WORK_KIND,
    RequestWorkspaceRouteRefresh,
    WorkspaceRouteBackfillPayload,
    workspace_route_backfill_component,
)
from carl.io.worker import TypedWorkHandler, WorkHandlerRegistry
from carl.workspace_route_refresh import (
    WorkspaceRouteRefreshApplication,
    request_workspace_route_refresh,
)

_SCAN_SECONDS = 30
_TIMEOUT_RETRY_DELAY_NS = 30_000_000_000
_MAXIMUM_TIMEOUT_RETRIES = 5


@dataclass(frozen=True, slots=True)
class WorkspaceRouteBackfillDependencies:
    application: WorkspaceRouteRefreshApplication


def _integer(value: JsonValue) -> int:
    return value if isinstance(value, int) and not isinstance(value, bool) else 0


async def _backfill(
    payload: WorkspaceRouteBackfillPayload,
    context: AttemptContext,
    dependencies: WorkspaceRouteBackfillDependencies,
) -> WorkOutcome:
    application = dependencies.application
    current = await application.database.work(context.work_item_identifier)
    stored = current.get("result")
    checkpoint: dict[str, JsonValue] = dict(stored) if isinstance(stored, dict) else {}
    travel_service = application.travel_service
    if travel_service is None or await travel_service.cached_origin_identity() is None:
        # Without a cached origin every member would look unrouted; the refreshed
        # run's own route followups establish it for a later backfill.
        return CompletedWork(result={**checkpoint, "stage": "skipped_origin_unavailable"})
    page = _integer(checkpoint.get("page"))
    cursor = checkpoint.get("cursor")
    try:
        result = await request_workspace_route_refresh(
            application,
            RequestWorkspaceRouteRefresh(
                request_identifier=f"{payload.request_identifier}:{page}",
                workspace_record_identifier=payload.workspace_record_identifier,
                cursor=cursor if isinstance(cursor, str) else None,
                include_expired=False,
                maximum_scan_seconds=_SCAN_SECONDS,
            ),
            service_class=SchedulingServiceClass.BACKGROUND,
            share_search_refresh_routes=True,
        )
    except ReviewInputError as error:
        message = str(error)
        timeouts = _integer(checkpoint.get("scan_timeouts"))
        if "time limit" in message and timeouts < _MAXIMUM_TIMEOUT_RETRIES:
            return RetryWork(
                delay_ns=_TIMEOUT_RETRY_DELAY_NS,
                reason={"kind": "workspace_route_backfill_scan_timeout"},
                result={**checkpoint, "scan_timeouts": timeouts + 1},
            )
        return CompletedWork(result={**checkpoint, "stage": "skipped", "reason": message})
    checkpoint = {
        **checkpoint,
        "page": page + 1,
        "cursor": result.next_cursor,
        "scan_timeouts": 0,
        "examined_listing_count": _integer(checkpoint.get("examined_listing_count"))
        + result.examined_listing_count,
        "requested_listing_count": _integer(checkpoint.get("requested_listing_count"))
        + result.requested_listing_count,
        "created_work_count": _integer(checkpoint.get("created_work_count"))
        + result.created_work_count,
    }
    if result.has_more:
        return RetryWork(
            delay_ns=0,
            reason={"kind": "workspace_route_backfill_continuation"},
            result={**checkpoint, "stage": "paging"},
        )
    return CompletedWork(result={**checkpoint, "stage": "completed"})


def build_workspace_route_backfill_worker_registry(
    dependencies: WorkspaceRouteBackfillDependencies,
) -> WorkHandlerRegistry:
    return WorkHandlerRegistry(
        handlers=(
            TypedWorkHandler(
                capability=WorkCapability(
                    kind=WORKSPACE_ROUTE_BACKFILL_WORK_KIND, payload_schema_version=1
                ),
                component=workspace_route_backfill_component(),
                payload_type=WorkspaceRouteBackfillPayload,
                handler=lambda payload, context: _backfill(payload, context, dependencies),
            ),
        )
    )
