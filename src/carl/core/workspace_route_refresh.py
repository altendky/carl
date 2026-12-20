"""Bounded route-only refresh requests over a workspace or frozen review batch."""

from collections.abc import Sequence
from typing import Annotated
from uuid import NAMESPACE_URL, uuid5

from pydantic import Field, field_validator, model_validator

from carl.core.components import Component, ComponentId
from carl.core.composed_projection import ListingStatus
from carl.core.listing_identity import LISTING_IDENTIFIER_PATTERN
from carl.core.models import StrictModel
from carl.core.work import SchedulingScope, SchedulingScopeKind, WorkDefinition

WORKSPACE_ROUTE_REFRESH_RECEIPT_KIND = ("carl", "travel", "workspace_route_refresh_receipt")
REQUEST_WORKSPACE_ROUTE_REFRESH = ComponentId(("carl", "travel", "request_workspace_route_refresh"))
WORKSPACE_ROUTE_REFRESH_CURSOR_PREFIX = "workspace-routes:"


class RequestWorkspaceRouteRefresh(StrictModel):
    request_identifier: str = Field(min_length=1, max_length=200)
    workspace_record_identifier: str = Field(min_length=1)
    batch_record_identifier: str | None = Field(default=None, min_length=1)
    page_size: int = Field(default=100, ge=1, le=100)
    cursor: str | None = Field(default=None, max_length=100)
    statuses: Sequence[ListingStatus] = Field(
        default=(ListingStatus.AVAILABLE,), min_length=1, max_length=5
    )
    only_missing_or_expired: bool = True
    include_expired: bool = Field(
        default=True,
        description="With only_missing_or_expired, also re-route expired estimates; false queues only listings with no retained estimate.",
    )
    maximum_scan_seconds: float = Field(default=10, gt=0, le=30)

    @field_validator("request_identifier", "workspace_record_identifier", "batch_record_identifier")
    @classmethod
    def trimmed_identifiers(cls, value: str | None) -> str | None:
        if value is not None and value != value.strip():
            raise ValueError("Route refresh identifiers must be trimmed")
        return value

    @field_validator("statuses")
    @classmethod
    def unique_statuses(cls, value: Sequence[ListingStatus]) -> tuple[ListingStatus, ...]:
        if len(set(value)) != len(value):
            raise ValueError("Route refresh statuses must be unique")
        return tuple(value)


class WorkspaceRouteRefreshResult(StrictModel):
    workspace_record_identifier: str
    batch_record_identifier: str | None = None
    examined_listing_count: int = Field(ge=0, le=100)
    matching_status_count: int = Field(ge=0, le=100)
    skipped_status_count: int = Field(ge=0, le=100)
    skipped_current_estimate_count: int = Field(ge=0, le=100)
    requested_listing_count: int = Field(ge=0, le=100)
    created_work_count: int = Field(ge=0, le=100)
    work_identifiers: tuple[str, ...] = Field(max_length=100)
    listing_identifiers: tuple[Annotated[str, Field(pattern=LISTING_IDENTIFIER_PATTERN)], ...] = (
        Field(max_length=100)
    )
    next_cursor: str | None
    has_more: bool = False
    cached_origin_available: bool
    count_scope: str = (
        "This page of workspace membership or frozen batch members, filtered by current status; "
        "review dispositions and active claims do not restrict route refreshes."
    )

    @model_validator(mode="after")
    def continuation(self) -> "WorkspaceRouteRefreshResult":
        object.__setattr__(self, "has_more", self.next_cursor is not None)
        return self


class WorkspaceRouteRefreshReceipt(StrictModel):
    request_sha256: str = Field(pattern=r"^[a-f0-9]{64}$")
    scope_sha256: str = Field(pattern=r"^[a-f0-9]{64}$")
    as_of_completion_sequence: int = Field(ge=0)
    maximum_object_rowid: int = Field(ge=0)
    search_run_record_identifiers: tuple[str, ...]
    after_listing_identifier: str = ""
    result: WorkspaceRouteRefreshResult


def workspace_route_refresh_receipt_identifier(request_identifier: str) -> str:
    return str(uuid5(NAMESPACE_URL, "carl:travel:workspace-route-refresh:" + request_identifier))


def _component_marker(*_args: object, **_kwargs: object) -> None:
    """Identify local route-request publication provenance."""


def workspace_route_refresh_component() -> Component:
    return Component(REQUEST_WORKSPACE_ROUTE_REFRESH, 1, _component_marker)


WORKSPACE_ROUTE_BACKFILL_WORK_KIND = ("carl", "travel", "workspace_route_backfill")
WORKSPACE_ROUTE_BACKFILL = ComponentId(("carl", "travel", "workspace_route_backfill"))
# Let a refresh-all's sibling track refreshes share one backfill.
WORKSPACE_ROUTE_BACKFILL_DELAY_NS = 60_000_000_000


class WorkspaceRouteBackfillPayload(StrictModel):
    """Route current workspace members that have no retained estimate at all."""

    workspace_record_identifier: str = Field(min_length=1)
    request_identifier: str = Field(min_length=1, max_length=100)


def workspace_route_backfill_work(
    *, identifier: str, payload: WorkspaceRouteBackfillPayload, not_before_utc_ns: int
) -> WorkDefinition:
    return WorkDefinition(
        identifier=identifier,
        kind=WORKSPACE_ROUTE_BACKFILL_WORK_KIND,
        payload_schema_version=1,
        payload=payload.model_dump(mode="json"),
        deduplication_identity=("workspace_route_backfill", payload.workspace_record_identifier),
        not_before_utc_ns=not_before_utc_ns,
        scopes=(
            SchedulingScope(kind=SchedulingScopeKind.OVERALL, identity=()),
            SchedulingScope(
                kind=SchedulingScopeKind.WORK_KIND, identity=WORKSPACE_ROUTE_BACKFILL_WORK_KIND
            ),
        ),
    )


def workspace_route_backfill_component() -> Component:
    return Component(WORKSPACE_ROUTE_BACKFILL, 1, _component_marker)
