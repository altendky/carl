"""Byte-bounded views of immutable review batches without changing their claims."""

from __future__ import annotations

import base64
import hashlib
import json
from collections import Counter
from collections.abc import Callable
from typing import Literal

from pydantic import Field, model_validator

from carl.core.composed_projection import ListingStatus, ScalarFieldName
from carl.core.listing_identity import LISTING_IDENTIFIER_PATTERN
from carl.core.models import JsonValue, StrictModel
from carl.core.review_errors import ReviewInputError
from carl.core.review_workspace import (
    ProjectionRevisionComponent,
    ReviewBatch,
    ReviewBatchAcquisition,
    ReviewBatchItem,
    ReviewClaimLease,
    ReviewDisposition,
    ReviewState,
)

REVIEW_RESPONSE_PAGE_BYTE_BUDGET = 9_000
REVIEW_RESPONSE_PAGE_DEFAULT_LIMIT = 10
REVIEW_RESPONSE_PAGE_MAXIMUM_LIMIT = 10
WORKSPACE_BATCH_CURSOR_PREFIX = "batch:"
TRAVEL_BATCH_CURSOR_PREFIX = "travel-batch:"


class GetReviewBatchPageRequest(StrictModel):
    batch_record_identifier: str = Field(min_length=1)
    limit: int = Field(default=REVIEW_RESPONSE_PAGE_DEFAULT_LIMIT, ge=1, le=10)
    cursor: str | None = Field(default=None, max_length=2_048)


class GetReviewBatchItemRequest(StrictModel):
    batch_record_identifier: str = Field(min_length=1)
    listing_identifier: str = Field(pattern=LISTING_IDENTIFIER_PATTERN)


class ProjectionRevisionSummary(StrictModel):
    """Stable identity for browsing; full revision components are on the frozen item."""

    aggregate_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")


class ReviewBatchRouteSummary(StrictModel):
    """Browsing metrics; the frozen batch item retains full route provenance."""

    status: Literal["ready", "unavailable", "missing"] = Field(
        description="missing: no current retained estimate for the current origin and listing location; request_workspace_route_refresh can queue one."
    )
    distance_meters: float | None = Field(default=None, exclude_if=lambda value: value is None)
    duration_seconds: float | None = Field(default=None, exclude_if=lambda value: value is None)
    unavailable_reason: str | None = Field(default=None, exclude_if=lambda value: value is None)


class ReviewBatchProjectionSummary(StrictModel):
    listing_identifier: str
    canonical_source_url: str
    as_of_completion_sequence: int = Field(ge=0)
    projection_revision: ProjectionRevisionSummary
    status: ListingStatus
    title: JsonValue = Field(default=None, exclude_if=lambda value: value is None)
    price: JsonValue = Field(default=None, exclude_if=lambda value: value is None)
    location: JsonValue = Field(default=None, exclude_if=lambda value: value is None)
    condition: JsonValue = Field(default=None, exclude_if=lambda value: value is None)
    shipping: JsonValue = Field(default=None, exclude_if=lambda value: value is None)
    last_sale: JsonValue = Field(default=None, exclude_if=lambda value: value is None)
    description_available: bool = Field(default=False, exclude_if=lambda value: not value)
    seller_available: bool = Field(default=False, exclude_if=lambda value: not value)
    referenced_image_count: int | None = Field(default=None, exclude_if=lambda value: value is None)
    saved_image_count: int | None = Field(default=None, exclude_if=lambda value: value is None)
    analysis_available: bool = Field(default=False, exclude_if=lambda value: not value)
    warning_count: int = Field(default=0, ge=0, exclude_if=lambda value: not value)
    truncated_fields: tuple[ScalarFieldName, ...] = Field(
        default=(), exclude_if=lambda value: not value
    )
    route_estimate: ReviewBatchRouteSummary | None = Field(
        default=None, exclude_if=lambda value: value is None
    )


class ReviewBatchItemSummary(StrictModel):
    projection: ReviewBatchProjectionSummary
    review_state: ReviewState
    prior_review_record_identifier: str | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    prior_disposition: ReviewDisposition | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    prior_note_available: bool = Field(default=False, exclude_if=lambda value: not value)
    changed_components: tuple[ProjectionRevisionComponent, ...] = Field(
        default=(), exclude_if=lambda value: not value
    )
    scalar_fields_changed: tuple[ScalarFieldName, ...] = Field(
        default=(), exclude_if=lambda value: not value
    )
    scalar_comparison_available: bool = Field(default=False, exclude_if=lambda value: not value)


class ReviewBatchPage(StrictModel):
    record_identifier: str
    workspace_record_identifier: str
    created_at_utc: str
    total_items: int = Field(ge=0, le=100)
    offset: int = Field(ge=0, le=100)
    returned_items: int = Field(ge=0, le=10)
    items: tuple[ReviewBatchItemSummary, ...] = Field(max_length=10)
    has_more: bool = Field(
        description="More items remain in this frozen batch; workspace_has_more describes subsequent workspace batches."
    )
    next_cursor: str | None
    workspace_next_cursor: str | None = Field(
        description="Durable continuation for a later workspace batch; pass as acquire_review_batch.cursor."
    )
    scanned_page_count: int = Field(ge=1)
    workspace_has_more: bool = Field(default=False, exclude_if=lambda value: not value)
    scan_stop_reason: Literal["batch_full", "scan_limit", "exhausted"] | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    concurrently_claimed_count: int = Field(
        default=0,
        ge=0,
        exclude_if=lambda value: not value,
        description="Scanned candidates another reviewer claimed while this batch was being acquired, even after retries; they are omitted from items. Continue with the workspace cursor.",
    )
    travel_estimate_missing_count: int = Field(
        default=0,
        ge=0,
        description="Missing or expired routes that a strict travel filter (include_unknown=false) excluded among scanned status/price-matching candidates before review-state and claim filtering, including zero; can include reviewed or claimed listings. Always zero with include_unknown=true; see travel_estimate_included_unknown_count. Not a workspace-wide total or eligible-item count.",
    )
    travel_estimate_unavailable_count: int = Field(
        default=0, ge=0, exclude_if=lambda value: not value
    )
    travel_estimate_included_unknown_count: int = Field(
        default=0,
        ge=0,
        description="Batch items without a ready route that an active travel filter admitted only through include_unknown=true, including zero; the distance/duration filter did not judge them.",
    )
    route_refresh_required: bool = Field(default=False, exclude_if=lambda value: not value)
    travel_refresh_hint: str | None = Field(default=None, exclude_if=lambda value: value is None)
    travel_refresh_listing_identifiers: tuple[str, ...] = Field(
        default=(), max_length=100, exclude_if=lambda value: not value
    )
    travel_refresh_listings_truncated: bool = Field(
        default=False, exclude_if=lambda value: not value
    )
    travel_refresh_next_cursor: str | None = Field(
        default=None,
        exclude_if=lambda value: value is None,
        description="Durable route-refresh continuation; pass as acquire_review_batch.cursor with the same travel filters and a new request_identifier.",
    )
    status_counts: dict[ListingStatus, int]
    review_state_counts: dict[ReviewState, int]
    response_bytes: int = Field(default=0, ge=0)
    response_byte_budget: int = Field(default=REVIEW_RESPONSE_PAGE_BYTE_BUDGET, ge=2_048)

    @model_validator(mode="after")
    def validate_page(self) -> ReviewBatchPage:
        if (
            self.returned_items != len(self.items)
            or self.offset + len(self.items) > self.total_items
        ):
            raise ValueError("Review batch page counts do not match its items")
        if (self.next_cursor is not None) != (self.offset + len(self.items) < self.total_items):
            raise ValueError("Review batch page cursor does not match its remaining items")
        if self.has_more != (self.next_cursor is not None):
            raise ValueError("Review batch page continuation metadata disagrees")
        object.__setattr__(self, "workspace_has_more", self.workspace_next_cursor is not None)
        return self


class PagedReviewBatchAcquisition(StrictModel):
    batch: ReviewBatchPage
    lease: ReviewClaimLease | None
    has_more: bool
    response_bytes: int = Field(default=0, ge=0)
    response_byte_budget: int = Field(default=REVIEW_RESPONSE_PAGE_BYTE_BUDGET, ge=2_048)


class _ReviewBatchCursor(StrictModel):
    version: Literal[1] = 1
    batch_record_identifier: str
    batch_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    offset: int = Field(ge=0, le=100)


def workspace_batch_cursor(batch: ReviewBatch) -> str | None:
    """Reference the immutable batch's retained workspace continuation."""

    return (
        None
        if batch.next_cursor is None
        else f"{WORKSPACE_BATCH_CURSOR_PREFIX}{batch.record_identifier}"
    )


def workspace_batch_cursor_record_identifier(cursor: str | None) -> str | None:
    """Recognize durable references while leaving legacy raw cursors untouched."""

    if cursor is None or not cursor.startswith(WORKSPACE_BATCH_CURSOR_PREFIX):
        return None
    identifier = cursor.removeprefix(WORKSPACE_BATCH_CURSOR_PREFIX)
    if (
        not identifier
        or len(identifier) > 512
        or any(
            character.isspace() or ord(character) < 32 or ord(character) == 127
            for character in identifier
        )
    ):
        raise ReviewInputError("Workspace batch cursor reference is malformed")
    return identifier


def travel_batch_cursor(batch: ReviewBatch) -> str | None:
    """Reference retained route suggestions without repeating workspace ancestry."""

    return (
        None
        if batch.travel_refresh_next_cursor is None
        else f"{TRAVEL_BATCH_CURSOR_PREFIX}{batch.record_identifier}"
    )


def travel_batch_cursor_record_identifier(cursor: str | None) -> str | None:
    """Validate a durable route-suggestion reference without changing legacy cursors."""

    if cursor is None or not cursor.startswith(TRAVEL_BATCH_CURSOR_PREFIX):
        return None
    identifier = cursor.removeprefix(TRAVEL_BATCH_CURSOR_PREFIX)
    if (
        not identifier
        or len(identifier) > 512
        or any(
            character.isspace() or ord(character) < 32 or ord(character) == 127
            for character in identifier
        )
    ):
        raise ReviewInputError("Review batch travel continuation reference is malformed")
    return identifier


def _encoded_size(value: StrictModel) -> int:
    return len(value.model_dump_json().encode("utf-8"))


def _measure_page(page: ReviewBatchPage) -> ReviewBatchPage:
    for _ in range(8):
        size = _encoded_size(page)
        if page.response_bytes == size:
            return page
        page = page.model_copy(update={"response_bytes": size})
    raise ValueError("Review batch response size did not converge")


def _acquisition_response(
    page: ReviewBatchPage, lease: ReviewClaimLease | None, byte_budget: int
) -> PagedReviewBatchAcquisition:
    response = PagedReviewBatchAcquisition(
        batch=page,
        lease=lease,
        has_more=page.has_more or page.workspace_next_cursor is not None,
        response_byte_budget=byte_budget,
    )
    for _ in range(8):
        size = _encoded_size(response)
        if response.response_bytes == size:
            return response
        response = response.model_copy(update={"response_bytes": size})
    raise ValueError("Review batch acquisition response size did not converge")


def _batch_identity(batch: ReviewBatch) -> str:
    identity = [
        [
            item.projection.listing_identifier,
            item.projection.projection_revision.model_dump(mode="json"),
        ]
        for item in batch.items
    ]
    return hashlib.sha256(
        json.dumps(identity, ensure_ascii=False, separators=(",", ":"), sort_keys=True).encode(
            "utf-8"
        )
    ).hexdigest()


def _cursor(batch: ReviewBatch, identity: str, offset: int) -> str:
    value = _ReviewBatchCursor(
        batch_record_identifier=batch.record_identifier, batch_sha256=identity, offset=offset
    )
    return base64.urlsafe_b64encode(value.model_dump_json().encode("utf-8")).decode().rstrip("=")


def _offset(batch: ReviewBatch, identity: str, cursor: str | None) -> int:
    if cursor is None:
        return 0
    if not cursor or len(cursor) > 2_048:
        raise ValueError("Review batch cursor is malformed")
    try:
        content = base64.b64decode(cursor + "=" * (-len(cursor) % 4), altchars=b"-_", validate=True)
        decoded = _ReviewBatchCursor.model_validate_json(content)
    except ValueError as error:
        raise ValueError("Review batch cursor is malformed") from error
    if (
        decoded.batch_record_identifier != batch.record_identifier
        or decoded.batch_sha256 != identity
    ):
        raise ValueError("Review batch cursor belongs to a different batch or revision")
    if decoded.offset > len(batch.items):
        raise ValueError("Review batch cursor lies beyond the batch")
    return decoded.offset


def _bounded_value(value: JsonValue, byte_limit: int) -> tuple[JsonValue, bool]:
    encoded = json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    if len(encoded) <= byte_limit:
        return value, False
    if isinstance(value, str):
        # Encode the candidate as JSON as well: quotes/control characters may
        # occupy several bytes on the wire despite having short UTF-8 text.
        shortened = value[:byte_limit]
        while len(json.dumps(shortened + "…", ensure_ascii=False).encode("utf-8")) > byte_limit:
            shortened = shortened[: max(0, len(shortened) - max(1, len(shortened) // 8))]
        return shortened + "…", True
    return None, True


def _item_summary(
    item: ReviewBatchItem, *, travel_included: bool, minimal: bool = False
) -> ReviewBatchItemSummary:
    projection = item.projection
    values: dict[str, JsonValue] = {}
    truncated: list[ScalarFieldName] = []
    for name, limit in (
        (ScalarFieldName.TITLE, 256),
        (ScalarFieldName.PRICE, 192),
        (ScalarFieldName.LOCATION, 128),
        (ScalarFieldName.CONDITION, 128),
        (ScalarFieldName.SHIPPING, 128),
        (ScalarFieldName.LAST_SALE, 256),
    ):
        field = getattr(projection, name.value)
        value = None if field is None else field.value
        bounded, changed = (None, value is not None) if minimal else _bounded_value(value, limit)
        values[name.value] = bounded
        if changed:
            truncated.append(name)
    gallery = projection.gallery
    prior = item.prior_review
    return ReviewBatchItemSummary(
        projection=ReviewBatchProjectionSummary(
            listing_identifier=projection.listing_identifier,
            canonical_source_url=projection.canonical_source_url,
            as_of_completion_sequence=projection.as_of_completion_sequence,
            projection_revision=ProjectionRevisionSummary(
                aggregate_sha256=projection.projection_revision.aggregate_sha256
            ),
            status=projection.status.value,
            title=values["title"],
            price=values["price"],
            location=values["location"],
            condition=values["condition"],
            shipping=values["shipping"],
            last_sale=values["last_sale"],
            description_available=projection.description is not None,
            seller_available=projection.seller is not None,
            referenced_image_count=None if gallery is None else gallery.referenced_image_count,
            saved_image_count=None if gallery is None else gallery.saved_image_count,
            analysis_available=bool(projection.analyses) or projection.analyses_truncated,
            warning_count=len(projection.warnings),
            route_estimate=(
                (ReviewBatchRouteSummary(status="missing") if travel_included else None)
                if projection.route_estimate is None
                else ReviewBatchRouteSummary(
                    status=projection.route_estimate.status,
                    distance_meters=projection.route_estimate.distance_meters,
                    duration_seconds=projection.route_estimate.duration_seconds,
                    unavailable_reason=projection.route_estimate.unavailable_reason,
                )
            ),
            truncated_fields=tuple(truncated),
        ),
        review_state=item.review_state,
        prior_review_record_identifier=None if prior is None else prior.record_identifier,
        prior_disposition=None if prior is None else prior.disposition,
        prior_note_available=prior is not None and prior.note is not None,
        changed_components=item.changed_components,
        scalar_fields_changed=tuple(
            dict.fromkeys(change.field for change in item.scalar_field_changes)
        ),
        scalar_comparison_available=item.scalar_comparison_available,
    )


def _build_page(
    batch: ReviewBatch,
    *,
    limit: int,
    cursor: str | None,
    byte_budget: int,
    response_size: Callable[[ReviewBatchPage], int],
) -> ReviewBatchPage:
    if not 1 <= limit <= REVIEW_RESPONSE_PAGE_MAXIMUM_LIMIT:
        raise ValueError("Review batch page limit must be between one and ten")
    if byte_budget < 2_048:
        raise ValueError("Review batch page byte budget must be at least 2048")
    identity = _batch_identity(batch)
    offset = _offset(batch, identity, cursor)

    def page(items: tuple[ReviewBatchItemSummary, ...]) -> ReviewBatchPage:
        next_offset = offset + len(items)
        return _measure_page(
            ReviewBatchPage(
                record_identifier=batch.record_identifier,
                workspace_record_identifier=batch.workspace_record_identifier,
                created_at_utc=batch.created_at_utc,
                total_items=len(batch.items),
                offset=offset,
                returned_items=len(items),
                items=items,
                has_more=next_offset < len(batch.items),
                next_cursor=_cursor(batch, identity, next_offset)
                if next_offset < len(batch.items)
                else None,
                workspace_next_cursor=workspace_batch_cursor(batch),
                scanned_page_count=batch.scanned_page_count,
                workspace_has_more=batch.next_cursor is not None,
                scan_stop_reason=batch.scan_stop_reason,
                concurrently_claimed_count=batch.concurrently_claimed_count,
                travel_estimate_missing_count=batch.travel_estimate_missing_count,
                travel_estimate_unavailable_count=batch.travel_estimate_unavailable_count,
                travel_estimate_included_unknown_count=batch.travel_estimate_included_unknown_count,
                route_refresh_required=batch.route_refresh_required,
                travel_refresh_hint=batch.travel_refresh_hint,
                travel_refresh_listing_identifiers=batch.travel_refresh_listing_identifiers,
                travel_refresh_next_cursor=travel_batch_cursor(batch),
                travel_refresh_listings_truncated=batch.travel_refresh_listings_truncated,
                status_counts=dict(Counter(item.projection.status.value for item in batch.items)),
                review_state_counts=dict(Counter(item.review_state for item in batch.items)),
                response_byte_budget=byte_budget,
            )
        )

    items: tuple[ReviewBatchItemSummary, ...] = ()
    for item in batch.items[offset : offset + limit]:
        candidate = _item_summary(item, travel_included=batch.travel_included)
        if response_size(page((*items, candidate))) > byte_budget:
            if items:
                break
            candidate = _item_summary(item, travel_included=batch.travel_included, minimal=True)
            if response_size(page((candidate,))) > byte_budget:
                raise ValueError(
                    "Review batch item identity and claim metadata exceed the response byte budget"
                )
        items = (*items, candidate)
    result = page(items)
    if response_size(result) > byte_budget:
        raise ValueError("Review batch metadata exceeds the response byte budget")
    return result


def review_batch_page(
    batch: ReviewBatch,
    *,
    limit: int = REVIEW_RESPONSE_PAGE_DEFAULT_LIMIT,
    cursor: str | None = None,
    byte_budget: int = REVIEW_RESPONSE_PAGE_BYTE_BUDGET,
) -> ReviewBatchPage:
    """Page original batch indices; changing the limit never skips an item."""

    return _build_page(
        batch, limit=limit, cursor=cursor, byte_budget=byte_budget, response_size=_encoded_size
    )


def paged_review_acquisition(
    acquisition: ReviewBatchAcquisition,
    *,
    limit: int = REVIEW_RESPONSE_PAGE_DEFAULT_LIMIT,
    byte_budget: int = REVIEW_RESPONSE_PAGE_BYTE_BUDGET,
) -> PagedReviewBatchAcquisition:
    """Return the first page while preserving the exact lease for the full batch."""

    page = _build_page(
        acquisition.batch,
        limit=limit,
        cursor=None,
        byte_budget=byte_budget,
        response_size=lambda page: _encoded_size(
            _acquisition_response(page, acquisition.lease, byte_budget)
        ),
    )
    return _acquisition_response(page, acquisition.lease, byte_budget)
