"""Response-only compact review views; stored evidence and claim semantics stay intact."""

import hashlib
import json
from collections.abc import Mapping
from typing import Literal, cast

from pydantic import ConfigDict, Field, RootModel

from carl.core.composed_projection import (
    ComposedAnalysis,
    ComposedListingProjection,
    ProjectionRevision,
    ScalarFieldChange,
    ScalarFieldName,
)
from carl.core.ebay import EbayListingState
from carl.core.marketplace_search import Marketplace
from carl.core.models import JsonValue, StrictModel
from carl.core.review_response_pages import PagedReviewBatchAcquisition
from carl.core.review_workspace import (
    ListingReviewRecord,
    MissingRouteEstimate,
    ProjectionRevisionComponent,
    ReviewBatchAcquisition,
    ReviewBatchItem,
    ReviewClaimLease,
    ReviewStalenessPolicy,
    ReviewState,
    ReviewWorkspace,
    WorkspaceListingReview,
    WorkspaceListingSummary,
    WorkspaceProductGuideBinding,
)
from carl.core.work import WorkState


class CompactWorkspaceSearchTrack(StrictModel):
    """Track discovery fields without acquisition or provenance identifiers."""

    track_identifier: str = Field(min_length=1)
    query: str = Field(min_length=1)
    marketplace: Marketplace | None
    listing_state: EbayListingState | None
    enabled: bool
    search_specification_version: int = Field(ge=1)
    latest_refresh_work_state: WorkState | None


class CompactReviewWorkspace(StrictModel):
    record_identifier: str = Field(min_length=1)
    name: str = Field(min_length=1)
    search_run_record_identifier: str = Field(min_length=1)
    product_guide_record_identifier: str | None
    staleness_policy: ReviewStalenessPolicy
    created_at_utc: str
    archived: bool
    search_tracks: tuple[CompactWorkspaceSearchTrack, ...]
    product_guide_bindings: tuple[WorkspaceProductGuideBinding, ...]
    default_product_guide_binding_identifier: str | None


def compact_review_workspace(workspace: ReviewWorkspace) -> CompactReviewWorkspace:
    """Keep track identities and versions for exact workspace drill-down."""

    return CompactReviewWorkspace.model_validate(
        {
            **workspace.model_dump(mode="python", exclude={"search_tracks"}),
            "search_tracks": tuple(
                CompactWorkspaceSearchTrack(
                    track_identifier=track.track_identifier,
                    query=track.query,
                    marketplace=track.marketplace,
                    listing_state=track.listing_state,
                    enabled=track.enabled,
                    search_specification_version=track.search_specification_version,
                    latest_refresh_work_state=track.latest_refresh_work_state,
                )
                for track in workspace.search_tracks
            ),
        }
    )


def analysis_claude_details(value: JsonValue, *, include_details: bool = False) -> JsonValue:
    """Keep invocation and usage diagnostics behind the explicit details option."""

    if include_details or not isinstance(value, dict):
        return value
    return {
        key: item
        for key, item in cast(dict[str, JsonValue], value).items()
        if key not in {"argv", "output_metadata", "modelUsage"}
    }


class CompactGalleryImage(StrictModel):
    gallery_order: int = Field(ge=0)
    original_url: str
    photo_identifier: str | None
    image_result_record_identifier: str | None
    image_artifact_identifier: str | None
    download_state: str
    width: int | None = Field(default=None, gt=0)
    height: int | None = Field(default=None, gt=0)


class CompactGallery(StrictModel):
    referenced_image_count: int = Field(ge=0)
    saved_image_count: int = Field(ge=0)
    images: tuple[CompactGalleryImage, ...] = Field(max_length=100)
    images_truncated: bool
    reference_set_truncated: bool


class CompactListingAnalysis(ComposedAnalysis):
    text: str | None = None
    text_truncated: bool = False


class CompactReviewProjection(WorkspaceListingSummary):
    as_of_completion_sequence: int = Field(ge=0)
    projection_revision: ProjectionRevision
    description: JsonValue
    seller_reference: str | None
    gallery: CompactGallery | None = Field(default=None, exclude_if=lambda value: value is None)
    analyses: tuple[CompactListingAnalysis, ...] | None = Field(
        default=None, max_length=20, exclude_if=lambda value: value is None
    )
    analyses_truncated: bool | None = Field(default=None, exclude_if=lambda value: value is None)


class CompactReviewItem(StrictModel):
    projection: CompactReviewProjection
    review_state: ReviewState
    prior_review: ListingReviewRecord | None
    changed_components: tuple[ProjectionRevisionComponent, ...]
    scalar_field_changes: tuple[ScalarFieldChange, ...]
    scalar_comparison_available: bool


class CompactWorkspaceListingReview(StrictModel):
    listing: CompactReviewItem
    sellers: dict[str, JsonValue]


class CompactReviewBatch(StrictModel):
    record_identifier: str
    workspace_record_identifier: str
    created_at_utc: str
    items: tuple[CompactReviewItem, ...] = Field(max_length=100)
    next_cursor: str | None
    scanned_page_count: int
    has_more: bool = False
    scan_stop_reason: Literal["batch_full", "scan_limit", "exhausted"] | None = None
    concurrently_claimed_count: int = Field(default=0, ge=0)
    travel_estimate_missing_count: int = Field(default=0, ge=0)
    travel_estimate_unavailable_count: int = Field(default=0, ge=0)
    travel_estimate_included_unknown_count: int = Field(default=0, ge=0)
    route_refresh_required: bool = False
    travel_refresh_hint: str | None = None
    travel_refresh_listing_identifiers: tuple[str, ...] = Field(default=(), max_length=100)
    travel_refresh_listings_truncated: bool = False
    travel_refresh_next_cursor: str | None = Field(
        default=None, exclude_if=lambda value: value is None
    )


class CompactReviewBatchAcquisition(StrictModel):
    batch: CompactReviewBatch
    lease: ReviewClaimLease | None
    sellers: dict[str, JsonValue]
    has_more: bool = False


class WorkspaceListingResponse(RootModel[WorkspaceListingReview | CompactWorkspaceListingReview]):
    """Keep both response variants as top-level objects on the MCP wire."""

    model_config = ConfigDict(json_schema_extra={"type": "object"})


class ReviewBatchAcquisitionResponse(
    RootModel[ReviewBatchAcquisition | PagedReviewBatchAcquisition]
):
    model_config = ConfigDict(json_schema_extra={"type": "object"})


def _compact_seller(value: JsonValue) -> JsonValue:
    """Drop seller image payloads from response summaries, preserving full evidence."""

    if isinstance(value, dict):
        return {
            key: _compact_seller(item)
            for key, item in cast(dict[str, JsonValue], value).items()
            if not any(
                marker in key.replace("_", "").replace("-", "").casefold()
                for marker in ("profilepic", "profilephoto", "profileimage", "avatar", "thumbnail")
            )
        }
    if isinstance(value, list):
        return [_compact_seller(item) for item in cast(list[JsonValue], value)]
    return value


def _seller_reference(value: JsonValue, sellers: dict[str, JsonValue]) -> str | None:
    if value is None:
        return None
    value = _compact_seller(value)
    # Seller payloads need not contain a stable marketplace profile identifier.
    reference = hashlib.sha256(
        json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode()
    ).hexdigest()
    sellers.setdefault(reference, value)
    return reference


def _compact_item(
    projection: ComposedListingProjection,
    review: ReviewBatchItem | WorkspaceListingReview,
    sellers: dict[str, JsonValue],
    *,
    include_gallery: bool = False,
    include_analyses: bool = False,
    analysis_texts: Mapping[str, str | None] | None = None,
    travel_included: bool = False,
) -> CompactReviewItem:
    def value(name: str) -> JsonValue:
        field = getattr(projection, name)
        return None if field is None else field.value

    changes = tuple(
        change.model_copy(
            update={
                "previous_value": (
                    None
                    if change.previous_value is None
                    else {"seller_reference": _seller_reference(change.previous_value, sellers)}
                ),
                "current_value": (
                    None
                    if change.current_value is None
                    else {"seller_reference": _seller_reference(change.current_value, sellers)}
                ),
            }
        )
        if change.field is ScalarFieldName.SELLER
        else change
        for change in review.scalar_field_changes
    )
    gallery = projection.gallery
    compact_projection = CompactReviewProjection(
        listing_identifier=projection.listing_identifier,
        canonical_source_url=projection.canonical_source_url,
        as_of_completion_sequence=projection.as_of_completion_sequence,
        projection_revision=projection.projection_revision,
        projection_revision_sha256=projection.projection_revision.aggregate_sha256,
        status=projection.status.value,
        title=value("title"),
        price=value("price"),
        location=value("location"),
        condition=value("condition"),
        shipping=value("shipping"),
        last_sale=value("last_sale"),
        description=value("description"),
        seller_reference=_seller_reference(value("seller"), sellers),
        preview_image_url=(
            None
            if projection.preview_image is None
            else projection.preview_image.descriptor.original_url
        ),
        description_available=projection.description is not None,
        seller_available=projection.seller is not None,
        referenced_image_count=None if gallery is None else gallery.referenced_image_count,
        saved_image_count=None if gallery is None else gallery.saved_image_count,
        analysis_available=bool(projection.analyses) or projection.analyses_truncated,
        warnings=projection.warnings,
        route_estimate=(
            MissingRouteEstimate()
            if projection.route_estimate is None and travel_included
            else projection.route_estimate
        ),
        analyses=(
            tuple(
                _compact_analysis(
                    analysis,
                    None
                    if analysis_texts is None
                    else analysis_texts.get(analysis.descriptor.analysis_record_identifier),
                )
                for analysis in projection.analyses
            )
            if include_analyses
            else None
        ),
        analyses_truncated=projection.analyses_truncated if include_analyses else None,
        gallery=(
            CompactGallery(
                referenced_image_count=gallery.referenced_image_count,
                saved_image_count=gallery.saved_image_count,
                images=tuple(
                    CompactGalleryImage.model_validate(
                        image.descriptor.model_dump(
                            include={
                                "gallery_order",
                                "original_url",
                                "photo_identifier",
                                "image_result_record_identifier",
                                "image_artifact_identifier",
                                "download_state",
                                "width",
                                "height",
                            }
                        )
                    )
                    for image in gallery.images
                ),
                images_truncated=gallery.images_truncated,
                reference_set_truncated=gallery.reference_set_truncated,
            )
            if include_gallery and gallery is not None
            else None
        ),
    )
    return CompactReviewItem(
        projection=compact_projection,
        review_state=review.review_state,
        prior_review=(
            None
            if review.prior_review is None
            else review.prior_review.model_copy(update={"scalar_fields_snapshot": None})
        ),
        changed_components=review.changed_components,
        scalar_field_changes=changes,
        scalar_comparison_available=review.scalar_comparison_available,
    )


def _compact_analysis(analysis: ComposedAnalysis, text: str | None) -> CompactListingAnalysis:
    encoded = b"" if text is None else text.encode("utf-8")
    truncated = len(encoded) > 8_192
    return CompactListingAnalysis(
        descriptor=analysis.descriptor,
        applicability=analysis.applicability,
        applicability_reasons=analysis.applicability_reasons,
        text=encoded[:8_189].decode("utf-8", errors="ignore") + "…" if truncated else text,
        text_truncated=truncated,
    )


def compact_workspace_listing(
    listing: WorkspaceListingReview,
    *,
    analysis_texts: Mapping[str, str | None] | None = None,
) -> CompactWorkspaceListingReview:
    sellers: dict[str, JsonValue] = {}
    item = _compact_item(
        listing,
        listing,
        sellers,
        include_gallery=True,
        include_analyses=True,
        analysis_texts=analysis_texts,
    )
    return CompactWorkspaceListingReview(listing=item, sellers=sellers)


def compact_review_acquisition(
    acquisition: ReviewBatchAcquisition,
) -> CompactReviewBatchAcquisition:
    sellers: dict[str, JsonValue] = {}
    batch = acquisition.batch
    items = tuple(
        _compact_item(item.projection, item, sellers, travel_included=batch.travel_included)
        for item in batch.items
    )
    return CompactReviewBatchAcquisition(
        batch=CompactReviewBatch(
            record_identifier=batch.record_identifier,
            workspace_record_identifier=batch.workspace_record_identifier,
            created_at_utc=batch.created_at_utc,
            items=items,
            next_cursor=batch.next_cursor,
            scanned_page_count=batch.scanned_page_count,
            has_more=batch.next_cursor is not None,
            scan_stop_reason=batch.scan_stop_reason,
            concurrently_claimed_count=batch.concurrently_claimed_count,
            travel_estimate_missing_count=batch.travel_estimate_missing_count,
            travel_estimate_unavailable_count=batch.travel_estimate_unavailable_count,
            travel_estimate_included_unknown_count=batch.travel_estimate_included_unknown_count,
            route_refresh_required=batch.route_refresh_required,
            travel_refresh_hint=batch.travel_refresh_hint,
            travel_refresh_listing_identifiers=batch.travel_refresh_listing_identifiers,
            travel_refresh_listings_truncated=batch.travel_refresh_listings_truncated,
            travel_refresh_next_cursor=batch.travel_refresh_next_cursor,
        ),
        lease=acquisition.lease,
        sellers=sellers,
        has_more=batch.next_cursor is not None,
    )
