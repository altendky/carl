"""Persistent agent review workspaces, batches, worksets, and snapshots."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Sequence
from typing import Annotated, Literal

from pydantic import Field, field_validator, model_validator
from pydantic.json_schema import SkipJsonSchema

from carl.core.activity import WorkActivity
from carl.core.components import Component, ComponentId, Registry
from carl.core.composed_projection import (
    ComposedListingFilters,
    ComposedListingProjection,
    ListingStatus,
    ProjectionRevision,
    ScalarFieldChange,
    ScalarFieldValues,
    scalar_field_changes,
    scalar_fields_sha256,
)
from carl.core.ebay import EbayListingState
from carl.core.facebook_search import SearchTraversalPolicy, SearchTraversalStrategy
from carl.core.facebook_work import CreateSearchRequest
from carl.core.listing_identity import LISTING_IDENTIFIER_PATTERN, is_listing_identifier
from carl.core.marketplace_search import Marketplace, SearchTargetSpecification
from carl.core.models import JsonStringEnumeration, JsonValue, StrictModel
from carl.core.network_defaults import (
    DEFAULT_DATACENTER_NETWORK_PATH,
    AcquisitionNetworkPath,
    LegacyProtonRoute,
    populate_legacy_proton_paths,
    validate_legacy_proton_paths,
)
from carl.core.travel import TravelEstimate, TravelFilters
from carl.core.work import WorkState
from carl.core.workspace_listing_filters import WorkspaceListingIndexSummary

CREATE_REVIEW_WORKSPACE = ComponentId(("carl", "review", "create", "workspace"))
RENAME_REVIEW_WORKSPACE = ComponentId(("carl", "review", "rename", "workspace"))
SET_REVIEW_WORKSPACE_ARCHIVED = ComponentId(("carl", "review", "set", "workspace_archived"))
ADD_WORKSPACE_PRODUCT_GUIDE = ComponentId(("carl", "review", "add", "workspace_product_guide"))
UPDATE_WORKSPACE_PRODUCT_GUIDE = ComponentId(
    ("carl", "review", "update", "workspace_product_guide")
)
SET_WORKSPACE_DEFAULT_PRODUCT_GUIDE = ComponentId(
    ("carl", "review", "set", "workspace_default_product_guide")
)
SET_PRODUCT_GUIDE_IDENTITY_RETIRED = ComponentId(
    ("carl", "review", "set", "product_guide_identity_retired")
)
CREATE_REVIEW_BATCH = ComponentId(("carl", "review", "create", "batch"))
RECORD_LISTING_REVIEWS = ComponentId(("carl", "review", "record", "listing_reviews"))
RECORD_WORKSPACE_BULK_REVIEW = ComponentId(("carl", "review", "record", "workspace_bulk_review"))
CREATE_REVIEW_WORKSET = ComponentId(("carl", "review", "create", "workset"))
UPDATE_REVIEW_WORKSET = ComponentId(("carl", "review", "update", "workset"))
CREATE_SELECTION_SNAPSHOT = ComponentId(("carl", "review", "create", "selection_snapshot"))
SET_WORKSPACE_SEARCH_TRACK_ENABLED = ComponentId(
    ("carl", "review", "set", "workspace_search_track_enabled")
)
REVISE_WORKSPACE_SEARCH_TRACK = ComponentId(("carl", "review", "revise", "workspace_search_track"))
ACQUIRE_REVIEW_BATCH = ComponentId(("carl", "review", "acquire", "batch"))
RENEW_REVIEW_CLAIM = ComponentId(("carl", "review", "renew", "claim"))
RELEASE_REVIEW_CLAIM = ComponentId(("carl", "review", "release", "claim"))

REVIEW_WORKSPACE_KIND = ("carl", "review", "workspace")
REVIEW_BATCH_KIND = ("carl", "review", "batch")
LISTING_REVIEW_KIND = ("carl", "review", "listing_state")
REVIEW_WORKSET_KIND = ("carl", "review", "workset")
SELECTION_SNAPSHOT_KIND = ("carl", "review", "selection_snapshot")
WORKSPACE_SEARCH_TRACK_STATE_KIND = ("carl", "review", "workspace_search_track_state")
WORKSPACE_SEARCH_TRACK_SPECIFICATION_KIND = (
    "carl",
    "review",
    "workspace_search_track_specification",
)
REVIEW_WORKSPACE_IDENTITY_STATE_KIND = ("carl", "review", "workspace_identity_state")
WORKSPACE_PRODUCT_GUIDE_BINDING_KIND = ("carl", "review", "workspace_product_guide_binding")
WORKSPACE_DEFAULT_PRODUCT_GUIDE_STATE_KIND = (
    "carl",
    "review",
    "workspace_default_product_guide_state",
)
PRODUCT_GUIDE_IDENTITY_STATE_KIND = (
    "carl",
    "review",
    "product_guide_identity_state",
)
MAXIMUM_WORKSET_LISTINGS = 10_000


def _component_marker(*_args: object, **_kwargs: object) -> None:
    """Identify local mutations in provenance; applications perform the actual writes."""


def build_review_workspace_component_registry() -> Registry:
    return Registry(
        tuple(
            Component(identifier, 1, _component_marker)
            for identifier in (
                CREATE_REVIEW_WORKSPACE,
                RENAME_REVIEW_WORKSPACE,
                SET_REVIEW_WORKSPACE_ARCHIVED,
                ADD_WORKSPACE_PRODUCT_GUIDE,
                UPDATE_WORKSPACE_PRODUCT_GUIDE,
                SET_WORKSPACE_DEFAULT_PRODUCT_GUIDE,
                SET_PRODUCT_GUIDE_IDENTITY_RETIRED,
                CREATE_REVIEW_BATCH,
                RECORD_LISTING_REVIEWS,
                RECORD_WORKSPACE_BULK_REVIEW,
                CREATE_REVIEW_WORKSET,
                UPDATE_REVIEW_WORKSET,
                CREATE_SELECTION_SNAPSHOT,
                SET_WORKSPACE_SEARCH_TRACK_ENABLED,
                REVISE_WORKSPACE_SEARCH_TRACK,
                ACQUIRE_REVIEW_BATCH,
                RENEW_REVIEW_CLAIM,
                RELEASE_REVIEW_CLAIM,
            )
        )
    )


class ProjectionRevisionComponent(JsonStringEnumeration):
    STATUS = "status"
    SCALAR_FIELDS = "scalar_fields"
    PREVIEW_IMAGE = "preview_image"
    GALLERY = "gallery"
    ANALYSES = "analyses"
    SEARCH_MEMBERSHIP = "search_membership"


class ReviewDisposition(JsonStringEnumeration):
    PROMISING = "promising"
    REJECTED = "rejected"
    WAITING_FOR_DATA = "waiting_for_data"
    DEFERRED = "deferred"


class ReviewState(JsonStringEnumeration):
    UNREVIEWED = "unreviewed"
    CURRENT = "current"
    STALE = "stale"


class ReviewStalenessPolicy(StrictModel):
    components: Sequence[ProjectionRevisionComponent] = (
        ProjectionRevisionComponent.STATUS,
        ProjectionRevisionComponent.SCALAR_FIELDS,
        ProjectionRevisionComponent.PREVIEW_IMAGE,
        ProjectionRevisionComponent.GALLERY,
        ProjectionRevisionComponent.ANALYSES,
    )

    @field_validator("components")
    @classmethod
    def validate_components(
        cls, value: Sequence[ProjectionRevisionComponent]
    ) -> Sequence[ProjectionRevisionComponent]:
        if not value or len(set(value)) != len(value):
            raise ValueError("Staleness components must be nonempty and unique")
        return value


class CreateReviewWorkspaceRequest(StrictModel):
    name: str = Field(min_length=1, max_length=200)
    search_run_record_identifier: str = Field(min_length=1)
    product_guide_record_identifier: str | None = Field(default=None, min_length=1)
    staleness_policy: ReviewStalenessPolicy = ReviewStalenessPolicy()

    @field_validator("name")
    @classmethod
    def validate_name(cls, value: str) -> str:
        if value != value.strip():
            raise ValueError("Workspace name must be trimmed")
        return value


class ReviewWorkspace(StrictModel):
    record_identifier: str = Field(min_length=1)
    name: str = Field(min_length=1)
    search_run_record_identifier: str = Field(min_length=1)
    product_guide_record_identifier: str | None
    staleness_policy: ReviewStalenessPolicy
    created_at_utc: str
    archived: bool = False
    search_tracks: tuple[WorkspaceSearchTrack, ...] = ()
    product_guide_bindings: tuple[WorkspaceProductGuideBinding, ...] = Field(
        default=(), max_length=20
    )
    default_product_guide_binding_identifier: str | None = Field(default=None, min_length=1)


class RenameReviewWorkspaceRequest(StrictModel):
    workspace_record_identifier: str = Field(min_length=1)
    name: str = Field(min_length=1, max_length=200)

    @field_validator("name")
    @classmethod
    def validate_name(cls, value: str) -> str:
        if value != value.strip():
            raise ValueError("Workspace name must be trimmed")
        return value


class SetReviewWorkspaceArchivedRequest(StrictModel):
    workspace_record_identifier: str = Field(min_length=1)
    archived: bool


class ReviewWorkspaceIdentityStateRecord(StrictModel):
    record_identifier: str = Field(min_length=1)
    workspace_record_identifier: str = Field(min_length=1)
    name: str | None = Field(default=None, min_length=1, max_length=200)
    archived: bool | None = None
    recorded_at_utc: str

    @model_validator(mode="after")
    def validate_change(self) -> ReviewWorkspaceIdentityStateRecord:
        if self.name is None and self.archived is None:
            raise ValueError("A workspace identity state must change at least one field")
        return self


class WorkspaceProductGuideVersionPolicy(JsonStringEnumeration):
    PINNED = "pinned"
    FOLLOW_LATEST = "follow_latest"


class WorkspaceProductGuideBinding(StrictModel):
    binding_identifier: str = Field(min_length=1)
    workspace_record_identifier: str = Field(min_length=1)
    alias: str = Field(min_length=1, max_length=100)
    product_guide_identity: tuple[str, ...] = Field(min_length=1)
    version_policy: WorkspaceProductGuideVersionPolicy
    pinned_product_guide_record_identifier: str | None = Field(default=None, min_length=1)
    resolved_product_guide_record_identifier: str = Field(min_length=1)
    resolved_product_guide_version: int = Field(ge=1)
    enabled: bool = True
    is_default: bool = False


class WorkspaceProductGuideBindingRecord(StrictModel):
    record_identifier: str = Field(min_length=1)
    binding_identifier: str = Field(min_length=1)
    workspace_record_identifier: str = Field(min_length=1)
    alias: str = Field(min_length=1, max_length=100)
    product_guide_identity: tuple[str, ...] = Field(min_length=1)
    version_policy: WorkspaceProductGuideVersionPolicy
    pinned_product_guide_record_identifier: str | None = Field(default=None, min_length=1)
    enabled: bool = True
    recorded_at_utc: str

    @model_validator(mode="after")
    def validate_policy(self) -> WorkspaceProductGuideBindingRecord:
        if (
            self.version_policy is WorkspaceProductGuideVersionPolicy.PINNED
            and self.pinned_product_guide_record_identifier is None
        ):
            raise ValueError("A pinned workspace guide binding requires an exact guide record")
        if (
            self.version_policy is WorkspaceProductGuideVersionPolicy.FOLLOW_LATEST
            and self.pinned_product_guide_record_identifier is not None
        ):
            raise ValueError("A follow-latest workspace guide binding cannot pin a guide record")
        return self


class WorkspaceDefaultProductGuideStateRecord(StrictModel):
    record_identifier: str = Field(min_length=1)
    workspace_record_identifier: str = Field(min_length=1)
    binding_identifier: str | None = Field(default=None, min_length=1)
    recorded_at_utc: str


class AddWorkspaceProductGuideRequest(StrictModel):
    workspace_record_identifier: str = Field(min_length=1)
    product_guide_record_identifier: str = Field(min_length=1)
    alias: str = Field(min_length=1, max_length=100)
    version_policy: WorkspaceProductGuideVersionPolicy = (
        WorkspaceProductGuideVersionPolicy.FOLLOW_LATEST
    )
    make_default: bool = False

    @field_validator("alias")
    @classmethod
    def validate_alias(cls, value: str) -> str:
        if value != value.strip():
            raise ValueError("Workspace product-guide aliases must be trimmed")
        return value


class UpdateWorkspaceProductGuideBindingRequest(StrictModel):
    workspace_record_identifier: str = Field(min_length=1)
    binding_identifier: str = Field(min_length=1)
    alias: str | None = Field(default=None, min_length=1, max_length=100)
    version_policy: WorkspaceProductGuideVersionPolicy | None = None
    product_guide_record_identifier: str | None = Field(default=None, min_length=1)
    enabled: bool | None = None

    @field_validator("alias")
    @classmethod
    def validate_alias(cls, value: str | None) -> str | None:
        if value is not None and value != value.strip():
            raise ValueError("Workspace product-guide aliases must be trimmed")
        return value

    @model_validator(mode="after")
    def validate_change(self) -> UpdateWorkspaceProductGuideBindingRequest:
        if (
            self.alias is None
            and self.version_policy is None
            and self.product_guide_record_identifier is None
            and self.enabled is None
        ):
            raise ValueError("A workspace product-guide update must change at least one field")
        return self


class SetWorkspaceDefaultProductGuideRequest(StrictModel):
    workspace_record_identifier: str = Field(min_length=1)
    binding_identifier: str | None = Field(default=None, min_length=1)


class WorkspaceSearchTrack(StrictModel):
    track_identifier: str = Field(min_length=1)
    query: str = Field(min_length=1)
    marketplace: Marketplace | None = None
    listing_state: EbayListingState | None = None
    creation_work_identifier: str | None = Field(default=None, min_length=1)
    creation_work_state: WorkState | None = None
    origin_search_run_record_identifier: str | None = Field(default=None, min_length=1)
    current_search_run_record_identifier: str | None = Field(default=None, min_length=1)
    latest_refresh_work_identifier: str | None = Field(default=None, min_length=1)
    latest_refresh_work_state: WorkState | None = None
    latest_refresh_search_specification_version: int | None = Field(default=None, ge=1)
    enabled: bool = True
    search_specification: SearchTargetSpecification | None = None
    search_specification_version: int = Field(default=1, ge=1)
    search_specification_record_identifier: str | None = Field(default=None, min_length=1)


class WorkspaceSearchTrackSpecificationRecord(StrictModel):
    record_identifier: str | None = Field(default=None, min_length=1)
    workspace_record_identifier: str = Field(min_length=1)
    track_identifier: str = Field(min_length=1)
    version: int = Field(ge=1)
    search: SearchTargetSpecification
    previous_record_identifier: str | None = Field(default=None, min_length=1)
    recorded_at_utc: str


class ReviseWorkspaceSearchTrackRequest(StrictModel):
    workspace_record_identifier: str = Field(min_length=1)
    track_identifier: str = Field(min_length=1)
    expected_version: int = Field(ge=1)
    search: CreateSearchRequest | SearchTargetSpecification


class SetWorkspaceSearchTrackEnabledRequest(StrictModel):
    workspace_record_identifier: str = Field(min_length=1)
    track_identifier: str = Field(min_length=1)
    enabled: bool


class WorkspaceSearchTrackStateRecord(StrictModel):
    record_identifier: str = Field(min_length=1)
    workspace_record_identifier: str = Field(min_length=1)
    track_identifier: str = Field(min_length=1)
    enabled: bool
    recorded_at_utc: str


class CreateWorkspaceSearchRequest(StrictModel):
    workspace_record_identifier: str = Field(min_length=1)
    search: CreateSearchRequest | SearchTargetSpecification


class CreateWorkspaceSearchResult(StrictModel):
    workspace_record_identifier: str = Field(min_length=1)
    track_identifier: str = Field(min_length=1)
    work_identifier: str = Field(min_length=1)
    created: bool
    state: WorkState


class RetryWorkspaceSearchTrackRequest(StrictModel):
    workspace_record_identifier: str = Field(min_length=1)
    track_identifier: str = Field(min_length=1)
    acquisition_stack: str | None = Field(default=None, pattern=r"^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$")


class RetryWorkspaceSearchTrackResult(StrictModel):
    workspace_record_identifier: str = Field(min_length=1)
    track_identifier: str = Field(min_length=1)
    work_identifier: str = Field(min_length=1)
    previous_attempt_count: int = Field(ge=1)
    state: WorkState


class RequestWorkspaceRefreshRequest(StrictModel):
    workspace_record_identifier: str = Field(min_length=1)
    track_identifier: str | None = Field(default=None, min_length=1)
    traversal: SearchTraversalPolicy | None = None
    traversal_strategy: SearchTraversalStrategy | None = None
    maximum_items: int | None = Field(default=None, ge=1)
    maximum_images: int | None = Field(default=None, ge=1)
    search_network_path: AcquisitionNetworkPath | None = Field(
        default=None, description="Explicit Facebook search route; otherwise use the current spec."
    )
    image_network_path: AcquisitionNetworkPath = Field(
        default=DEFAULT_DATACENTER_NETWORK_PATH,
        description="Gallery acquisition route; defaults directly to Decodo datacenter.",
    )
    proton_route: SkipJsonSchema[LegacyProtonRoute | None] = Field(default=None, exclude=True)
    decodo_route: str = Field(default="carl", min_length=1)
    acquisition_stack: str | None = Field(default=None, min_length=1)
    maximum_pages: int | None = Field(default=None, ge=1, le=20)

    @model_validator(mode="before")
    @classmethod
    def populate_legacy_route(cls, value: object) -> object:
        return populate_legacy_proton_paths(
            value,
            legacy_field="proton_route",
            network_fields=("search_network_path", "image_network_path"),
        )

    @model_validator(mode="after")
    def validate_legacy_route(self) -> RequestWorkspaceRefreshRequest:
        validate_legacy_proton_paths(
            self.proton_route, self.search_network_path, self.image_network_path
        )
        return self

    @property
    def requested_search_network_path(self) -> tuple[str, ...] | None:
        return self.search_network_path

    @property
    def requested_image_network_path(self) -> tuple[str, ...]:
        return self.image_network_path


class RequestWorkspaceRefreshResult(StrictModel):
    workspace_record_identifier: str = Field(min_length=1)
    track_identifier: str = Field(min_length=1)
    work_identifier: str = Field(min_length=1)
    created: bool
    state: WorkState
    base_search_run_record_identifier: str = Field(min_length=1)


class RequestWorkspaceRefreshAllRequest(StrictModel):
    workspace_record_identifier: str = Field(min_length=1)


class WorkspaceTrackRefreshOutcome(StrictModel):
    track_identifier: str = Field(min_length=1)
    status: Literal["queued", "active", "skipped", "failed"]
    work_identifier: str | None = None
    created: bool | None = None
    state: WorkState | None = None
    base_search_run_record_identifier: str | None = None
    reason: str | None = None


class RequestWorkspaceRefreshAllResult(StrictModel):
    workspace_record_identifier: str = Field(min_length=1)
    tracks: tuple[WorkspaceTrackRefreshOutcome, ...]
    work_identifiers: tuple[str, ...]


class ListWorkspaceListingsRequest(StrictModel):
    workspace_record_identifier: str = Field(min_length=1)
    filters: ComposedListingFilters = ComposedListingFilters()
    maximum_search_runs: int = Field(default=100, ge=1, le=100)
    maximum_gallery_images_per_listing: int = Field(
        default=0,
        ge=0,
        le=10,
        deprecated=True,
        description="Accepted for compatibility; index rows omit exact gallery counts. Use get_workspace_listing for gallery evidence.",
    )
    maximum_analyses_per_listing: int = Field(
        default=1,
        ge=0,
        le=5,
        deprecated=True,
        description="Accepted for compatibility; index rows load analysis presence only for an explicit analysis filter. Use get_workspace_listing for analyses.",
    )
    maximum_observations_per_listing: int = Field(default=100, ge=100, le=100)
    maximum_candidate_listings_examined: int = Field(
        default=500,
        ge=1,
        le=10_000,
        description="At most 500 candidates are hydrated per call; larger legacy values are accepted and capped. Follow next_cursor when the scan stops early.",
    )
    page_size: int = Field(default=25, ge=1, le=100)
    cursor: str | None = None
    include_travel: bool = True
    text_query: str | None = Field(
        default=None,
        min_length=1,
        max_length=200,
        description="Literal case-insensitive substring in retained title, location or condition browsing text.",
    )
    location_query: str | None = Field(
        default=None,
        min_length=1,
        max_length=200,
        description="Literal case-insensitive substring in retained location text, combined with other filters.",
    )
    include_preview_images: bool = Field(
        default=False,
        description="Include bounded preview URLs in index rows; exact listing reads retain full galleries.",
    )
    maximum_scan_seconds: float = Field(default=10.0, gt=0, le=30)
    response_byte_budget: int = Field(default=18_000, ge=4_096, le=32_000)

    @field_validator("text_query", "location_query")
    @classmethod
    def validate_index_queries(cls, value: str | None) -> str | None:
        if value is None:
            return None
        value = " ".join(value.split())
        if not value:
            raise ValueError("Listing text filters must contain visible text")
        return value


class MissingRouteEstimate(StrictModel):
    """No current retained route for the current origin and listing location."""

    status: Literal["missing"] = "missing"


class WorkspaceListingSummary(StrictModel):
    """Compact workspace index entry; use get_workspace_listing for evidence."""

    listing_identifier: str = Field(pattern=LISTING_IDENTIFIER_PATTERN)
    canonical_source_url: str = Field(min_length=1)
    status: ListingStatus
    title: JsonValue
    price: JsonValue
    location: JsonValue
    condition: JsonValue = None
    shipping: JsonValue = None
    last_sale: JsonValue = None
    preview_image_url: str | None
    description_available: bool
    seller_available: bool
    referenced_image_count: int | None = Field(default=None, ge=0)
    saved_image_count: int | None = Field(default=None, ge=0)
    analysis_available: bool
    projection_revision_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    warnings: tuple[str, ...] = Field(default=(), max_length=20)
    route_estimate: TravelEstimate | MissingRouteEstimate | None = None


class WorkspaceListingPage(StrictModel):
    as_of_completion_sequence: int = Field(ge=0)
    selected_search_run_record_identifier: str = Field(min_length=1)
    included_ancestry_run_count: int = Field(ge=1)
    older_ancestry_truncated: bool
    examined_candidate_listing_count: int = Field(ge=0, le=10_000)
    candidate_examination_limit_reached: bool
    listings: tuple[WorkspaceListingIndexSummary, ...] = Field(max_length=100)
    next_cursor: str | None
    has_more: bool = False
    scan_stop_reason: (
        Literal["page_full", "candidate_limit", "time_limit", "response_byte_limit", "exhausted"]
        | None
    ) = None
    elapsed_seconds: float = Field(default=0, ge=0)
    response_bytes: int = Field(default=0, ge=0)

    @model_validator(mode="after")
    def derive_listing_continuation(self) -> WorkspaceListingPage:
        object.__setattr__(self, "has_more", self.next_cursor is not None)
        return self


class GetWorkspaceListingRequest(StrictModel):
    workspace_record_identifier: str = Field(min_length=1)
    listing_identifier: str = Field(pattern=LISTING_IDENTIFIER_PATTERN)
    maximum_search_runs: int = Field(default=100, ge=1, le=100)
    maximum_gallery_images: int = Field(default=20, ge=0, le=100)
    maximum_analyses: int = Field(default=10, ge=0, le=20)
    maximum_observations: int = Field(default=100, ge=100, le=100)
    include_travel: bool = True
    compact: bool = Field(
        default=False,
        description="Return scalar values, requested gallery images, and deduplicated sellers without repeated evidence or prior snapshots.",
    )


class ListingReviewRecord(StrictModel):
    record_identifier: str = Field(min_length=1)
    workspace_record_identifier: str = Field(min_length=1)
    batch_record_identifier: str | None = Field(default=None, min_length=1)
    listing_identifier: str = Field(pattern=LISTING_IDENTIFIER_PATTERN)
    projection_revision: ProjectionRevision
    inspected: bool
    disposition: ReviewDisposition | None
    note: str | None = Field(default=None, max_length=4_000)
    recorded_at_utc: str
    scalar_fields_snapshot: ScalarFieldValues | None = None

    @field_validator("note")
    @classmethod
    def validate_note(cls, value: str | None) -> str | None:
        if value is not None and (not value or value != value.strip()):
            raise ValueError("Review notes must be nonempty and trimmed")
        return value


class ReviewProjectionRevisionReference(StrictModel):
    """A compact revision is resolved against an immutable stored review batch."""

    aggregate_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")


class ListingReviewInput(StrictModel):
    listing_identifier: str = Field(pattern=LISTING_IDENTIFIER_PATTERN)
    projection_revision: ProjectionRevision | ReviewProjectionRevisionReference
    inspected: bool = True
    disposition: ReviewDisposition | None = None
    note: str | None = Field(default=None, max_length=4_000)

    @field_validator("note")
    @classmethod
    def validate_note(cls, value: str | None) -> str | None:
        if value is not None and (not value or value != value.strip()):
            raise ValueError("Review notes must be nonempty and trimmed")
        return value

    @model_validator(mode="after")
    def validate_inspection(self) -> ListingReviewInput:
        if not self.inspected:
            raise ValueError("Only listings actually inspected should be recorded")
        return self


class RecordListingReviewsRequest(StrictModel):
    request_identifier: str = Field(min_length=1, max_length=200)
    workspace_record_identifier: str = Field(min_length=1)
    batch_record_identifier: str | None = Field(default=None, min_length=1)
    claim_token: str | None = Field(default=None, min_length=1)
    claim_owner_identifier: str | None = Field(default=None, min_length=1)
    reviews: Sequence[ListingReviewInput] = Field(min_length=1, max_length=100)

    @field_validator("request_identifier")
    @classmethod
    def validate_request_identifier(cls, value: str) -> str:
        if value != value.strip():
            raise ValueError("The request identifier must be trimmed")
        return value

    @field_validator("reviews")
    @classmethod
    def validate_unique_listings(
        cls, value: Sequence[ListingReviewInput]
    ) -> Sequence[ListingReviewInput]:
        identifiers = [review.listing_identifier for review in value]
        if len(set(identifiers)) != len(identifiers):
            raise ValueError("A review request may mention each listing only once")
        return value

    @model_validator(mode="after")
    def validate_claim_fence(self) -> RecordListingReviewsRequest:
        if (
            self.claim_token is not None or self.claim_owner_identifier is not None
        ) and self.batch_record_identifier is None:
            raise ValueError("Claim credentials require a review batch")
        if self.batch_record_identifier is None and any(
            isinstance(review.projection_revision, ReviewProjectionRevisionReference)
            for review in self.reviews
        ):
            raise ValueError("An aggregate-only review revision requires a review batch")
        return self


class RecordListingReviewsResult(StrictModel):
    records: tuple[ListingReviewRecord, ...] = Field(max_length=100)


class ListingReviewReceipt(StrictModel):
    """Acknowledges one recorded review without its stored scalar snapshot."""

    record_identifier: str = Field(min_length=1)
    listing_identifier: str = Field(pattern=LISTING_IDENTIFIER_PATTERN)
    inspected: bool
    disposition: ReviewDisposition | None
    aggregate_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    recorded_at_utc: str


class RecordListingReviewsReceipt(StrictModel):
    """Compact acknowledgement; include_records=true adds full stored records."""

    workspace_record_identifier: str = Field(min_length=1)
    batch_record_identifier: str | None = Field(default=None, min_length=1)
    records: tuple[ListingReviewReceipt, ...] = Field(max_length=100)
    stored_records: tuple[ListingReviewRecord, ...] | None = Field(
        default=None,
        max_length=100,
        exclude_if=lambda value: value is None,
        description="Full stored records, present only with include_records=true.",
    )


def listing_review_receipt(
    result: RecordListingReviewsResult,
    *,
    workspace_record_identifier: str,
    batch_record_identifier: str | None,
    include_records: bool = False,
) -> RecordListingReviewsReceipt:
    return RecordListingReviewsReceipt(
        workspace_record_identifier=workspace_record_identifier,
        batch_record_identifier=batch_record_identifier,
        stored_records=result.records if include_records else None,
        records=tuple(
            ListingReviewReceipt(
                record_identifier=record.record_identifier,
                listing_identifier=record.listing_identifier,
                inspected=record.inspected,
                disposition=record.disposition,
                aggregate_sha256=record.projection_revision.aggregate_sha256,
                recorded_at_utc=record.recorded_at_utc,
            )
            for record in result.records
        ),
    )


class WorkspaceBulkReviewSelection(StrictModel):
    kind: Literal["workspace"] = "workspace"


class WorksetBulkReviewSelection(StrictModel):
    kind: Literal["workset"] = "workset"
    workset_identifier: str = Field(min_length=1)


class SelectionSnapshotBulkReviewSelection(StrictModel):
    kind: Literal["selection_snapshot"] = "selection_snapshot"
    selection_snapshot_record_identifier: str = Field(min_length=1)


BulkReviewSelection = Annotated[
    WorkspaceBulkReviewSelection
    | WorksetBulkReviewSelection
    | SelectionSnapshotBulkReviewSelection,
    Field(discriminator="kind"),
]


class RecordWorkspaceBulkReviewRequest(StrictModel):
    request_identifier: str = Field(min_length=1, max_length=200)
    workspace_record_identifier: str = Field(min_length=1)
    selection: BulkReviewSelection = WorkspaceBulkReviewSelection()
    statuses: Sequence[ListingStatus] = Field(
        default=(ListingStatus.AVAILABLE,),
        min_length=1,
        max_length=5,
        json_schema_extra={"uniqueItems": True},
    )
    include_review_states: Sequence[ReviewState] = Field(
        default=(ReviewState.UNREVIEWED,),
        min_length=1,
        max_length=3,
        json_schema_extra={"uniqueItems": True},
    )
    disposition: ReviewDisposition
    note: str | None = Field(default=None, max_length=4_000)
    exclude_listing_identifiers: Sequence[
        Annotated[str, Field(pattern=LISTING_IDENTIFIER_PATTERN)]
    ] = Field(default=(), max_length=10_000, json_schema_extra={"uniqueItems": True})
    maximum_candidate_listings_examined: int = Field(default=10_000, ge=1, le=10_000)
    claim_token: str | None = Field(
        default=None,
        min_length=1,
        description="The active lease.claim_token from acquire_review_batch. Restricts every selection, including workspace, to the token's active claim members; no listings outside that claim are recorded. The owner may be supplied for an additional exact ownership check.",
    )
    claim_owner_identifier: str | None = Field(
        default=None,
        min_length=1,
        max_length=200,
        description="The active lease.owner_identifier. With claim_token, checks that exact claim's owner. Supplied alone, restricts the selection to members of all your active claims in this workspace. Without either claim credential, the whole bounded selection is used.",
    )

    @model_validator(mode="after")
    def validate_claim_credentials(self) -> RecordWorkspaceBulkReviewRequest:
        if self.claim_token is not None and self.claim_token != self.claim_token.strip():
            raise ValueError("The claim token must be trimmed")
        if (
            self.claim_owner_identifier is not None
            and self.claim_owner_identifier != self.claim_owner_identifier.strip()
        ):
            raise ValueError("The claim owner identifier must be trimmed")
        return self

    @field_validator("request_identifier")
    @classmethod
    def validate_request_identifier(cls, value: str) -> str:
        if value != value.strip():
            raise ValueError("The request identifier must be trimmed")
        return value

    @field_validator("note")
    @classmethod
    def validate_note(cls, value: str | None) -> str | None:
        if value is not None and (not value or value != value.strip()):
            raise ValueError("Review notes must be nonempty and trimmed")
        return value

    @field_validator("statuses", "include_review_states")
    @classmethod
    def validate_unique_filters(cls, value: Sequence[object]) -> Sequence[object]:
        if len(set(value)) != len(value):
            raise ValueError("Bulk-review filters must be unique")
        return value

    @field_validator("exclude_listing_identifiers")
    @classmethod
    def validate_excluded_listing_identifiers(cls, value: Sequence[str]) -> Sequence[str]:
        if any(not is_listing_identifier(identifier) for identifier in value):
            raise ValueError(
                "Excluded listing identifiers must be Facebook decimal IDs or ebay:<item ID>"
            )
        if len(set(value)) != len(value):
            raise ValueError("Excluded listing identifiers must be unique")
        return value


class RecordWorkspaceBulkReviewResult(StrictModel):
    operation_identifier: str = Field(min_length=1)
    workspace_record_identifier: str = Field(min_length=1)
    selection_kind: str = Field(min_length=1)
    as_of_completion_sequence: int = Field(ge=0)
    candidate_listings_examined: int = Field(ge=0, le=10_000)
    selection_member_count: int = Field(ge=0, le=10_000)
    explicitly_excluded_count: int = Field(ge=0, le=10_000)
    status_excluded_count: int = Field(ge=0, le=10_000)
    review_state_excluded_count: int = Field(ge=0, le=10_000)
    recorded_count: int = Field(ge=0, le=10_000)
    recorded_at_utc: str


class ReviewBatchItem(StrictModel):
    projection: ComposedListingProjection
    review_state: ReviewState
    prior_review: ListingReviewRecord | None
    changed_components: tuple[ProjectionRevisionComponent, ...]
    scalar_field_changes: tuple[ScalarFieldChange, ...] = ()
    scalar_comparison_available: bool = False


class WorkspaceListingReview(ComposedListingProjection):
    """A listing projection with its workspace-specific review comparison."""

    review_state: ReviewState = ReviewState.UNREVIEWED
    prior_review: ListingReviewRecord | None = None
    changed_components: tuple[ProjectionRevisionComponent, ...] = ()
    scalar_field_changes: tuple[ScalarFieldChange, ...] = ()
    scalar_comparison_available: bool = False


class CreateReviewBatchRequest(StrictModel):
    workspace_record_identifier: str = Field(min_length=1)
    statuses: Sequence[ListingStatus] = Field(
        default=(ListingStatus.AVAILABLE,), min_length=1, max_length=5
    )
    include_review_states: Sequence[ReviewState] = Field(
        default=(ReviewState.UNREVIEWED, ReviewState.STALE), min_length=1, max_length=3
    )
    page_size: int = Field(default=25, ge=1, le=100)
    cursor: str | None = None
    maximum_scan_pages: int = Field(default=10, ge=1, le=100)
    travel: TravelFilters = TravelFilters()
    include_travel: bool = True

    @field_validator("statuses", "include_review_states")
    @classmethod
    def validate_unique_values(cls, value: Sequence[object]) -> Sequence[object]:
        if len(set(value)) != len(value):
            raise ValueError("Batch filters must be unique")
        return value


class AcquireReviewBatchRequest(CreateReviewBatchRequest):
    request_identifier: str = Field(min_length=1, max_length=200)
    owner_identifier: str = Field(min_length=1, max_length=200)
    lease_duration_seconds: int = Field(default=600, ge=30, le=3_600)
    compact: bool = Field(
        default=False,
        description="Return the first byte-bounded summary page and the original claim; continue with get_review_batch_page. Full review evidence remains in the stored batch.",
    )

    @field_validator("request_identifier", "owner_identifier")
    @classmethod
    def validate_claim_identifiers(cls, value: str) -> str:
        if value != value.strip():
            raise ValueError("Claim identifiers must be trimmed")
        return value


class ReviewBatch(StrictModel):
    record_identifier: str = Field(min_length=1)
    workspace_record_identifier: str = Field(min_length=1)
    created_at_utc: str
    items: tuple[ReviewBatchItem, ...] = Field(max_length=100)
    next_cursor: str | None
    scanned_page_count: int = Field(ge=1)
    has_more: bool = Field(
        default=False,
        description="More workspace candidates remain; continue with next_cursor even when this batch is empty.",
    )
    scan_stop_reason: Literal["batch_full", "scan_limit", "exhausted"] | None = None
    concurrently_claimed_count: int = Field(
        default=0,
        ge=0,
        le=100,
        description="Scanned candidates another reviewer claimed while this batch was being acquired, even after retries; they are omitted from items. Continue with the workspace cursor.",
    )
    travel_estimate_missing_count: int = Field(
        default=0,
        ge=0,
        description="Missing or expired routes that a strict travel filter (include_unknown=false) excluded among scanned status/price-matching candidates before review-state and claim filtering; can include reviewed or claimed listings. Always zero with include_unknown=true; see travel_estimate_included_unknown_count. Not a workspace-wide total or eligible-item count.",
    )
    travel_estimate_unavailable_count: int = Field(default=0, ge=0)
    travel_included: bool = Field(
        default=False,
        description="Route estimates were attached when the batch was built; item route status is reported explicitly.",
    )
    travel_estimate_included_unknown_count: int = Field(
        default=0,
        ge=0,
        le=100,
        description="Batch items without a ready route that an active travel filter admitted only through include_unknown.",
    )
    route_refresh_required: bool = False
    travel_refresh_hint: str | None = None
    travel_refresh_listing_identifiers: tuple[
        Annotated[str, Field(pattern=LISTING_IDENTIFIER_PATTERN)], ...
    ] = Field(default=(), max_length=100)
    travel_refresh_listings_truncated: bool = False
    travel_refresh_next_cursor: str | None = Field(
        default=None,
        description="Continue route-refresh suggestions with acquire_review_batch.cursor and a new request_identifier, preserving travel filters; independent of whether review items remain.",
    )

    @model_validator(mode="after")
    def derive_continuation(self) -> ReviewBatch:
        object.__setattr__(self, "has_more", self.next_cursor is not None)
        return self


class ReviewClaimLease(StrictModel):
    claim_token: str = Field(min_length=1)
    owner_identifier: str = Field(min_length=1)
    workspace_record_identifier: str = Field(min_length=1)
    batch_record_identifier: str = Field(min_length=1)
    acquired_at_utc_ns: int = Field(ge=0)
    lease_expires_at_utc_ns: int = Field(ge=0)
    listing_identifiers: tuple[str, ...] = Field(min_length=1, max_length=100)

    @model_validator(mode="after")
    def validate_lease(self) -> ReviewClaimLease:
        if self.lease_expires_at_utc_ns <= self.acquired_at_utc_ns:
            raise ValueError("A review claim must expire after it is acquired")
        if any(not is_listing_identifier(identifier) for identifier in self.listing_identifiers):
            raise ValueError(
                "Claimed listing identifiers must be Facebook decimal IDs or ebay:<item ID>"
            )
        if len(set(self.listing_identifiers)) != len(self.listing_identifiers):
            raise ValueError("Claimed listing identifiers must be unique")
        return self


class ReviewBatchAcquisition(StrictModel):
    batch: ReviewBatch
    lease: ReviewClaimLease | None
    has_more: bool = Field(
        default=False,
        description="More workspace candidates remain; continue using batch.next_cursor.",
    )

    @model_validator(mode="after")
    def derive_continuation(self) -> ReviewBatchAcquisition:
        object.__setattr__(self, "has_more", self.batch.next_cursor is not None)
        return self


class RenewReviewClaimRequest(StrictModel):
    request_identifier: str = Field(min_length=1, max_length=200)
    claim_token: str = Field(min_length=1)
    owner_identifier: str = Field(min_length=1, max_length=200)
    lease_duration_seconds: int = Field(default=600, ge=30, le=3_600)

    @field_validator("request_identifier", "owner_identifier")
    @classmethod
    def validate_identifiers(cls, value: str) -> str:
        if value != value.strip():
            raise ValueError("Claim identifiers must be trimmed")
        return value


class ReleaseReviewClaimRequest(StrictModel):
    request_identifier: str = Field(min_length=1, max_length=200)
    claim_token: str = Field(min_length=1)
    owner_identifier: str = Field(min_length=1, max_length=200)

    @field_validator("request_identifier", "owner_identifier")
    @classmethod
    def validate_identifiers(cls, value: str) -> str:
        if value != value.strip():
            raise ValueError("Claim identifiers must be trimmed")
        return value


class ReleaseReviewClaimResult(StrictModel):
    claim_token: str = Field(min_length=1)
    released_listing_count: int = Field(ge=0, le=100)
    released_at_utc_ns: int = Field(ge=0)


class CreateReviewWorksetRequest(StrictModel):
    workspace_record_identifier: str = Field(min_length=1)
    name: str = Field(min_length=1, max_length=200)
    listing_identifiers: Sequence[str] = Field(default=(), max_length=MAXIMUM_WORKSET_LISTINGS)

    @field_validator("name")
    @classmethod
    def validate_name(cls, value: str) -> str:
        if value != value.strip():
            raise ValueError("Workset name must be trimmed")
        return value

    @field_validator("listing_identifiers")
    @classmethod
    def validate_listing_identifiers(cls, value: Sequence[str]) -> Sequence[str]:
        if any(not is_listing_identifier(identifier) for identifier in value):
            raise ValueError(
                "Workset listing identifiers must be Facebook decimal IDs or ebay:<item ID>"
            )
        if len(set(value)) != len(value):
            raise ValueError("Workset listing identifiers must be unique")
        return value


class UpdateReviewWorksetRequest(StrictModel):
    workset_identifier: str = Field(min_length=1)
    expected_version: int = Field(ge=1)
    add_listing_identifiers: Sequence[str] = Field(default=(), max_length=MAXIMUM_WORKSET_LISTINGS)
    remove_listing_identifiers: Sequence[str] = Field(
        default=(), max_length=MAXIMUM_WORKSET_LISTINGS
    )

    @model_validator(mode="after")
    def validate_changes(self) -> UpdateReviewWorksetRequest:
        additions = tuple(self.add_listing_identifiers)
        removals = tuple(self.remove_listing_identifiers)
        if not additions and not removals:
            raise ValueError("A workset update must add or remove at least one listing")
        for values in (additions, removals):
            if any(not is_listing_identifier(value) for value in values):
                raise ValueError(
                    "Workset listing identifiers must be Facebook decimal IDs or ebay:<item ID>"
                )
            if len(set(values)) != len(values):
                raise ValueError("Workset changes must not contain duplicates")
        if set(additions) & set(removals):
            raise ValueError("A listing cannot be both added and removed")
        return self


class ReviewWorkset(StrictModel):
    record_identifier: str = Field(min_length=1)
    workset_identifier: str = Field(min_length=1)
    workspace_record_identifier: str = Field(min_length=1)
    name: str = Field(min_length=1)
    version: int = Field(ge=1)
    listing_identifiers: tuple[str, ...] = Field(max_length=MAXIMUM_WORKSET_LISTINGS)
    created_at_utc: str


class ReviewWorksetConflict(StrictModel):
    workset_identifier: str
    expected_version: int
    current_version: int
    current_record_identifier: str


class ListingIdsSelection(StrictModel):
    kind: Literal["listing_ids"] = "listing_ids"
    listing_identifiers: Sequence[str] = Field(min_length=1, max_length=100)

    @field_validator("listing_identifiers")
    @classmethod
    def validate_listing_identifiers(cls, value: Sequence[str]) -> Sequence[str]:
        if any(not is_listing_identifier(identifier) for identifier in value):
            raise ValueError(
                "Selection listing identifiers must be Facebook decimal IDs or ebay:<item ID>"
            )
        if len(set(value)) != len(value):
            raise ValueError("Selection listing identifiers must be unique")
        return value


class WorksetSelection(StrictModel):
    kind: Literal["workset"] = "workset"
    workset_identifier: str = Field(min_length=1)


class ReviewBatchSelection(StrictModel):
    kind: Literal["review_batch"] = "review_batch"
    review_batch_record_identifier: str = Field(min_length=1)


SelectionSource = Annotated[
    ListingIdsSelection | WorksetSelection | ReviewBatchSelection,
    Field(discriminator="kind"),
]


class CreateSelectionSnapshotRequest(StrictModel):
    workspace_record_identifier: str = Field(min_length=1)
    selection: SelectionSource


class SelectionSnapshotItem(StrictModel):
    listing_identifier: str = Field(pattern=LISTING_IDENTIFIER_PATTERN)
    projection_revision: ProjectionRevision


class SelectionSnapshot(StrictModel):
    record_identifier: str = Field(min_length=1)
    workspace_record_identifier: str = Field(min_length=1)
    created_at_utc: str
    source: SelectionSource
    items: tuple[SelectionSnapshotItem, ...] = Field(min_length=1, max_length=100)


class ReviewBatchSummary(StrictModel):
    record_identifier: str = Field(min_length=1)
    created_at_utc: str
    item_count: int = Field(ge=0, le=100)
    next_cursor: str | None


class ReviewWorksetSummary(StrictModel):
    record_identifier: str = Field(min_length=1)
    workset_identifier: str = Field(min_length=1)
    name: str = Field(min_length=1)
    version: int = Field(ge=1)
    member_count: int = Field(ge=0, le=MAXIMUM_WORKSET_LISTINGS)


class SelectionSnapshotSummary(StrictModel):
    record_identifier: str = Field(min_length=1)
    created_at_utc: str
    source_kind: str = Field(min_length=1)
    item_count: int = Field(ge=1, le=100)


class ReviewClaimSummary(StrictModel):
    batch_record_identifier: str = Field(min_length=1)
    owner_identifier: str = Field(min_length=1)
    lease_expires_at_utc_ns: int = Field(ge=0)
    claimed_listing_count: int = Field(ge=1, le=100)


class ReviewWorkspaceActivity(StrictModel):
    workspace: ReviewWorkspace
    recent_batches: tuple[ReviewBatchSummary, ...] = Field(max_length=100)
    recent_reviews: tuple[ListingReviewRecord, ...] = Field(max_length=500)
    current_worksets: tuple[ReviewWorksetSummary, ...] = Field(max_length=1_000)
    recent_selection_snapshots: tuple[SelectionSnapshotSummary, ...] = Field(max_length=100)
    active_claims: tuple[ReviewClaimSummary, ...] = Field(default=(), max_length=100)


class WorkspaceWorkStatus(StrictModel):
    workspace_record_identifier: str = Field(min_length=1)
    captured_at_utc_ns: int = Field(ge=0)
    queued_count: int = Field(ge=0)
    in_progress_count: int = Field(ge=0)
    terminal_failure_count: int = Field(ge=0)
    completed_with_failures_count: int = Field(default=0, ge=0)
    cancelling_count: int = Field(default=0, ge=0)
    cancelled_count: int = Field(default=0, ge=0)
    active_work: tuple[WorkActivity, ...] = Field(max_length=100)
    active_work_truncated: bool
    failed_work: tuple[WorkActivity, ...] = Field(max_length=100)
    failed_work_truncated: bool
    cancelled_work: tuple[WorkActivity, ...] = Field(default=(), max_length=100)
    cancelled_work_truncated: bool = False
    idle: bool
    successful: bool


class WorkspaceWorkWaitResult(StrictModel):
    status: WorkspaceWorkStatus
    timed_out: bool
    waited_seconds: float = Field(ge=0)


def review_mutation_request_sha256(action: str, request: StrictModel) -> str:
    """Hash one validated caller intent independently of generated mutation results."""

    request_value = request.model_dump(mode="json", exclude={"request_identifier"})
    if (
        action == "record_workspace_bulk_review"
        and request_value.get("claim_token") is None
        and request_value.get("claim_owner_identifier") is None
    ):
        # Existing unclaimed bulk commands retain their replay identity.
        request_value.pop("claim_token", None)
        request_value.pop("claim_owner_identifier", None)
    if request_value.get("compact") is False:
        # Preserve replay identities created before compact responses existed.
        request_value.pop("compact")
    content: dict[str, JsonValue] = {
        "action": action,
        "request_schema_version": 1,
        "request": request_value,
    }
    encoded = json.dumps(
        content,
        allow_nan=False,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def changed_projection_components(
    previous: ProjectionRevision, current: ProjectionRevision
) -> tuple[ProjectionRevisionComponent, ...]:
    return tuple(
        component
        for component, attribute in (
            (ProjectionRevisionComponent.STATUS, "status_sha256"),
            (ProjectionRevisionComponent.SCALAR_FIELDS, "scalar_fields_sha256"),
            (ProjectionRevisionComponent.PREVIEW_IMAGE, "preview_image_sha256"),
            (ProjectionRevisionComponent.GALLERY, "gallery_sha256"),
            (ProjectionRevisionComponent.ANALYSES, "analyses_sha256"),
            (ProjectionRevisionComponent.SEARCH_MEMBERSHIP, "search_membership_sha256"),
        )
        if getattr(previous, attribute) != getattr(current, attribute)
    )


def classify_review_state(
    *,
    current_revision: ProjectionRevision,
    previous_review: ListingReviewRecord | None,
    policy: ReviewStalenessPolicy,
    previous_scalar_fields: ScalarFieldValues | None = None,
    current_scalar_fields: ScalarFieldValues | None = None,
) -> tuple[ReviewState, tuple[ProjectionRevisionComponent, ...]]:
    if previous_review is None:
        return ReviewState.UNREVIEWED, ()
    if not previous_review.inspected:
        return ReviewState.UNREVIEWED, ()
    previous_revision = previous_review.projection_revision
    if previous_revision.recipe_version == 1 and current_revision.recipe_version == 2:
        # Recipe 2 changes only scalar normalization. Preserve all other historical hashes.
        baseline = previous_scalar_fields or previous_review.scalar_fields_snapshot
        previous_revision = previous_revision.model_copy(
            update={
                "recipe_version": 2,
                "scalar_fields_sha256": (
                    previous_revision.scalar_fields_sha256
                    if baseline is None
                    else scalar_fields_sha256(baseline)
                ),
            }
        )
    # A verified snapshot can normalize legacy representation changes within
    # the same recipe too (notably eBay display strings becoming structured money).
    baseline = previous_scalar_fields or previous_review.scalar_fields_snapshot
    if baseline is not None and current_revision.recipe_version == 2:
        previous_revision = previous_revision.model_copy(
            update={"scalar_fields_sha256": scalar_fields_sha256(baseline)}
        )
    changed = changed_projection_components(previous_revision, current_revision)
    if baseline is not None and current_scalar_fields is not None:
        # Compare the facts actually reviewed, rather than a hash whose field
        # set or normalization recipe may have expanded since that review.
        scalar_changed = bool(
            scalar_field_changes(baseline, current_scalar_fields, reviewed_only=True)
        )
        changed = tuple(
            component
            for component in ProjectionRevisionComponent
            if (
                scalar_changed
                if component == ProjectionRevisionComponent.SCALAR_FIELDS
                else component in changed
            )
        )
    relevant = tuple(component for component in changed if component in policy.components)
    return (ReviewState.STALE if relevant else ReviewState.CURRENT), relevant
