"""Immutable, bounded reversal of reviews published by one bulk operation."""

from collections.abc import Sequence
from typing import Annotated
from uuid import NAMESPACE_URL, uuid5

from pydantic import Field, field_validator

from carl.core.components import Component, ComponentId
from carl.core.listing_identity import LISTING_IDENTIFIER_PATTERN, is_listing_identifier
from carl.core.models import StrictModel

REVERT_WORKSPACE_BULK_REVIEW = ComponentId(("carl", "review", "revert_workspace_bulk_review"))
LISTING_REVIEW_RETRACTION_KIND = ("carl", "review", "listing_review_retraction")
BULK_REVIEW_REVERSION_KIND = ("carl", "review", "bulk_review_reversion")


class RevertWorkspaceBulkReviewRequest(StrictModel):
    request_identifier: str = Field(min_length=1, max_length=200)
    operation_identifier: str = Field(
        min_length=1,
        description="The operation_identifier returned by record_workspace_bulk_review.",
    )
    exclude_listing_identifiers: Sequence[
        Annotated[str, Field(pattern=LISTING_IDENTIFIER_PATTERN)]
    ] = Field(
        default=(),
        max_length=10_000,
        description="Preserve these listings' reviews from the source operation; other source reviews are retracted. IDs not written by that operation are harmless.",
        json_schema_extra={"uniqueItems": True},
    )

    @field_validator("request_identifier", "operation_identifier")
    @classmethod
    def validate_identifiers(cls, value: str) -> str:
        if value != value.strip():
            raise ValueError("Reversion identifiers must be trimmed")
        return value

    @field_validator("exclude_listing_identifiers")
    @classmethod
    def validate_exclusions(cls, value: Sequence[str]) -> Sequence[str]:
        if len(set(value)) != len(value) or any(not is_listing_identifier(item) for item in value):
            raise ValueError("Reversion exclusions must be unique listing identifiers")
        return value


class RevertWorkspaceBulkReviewResult(StrictModel):
    operation_identifier: str = Field(min_length=1)
    source_operation_identifier: str = Field(min_length=1)
    workspace_record_identifier: str = Field(min_length=1)
    source_review_count: int = Field(ge=0, le=10_000)
    preserved_count: int = Field(ge=0, le=10_000)
    reverted_count: int = Field(ge=0, le=10_000)
    already_reverted_count: int = Field(ge=0, le=10_000)
    review_heads_changed_count: int = Field(ge=0, le=10_000)
    reverted_at_utc: str


class ListingReviewRetraction(StrictModel):
    record_identifier: str = Field(min_length=1)
    review_record_identifier: str = Field(min_length=1)
    workspace_record_identifier: str = Field(min_length=1)
    listing_identifier: str = Field(pattern=LISTING_IDENTIFIER_PATTERN)
    source_operation_identifier: str = Field(min_length=1)
    reversion_operation_identifier: str = Field(min_length=1)
    retracted_at_utc: str


class BulkReviewReversionReceipt(StrictModel):
    request_sha256: str = Field(pattern="^[a-f0-9]{64}$")
    result: RevertWorkspaceBulkReviewResult


def bulk_review_reversion_receipt_identifier(request_identifier: str) -> str:
    return str(uuid5(NAMESPACE_URL, "carl:review:bulk-reversion:" + request_identifier))


def _component_marker(*_args: object, **_kwargs: object) -> None:
    """Identify reversal provenance without changing retained review evidence."""


def bulk_review_reversion_component() -> Component:
    return Component(REVERT_WORKSPACE_BULK_REVIEW, 1, _component_marker)
