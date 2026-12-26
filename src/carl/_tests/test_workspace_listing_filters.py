"""Workspace index filters and browsing payloads stay literal, bounded and separate."""

import json
from typing import TypedDict

import pytest
from pydantic import ValidationError

from carl._tests.test_compact_review import _projection
from carl.core.composed_projection import (
    ComposedField,
    ComposedPreviewImage,
    ListingStatus,
    ProjectionGalleryImageDescriptor,
)
from carl.core.models import JsonValue
from carl.core.review_workspace import ListWorkspaceListingsRequest, WorkspaceListingPage
from carl.core.travel import TravelEstimate
from carl.core.workspace_listing_filters import (
    WorkspaceListingIndexSummary,
    bounded_workspace_listing_scalar,
    workspace_listing_index_summary,
    workspace_listing_matches_text,
)


class _TextValues(TypedDict):
    title: JsonValue
    location: JsonValue
    condition: JsonValue


def test_workspace_index_text_filters_match_values_case_insensitively() -> None:
    values: _TextValues = {
        "title": "iPhone  14 LiDAR Scanner",
        "location": {"label": "Straße, New York, NY"},
        "condition": "Like New",
    }
    assert workspace_listing_matches_text(**values, text_query="LIDAR")
    assert workspace_listing_matches_text(**values, text_query="like new")
    assert workspace_listing_matches_text(**values, location_query="STRASSE")
    assert workspace_listing_matches_text(
        **values, text_query="iphone 14", location_query="new york"
    )
    assert not workspace_listing_matches_text(**values, text_query="label")
    assert not workspace_listing_matches_text(
        **values, text_query="lidar", location_query="California"
    )
    assert not workspace_listing_matches_text(**values, text_query=".*")
    assert workspace_listing_matches_text(title=None, location=None)
    assert not workspace_listing_matches_text(title=None, location=None, location_query="NY")


def test_workspace_index_requests_validate_queries_and_resource_bounds() -> None:
    request = ListWorkspaceListingsRequest(
        workspace_record_identifier="workspace",
        text_query="  LiDAR  scanner ",
        location_query=" NY ",
    )
    assert request.text_query == "LiDAR scanner"
    assert request.location_query == "NY"
    assert request.maximum_scan_seconds == 10
    assert request.response_byte_budget == 18_000
    assert not request.include_preview_images
    for updates in (
        {"text_query": "  "},
        {"location_query": "\t\n"},
        {"text_query": "x" * 201},
        {"maximum_scan_seconds": 31},
        {"maximum_scan_seconds": 0},
        {"response_byte_budget": 4_095},
        {"response_byte_budget": 32_001},
    ):
        with pytest.raises(ValidationError):
            ListWorkspaceListingsRequest.model_validate(
                {"workspace_record_identifier": "workspace", **updates}
            )


@pytest.mark.parametrize(
    "value",
    (
        '"\n🪐' * 20_000,
        {"amount_decimal": "123.45", "currency": "USD", "display": "🪐" * 50_000},
        [{"nested": ["x" * 100_000] * 50}] * 50,
        {str(index): ["x" * 5_000] * 100 for index in range(100)},
    ),
)
def test_workspace_scalar_bound_preserves_valid_json_and_signals_truncation(value: object) -> None:
    bounded, truncated = bounded_workspace_listing_scalar(value)
    encoded = json.dumps(bounded, ensure_ascii=False, separators=(",", ":")).encode()
    assert len(encoded) <= 512
    assert json.loads(encoded) == bounded
    assert truncated


def test_workspace_scalar_bound_keeps_small_structures_exactly() -> None:
    original = {"amount_decimal": "42.50", "currency": "USD", "flags": [True, None, 1]}
    bounded, truncated = bounded_workspace_listing_scalar(original)
    assert bounded == original and not truncated
    assert original["flags"] == [True, None, 1]


def test_workspace_index_does_not_repeat_route_provenance_or_full_scalar_payloads() -> None:
    projection = _projection("1234567890123", None)
    assert projection.title is not None
    projection = projection.model_copy(
        update={
            "title": projection.title.model_copy(update={"value": "🪐" * 10_000}),
            "price": ComposedField(
                value={"amount_decimal": "123", "currency": "USD"},
                evidence=projection.title.evidence,
            ),
            "route_estimate": TravelEstimate(
                status="ready",
                distance_meters=10_000,
                duration_seconds=600,
                provider="osrm",
                record_identifier="DO_NOT_REPEAT_ROUTE_RECORD",
                dataset_identifier="DO_NOT_REPEAT_ROUTE_DATASET",
                estimated_at_utc="2026-11-20T00:00:00+00:00",
                expires_at_utc="2026-11-21T00:00:00+00:00",
            ),
        }
    )
    original = projection.model_dump_json()
    summary = workspace_listing_index_summary(projection)
    encoded = summary.model_dump_json()
    assert "DO_NOT_REPEAT" not in encoded
    assert summary.route_estimate is not None
    assert summary.route_estimate.distance_meters == 10_000
    assert summary.truncated_fields == ("title",)
    assert "location" not in json.loads(encoded)
    assert projection.model_dump_json() == original
    assert len(encoded.encode()) < 1_200


def test_workspace_index_unknown_metadata_is_not_reported_as_absent() -> None:
    summary = WorkspaceListingIndexSummary(
        listing_identifier="123",
        canonical_source_url="https://www.facebook.com/marketplace/item/123/",
        status=ListingStatus.AVAILABLE,
    )
    encoded = summary.model_dump(mode="json")
    assert "analysis_available" not in encoded
    assert "description_available" not in encoded
    assert "projection_revision_sha256" not in encoded
    page = WorkspaceListingPage(
        as_of_completion_sequence=1,
        selected_search_run_record_identifier="run",
        included_ancestry_run_count=1,
        older_ancestry_truncated=False,
        examined_candidate_listing_count=1,
        candidate_examination_limit_reached=False,
        listings=(summary,),
        next_cursor="continue",
        scan_stop_reason="time_limit",
    )
    assert page.has_more


def test_workspace_index_preview_urls_are_optional_and_not_truncated_into_broken_urls() -> None:
    summary = WorkspaceListingIndexSummary(
        listing_identifier="123",
        canonical_source_url="https://www.facebook.com/marketplace/item/123/",
        status=ListingStatus.AVAILABLE,
        preview_image_url="https://example.test/" + "signed" * 1_000,
    )
    assert summary.preview_image_url is None
    assert summary.truncated_fields == ("preview_image_url",)


def test_workspace_index_preview_urls_require_explicit_opt_in() -> None:
    projection = _projection("123", None)
    assert projection.title is not None
    preview = ComposedPreviewImage(
        descriptor=ProjectionGalleryImageDescriptor(
            gallery_order=0,
            gallery_reference_record_identifier=None,
            original_url="https://example.test/preview.jpg",
            photo_identifier=None,
            image_result_record_identifier=None,
            image_artifact_identifier=None,
            download_state="not_saved",
            sha256=None,
            media_type=None,
        ),
        evidence=projection.title.evidence,
    )
    projection = projection.model_copy(update={"preview_image": preview})
    assert workspace_listing_index_summary(projection).preview_image_url is None
    assert (
        workspace_listing_index_summary(projection, include_preview_images=True).preview_image_url
        == "https://example.test/preview.jpg"
    )


def test_workspace_index_warning_detail_is_bounded() -> None:
    summary = WorkspaceListingIndexSummary(
        listing_identifier="123",
        canonical_source_url="https://www.facebook.com/marketplace/item/123/",
        status=ListingStatus.AVAILABLE,
        warnings=("warning " * 100,) * 20,
    )
    assert len(summary.warnings) == 3
    assert all(len(warning) == 120 for warning in summary.warnings)
    assert summary.truncated_fields == ("warnings",)
