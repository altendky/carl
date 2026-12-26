"""Review browsing stays dense, explicit and bounded without losing full evidence."""

# Reuse retained marketplace sources and inspect bounded read-path metadata.
# pyright: reportPrivateUsage=false

from pathlib import Path

import pytest

from carl._tests.test_compact_review import _projection
from carl._tests.test_marketplace_listing import _publish
from carl._tests.test_mixed_bulk_review import _workspace
from carl._tests.test_review_summary_contract import _normal_acquisition
from carl._tests.test_review_workspace import _provenance
from carl.core.compact_review import CompactWorkspaceListingReview
from carl.core.composed_projection import (
    AnalysisApplicability,
    ComposedAnalysis,
    ComposedListingPage,
    ComposedListingProjection,
    GetComposedListingRequest,
    ListComposedSearchRequest,
    ProjectionAnalysisDescriptor,
)
from carl.core.models import CodeProvenance, RecordDraft
from carl.core.review_response_pages import paged_review_acquisition
from carl.core.review_workspace import AcquireReviewBatchRequest, GetWorkspaceListingRequest
from carl.core.travel import TravelEstimate, TravelFilters
from carl.io.sqlite import Database
from carl.review import ReviewApplication


async def _code_provenance() -> CodeProvenance:
    return _provenance()


@pytest.mark.parametrize("count", (10, 100))
def test_default_ten_route_summaries_fit_without_repeating_provenance(count: int) -> None:
    acquisition = _normal_acquisition(count)
    route = TravelEstimate(
        status="ready",
        provider="osrm",
        distance_meters=12_345,
        duration_seconds=1_234,
        destination_label="East Hampton, Connecticut, United States of America",
        location_precision="geocoded_locality",
        estimated_at_utc="2026-11-16T00:00:00+00:00",
        expires_at_utc="2026-11-17T00:00:00+00:00",
        record_identifier="DO_NOT_REPEAT_ROUTE_RECORD_IDENTIFIER",
        dataset_identifier="DO_NOT_REPEAT_ROUTE_DATASET_IDENTIFIER",
    )
    acquisition = acquisition.model_copy(
        update={
            "batch": acquisition.batch.model_copy(
                update={
                    "items": tuple(
                        item.model_copy(
                            update={
                                "projection": item.projection.model_copy(
                                    update={"route_estimate": route}
                                )
                            }
                        )
                        for item in acquisition.batch.items
                    ),
                    "scan_stop_reason": "batch_full",
                }
            )
        }
    )
    before = acquisition.model_dump_json()
    response = paged_review_acquisition(acquisition)
    assert response.batch.returned_items == 10
    assert response.response_bytes <= 9_000
    assert response.batch.items[0].projection.route_estimate is not None
    assert response.batch.items[0].projection.route_estimate.distance_meters == 12_345
    encoded = response.model_dump_json()
    assert "DO_NOT_REPEAT_ROUTE" not in encoded
    assert '"travel_estimate_missing_count":0' in encoded
    assert acquisition.model_dump_json() == before


@pytest.mark.anyio
@pytest.mark.parametrize("compact", (False, True))
@pytest.mark.parametrize("page_size", (1, 25, 100))
async def test_route_refresh_suggestion_count_follows_requested_batch_size(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, compact: bool, page_size: int
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path, code_provenance=_code_provenance)
        workspace = await _workspace(app, 1)

        async def source(
            _app: ReviewApplication, request: ListComposedSearchRequest
        ) -> ComposedListingPage:
            assert request.maximum_travel_refresh_listings == page_size
            return ComposedListingPage(
                as_of_completion_sequence=1,
                selected_search_run_record_identifier=request.search_run_record_identifier,
                included_ancestry_run_count=1,
                older_ancestry_truncated=False,
                examined_candidate_listing_count=100,
                candidate_examination_limit_reached=False,
                travel_estimate_missing_count=100,
                travel_refresh_listing_identifiers=tuple(str(1000 + i) for i in range(page_size)),
                travel_refresh_listings_truncated=page_size < 100,
                travel_refresh_next_cursor="remaining" if page_size < 100 else None,
                listings=(),
                next_cursor=None,
            )

        monkeypatch.setattr(ReviewApplication, "list_composed_search", source)
        response = await app.acquire_review_batch(
            AcquireReviewBatchRequest(
                workspace_record_identifier=workspace.record_identifier,
                request_identifier="routes",
                owner_identifier="owner",
                page_size=page_size,
                compact=compact,
                travel=TravelFilters(maximum_driving_duration_minutes=30, include_unknown=False),
            )
        )
        assert len(response.batch.travel_refresh_listing_identifiers) == page_size
        raw_cursor = "remaining" if page_size < 100 else None
        cursor = response.batch.travel_refresh_next_cursor
        assert cursor == (
            f"travel-batch:{response.batch.record_identifier}"
            if compact and raw_cursor is not None
            else raw_cursor
        )
        assert (
            await app._review_batch_workspace_cursor(workspace.record_identifier, cursor)
            == raw_cursor
        )
        assert response.batch.travel_estimate_missing_count == 100


@pytest.mark.anyio
@pytest.mark.parametrize("maximum_analyses", (0, 1, 2))
async def test_compact_exact_listing_loads_selected_analysis_text_without_raw_diagnostics(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, maximum_analyses: int
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path, code_provenance=_code_provenance)
        workspace = await _workspace(app, 1)
        analyses = tuple(
            ComposedAnalysis(
                descriptor=ProjectionAnalysisDescriptor(
                    analysis_record_identifier=f"analysis-{index}",
                    evidence_set_record_identifier=f"evidence-{index}",
                    listing_observation_record_identifier=f"observation-{index}",
                    product_guide_record_identifier="guide",
                    completion_sequence=index,
                    completed_at_utc="2026-11-16T00:00:00+00:00",
                    state="completed",
                    model="model",
                ),
                applicability=AnalysisApplicability.EXACT,
                applicability_reasons=(),
            )
            for index in range(2)
        )
        texts = ("星" * 5_000, "Suitable foosball table with minor wear.")
        await _publish(
            database,
            tuple(
                RecordDraft(
                    identifier=f"analysis-{index}",
                    kind=("carl", "facebook", "item_analysis"),
                    schema_version=1,
                    value={"analysis_text": text, "claude": {"argv": ["DO_NOT_ECHO_RAW"]}},
                )
                for index, text in enumerate(texts)
            ),
        )

        async def projection(
            _app: ReviewApplication, request: GetComposedListingRequest
        ) -> ComposedListingProjection:
            assert request.maximum_analyses == maximum_analyses
            return _projection("100000000000", None).model_copy(
                update={
                    "analyses": analyses[:maximum_analyses],
                    "analyses_truncated": maximum_analyses < len(analyses),
                }
            )

        monkeypatch.setattr(ReviewApplication, "get_composed_listing", projection)
        result = await app.get_workspace_listing(
            GetWorkspaceListingRequest(
                workspace_record_identifier=workspace.record_identifier,
                listing_identifier="100000000000",
                maximum_analyses=maximum_analyses,
                include_travel=False,
                compact=True,
            )
        )
        assert isinstance(result, CompactWorkspaceListingReview)
        selected = result.listing.projection.analyses
        assert selected is not None and len(selected) == maximum_analyses
        assert "DO_NOT_ECHO_RAW" not in result.model_dump_json()
        if selected:
            assert selected[0].text is not None
            assert len(selected[0].text.encode()) <= 8_192
            assert selected[0].text_truncated
        if maximum_analyses == 2:
            assert selected[1].text == texts[1]
            assert not selected[1].text_truncated
