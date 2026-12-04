"""Compact listing drill-down preserves requested analysis references and applicability."""

import pytest

from carl._tests.test_compact_review import _acquisition, _projection
from carl.core.compact_review import compact_review_acquisition, compact_workspace_listing
from carl.core.composed_projection import (
    AnalysisApplicability,
    AnalysisSelection,
    ComposedAnalysis,
    ProjectionAnalysisDescriptor,
    truncate_analysis_selection,
)
from carl.core.review_workspace import ReviewBatchItem, ReviewState, WorkspaceListingReview


@pytest.mark.parametrize("maximum_analyses", (0, 1, 2, 20))
def test_compact_listing_keeps_requested_analyses_without_expanding_batch_summaries(
    maximum_analyses: int,
) -> None:
    analyses = tuple(
        ComposedAnalysis(
            descriptor=ProjectionAnalysisDescriptor(
                analysis_record_identifier=f"analysis-{index}",
                evidence_set_record_identifier=f"evidence-{index}",
                listing_observation_record_identifier=f"observation-{index}",
                product_guide_record_identifier="guide",
                completion_sequence=index,
                completed_at_utc="2026-11-15T12:00:00+00:00",
                state="completed",
                warnings=("analysis-warning",),
                model="analysis-model",
            ),
            applicability=AnalysisApplicability.EXACT
            if index == 0
            else AnalysisApplicability.STALE,
            applicability_reasons=() if index == 0 else ("listing_observation_changed",),
        )
        for index in range(2)
    )
    selected = truncate_analysis_selection(
        AnalysisSelection(
            analyses=analyses, matching_analysis_present=True, analyses_truncated=False
        ),
        maximum_analyses=maximum_analyses,
    )
    projection = _projection("123", {"name": "Seller", "avatar_url": "X" * 10_000}).model_copy(
        update={"analyses": selected.analyses, "analyses_truncated": selected.analyses_truncated}
    )
    listing = WorkspaceListingReview.model_validate(projection.model_dump(mode="python"))
    before = listing.model_dump_json()
    compact = compact_workspace_listing(listing)
    details = compact.listing.projection
    assert details.analyses is not None
    assert [
        analysis.model_dump(exclude={"text", "text_truncated"}) for analysis in details.analyses
    ] == [analysis.model_dump() for analysis in selected.analyses]
    assert details.analyses_truncated is (maximum_analyses < 2)
    assert details.analysis_available
    assert details.model_dump(mode="json")["analyses"] == [
        {**analysis.model_dump(mode="json"), "text": None, "text_truncated": False}
        for analysis in selected.analyses
    ]
    assert details.projection_revision == projection.projection_revision
    assert "avatar_url" not in compact.model_dump_json()
    assert listing.model_dump_json() == before

    batch = compact_review_acquisition(
        _acquisition(
            (
                ReviewBatchItem(
                    projection=projection,
                    review_state=ReviewState.UNREVIEWED,
                    prior_review=None,
                    changed_components=(),
                ),
            )
        )
    )
    summary = batch.batch.items[0].projection.model_dump()
    assert summary["analysis_available"]
    assert "analyses" not in summary
    assert "analyses_truncated" not in summary


def test_compact_listing_with_no_analyses_reports_empty_complete_selection() -> None:
    listing = WorkspaceListingReview.model_validate(
        _projection("123", None).model_dump(mode="python")
    )
    compact = compact_workspace_listing(listing).listing.projection
    assert compact.analyses == ()
    assert compact.analyses_truncated is False
    assert not compact.analysis_available
