"""Workspace scan continuation is distinct from paging an immutable batch."""

# Exercise persisted batch/claim APIs with deterministic source-page boundaries.
# pyright: reportPrivateUsage=false

from pathlib import Path

import pytest

from carl._tests.test_mixed_bulk_review import _workspace
from carl._tests.test_review_bulk_claim_ownership import _bulk
from carl._tests.test_review_workspace import _provenance
from carl.core.composed_projection import ComposedListingPage, ListComposedSearchRequest
from carl.core.models import CodeProvenance
from carl.core.review_response_pages import (
    GetReviewBatchPageRequest,
    PagedReviewBatchAcquisition,
)
from carl.core.review_workspace import AcquireReviewBatchRequest, ReviewBatchAcquisition
from carl.core.travel import TravelFilters
from carl.io.sqlite import Database
from carl.review import ReviewApplication

pytestmark = pytest.mark.anyio


async def _provenance_async() -> CodeProvenance:
    return _provenance()


async def test_route_missing_count_is_scanned_scope_even_for_current_reviews(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path, code_provenance=_provenance_async)
        workspace = await _workspace(app, 1)
        recorded = await app.record_workspace_bulk_review(_bulk(workspace.record_identifier))
        assert recorded.recorded_count == 2
        response = await app.acquire_review_batch(
            AcquireReviewBatchRequest(
                workspace_record_identifier=workspace.record_identifier,
                request_identifier="missing-after-review",
                owner_identifier="owner",
                compact=True,
                travel=TravelFilters(maximum_driving_duration_minutes=30, include_unknown=False),
            )
        )
        assert response.batch.items == ()
        assert response.batch.travel_estimate_missing_count == 2
        assert len(response.batch.travel_refresh_listing_identifiers) == 2
        assert "already-reviewed" in (response.batch.travel_refresh_hint or "")


@pytest.mark.parametrize("compact", (False, True))
async def test_default_scan_budget_empty_batch_preserves_workspace_continuation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, compact: bool
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path, code_provenance=_provenance_async)
        workspace = await _workspace(app, 1)
        original = ReviewApplication.list_composed_search
        calls = []

        async def source(
            application: ReviewApplication, request: ListComposedSearchRequest
        ) -> ComposedListingPage:
            calls.append(request.cursor)
            if request.cursor == "scan:10":
                return await original(application, request.model_copy(update={"cursor": None}))
            index = 0 if request.cursor is None else int(request.cursor.removeprefix("scan:"))
            return ComposedListingPage(
                as_of_completion_sequence=5,
                selected_search_run_record_identifier=request.search_run_record_identifier,
                included_ancestry_run_count=1,
                older_ancestry_truncated=False,
                examined_candidate_listing_count=1,
                candidate_examination_limit_reached=False,
                listings=(),
                next_cursor=f"scan:{index + 1}",
            )

        monkeypatch.setattr(ReviewApplication, "list_composed_search", source)
        request = AcquireReviewBatchRequest(
            workspace_record_identifier=workspace.record_identifier,
            request_identifier="first",
            owner_identifier="owner",
            compact=compact,
            include_travel=False,
        )
        first = await app.acquire_review_batch(request)
        assert first.has_more
        assert first.batch.items == () and first.lease is None
        assert first.batch.scanned_page_count == 10
        assert first.batch.scan_stop_reason == "scan_limit"
        if isinstance(first, PagedReviewBatchAcquisition):
            assert not first.batch.has_more
            assert first.batch.workspace_has_more
            continuation = first.batch.workspace_next_cursor
        else:
            assert isinstance(first, ReviewBatchAcquisition)
            assert first.batch.has_more
            continuation = first.batch.next_cursor
        assert continuation is not None
        # Idempotent replay retains its true continuation after storage roundtrip.
        assert await app.acquire_review_batch(request) == first
        assert len(calls) == 10
        following = await app.acquire_review_batch(
            request.model_copy(update={"request_identifier": "following", "cursor": continuation})
        )
        assert len(following.batch.items) == 2
        assert following.lease is not None
        assert not following.has_more
        assert following.batch.scan_stop_reason == "exhausted"
        assert calls[-1] == "scan:10"


@pytest.mark.parametrize("compact", (False, True))
async def test_batch_reports_route_refresh_inputs_and_bounds_them_across_pages(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, compact: bool
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path, code_provenance=_provenance_async)
        workspace = await _workspace(app, 1)

        async def source(
            _application: ReviewApplication, request: ListComposedSearchRequest
        ) -> ComposedListingPage:
            offset = 0 if request.cursor is None else 10
            return ComposedListingPage(
                as_of_completion_sequence=5,
                selected_search_run_record_identifier=request.search_run_record_identifier,
                included_ancestry_run_count=1,
                older_ancestry_truncated=False,
                examined_candidate_listing_count=25,
                candidate_examination_limit_reached=False,
                travel_estimate_missing_count=25,
                travel_estimate_unavailable_count=1,
                travel_refresh_listing_identifiers=tuple(str(100 + offset + i) for i in range(20)),
                travel_refresh_listings_truncated=True,
                listings=(),
                next_cursor="second" if request.cursor is None else None,
            )

        monkeypatch.setattr(ReviewApplication, "list_composed_search", source)
        response = await app.acquire_review_batch(
            AcquireReviewBatchRequest(
                workspace_record_identifier=workspace.record_identifier,
                request_identifier="travel",
                owner_identifier="owner",
                page_size=20,
                compact=compact,
                travel=TravelFilters(maximum_driving_duration_minutes=30, include_unknown=False),
            )
        )
        assert response.batch.items == () and response.lease is None
        assert not response.has_more
        assert response.batch.scan_stop_reason == "exhausted"
        assert response.batch.travel_estimate_missing_count == 50
        assert response.batch.travel_estimate_unavailable_count == 2
        assert response.batch.route_refresh_required
        assert response.batch.travel_refresh_hint is not None
        assert "request_listing_route_refresh" in response.batch.travel_refresh_hint
        assert response.batch.travel_refresh_listing_identifiers == tuple(
            str(100 + i) for i in range(20)
        )
        assert response.batch.travel_refresh_listings_truncated


async def test_empty_batch_without_missing_routes_does_not_claim_route_refresh_is_required(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path, code_provenance=_provenance_async)
        workspace = await _workspace(app, 1)

        async def source(
            _application: ReviewApplication, request: ListComposedSearchRequest
        ) -> ComposedListingPage:
            return ComposedListingPage(
                as_of_completion_sequence=5,
                selected_search_run_record_identifier=request.search_run_record_identifier,
                included_ancestry_run_count=1,
                older_ancestry_truncated=False,
                examined_candidate_listing_count=25,
                candidate_examination_limit_reached=False,
                listings=(),
                next_cursor=None,
            )

        monkeypatch.setattr(ReviewApplication, "list_composed_search", source)
        response = await app.acquire_review_batch(
            AcquireReviewBatchRequest(
                workspace_record_identifier=workspace.record_identifier,
                request_identifier="far",
                owner_identifier="owner",
                travel=TravelFilters(maximum_driving_duration_minutes=30, include_unknown=False),
            )
        )
        assert not response.batch.route_refresh_required
        assert response.batch.travel_refresh_hint is None


@pytest.mark.parametrize("compact", (False, True))
async def test_route_continuation_preserves_overflow_across_source_pages(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, compact: bool
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path, code_provenance=_provenance_async)
        workspace = await _workspace(app, 1)

        async def source(
            _application: ReviewApplication, request: ListComposedSearchRequest
        ) -> ComposedListingPage:
            offset = 0 if request.cursor is None else int(request.cursor.removeprefix("scan:"))
            stop = 5 if offset == 0 else 30
            returned_stop = min(stop, offset + request.maximum_travel_refresh_listings)
            return ComposedListingPage(
                as_of_completion_sequence=5,
                selected_search_run_record_identifier=request.search_run_record_identifier,
                included_ancestry_run_count=1,
                older_ancestry_truncated=False,
                examined_candidate_listing_count=stop - offset,
                candidate_examination_limit_reached=False,
                travel_estimate_missing_count=stop - offset,
                travel_refresh_listing_identifiers=tuple(
                    str(100 + i) for i in range(offset, returned_stop)
                ),
                travel_refresh_listings_truncated=returned_stop < stop,
                travel_refresh_next_cursor=(
                    f"scan:{returned_stop}" if returned_stop < 30 else None
                ),
                listings=(),
                next_cursor="scan:5" if offset == 0 else None,
            )

        monkeypatch.setattr(ReviewApplication, "list_composed_search", source)
        request = AcquireReviewBatchRequest(
            workspace_record_identifier=workspace.record_identifier,
            request_identifier="route-first",
            owner_identifier="owner",
            page_size=20,
            compact=compact,
            travel=TravelFilters(maximum_driving_duration_minutes=30, include_unknown=False),
        )
        first = await app.acquire_review_batch(request)
        assert first.batch.items == () and first.lease is None
        assert first.batch.travel_refresh_listing_identifiers == tuple(
            str(100 + i) for i in range(20)
        )
        assert (
            await app._review_batch_workspace_cursor(
                workspace.record_identifier, first.batch.travel_refresh_next_cursor
            )
            == "scan:20"
        )
        assert await app.acquire_review_batch(request) == first
        following = await app.acquire_review_batch(
            request.model_copy(
                update={
                    "request_identifier": "route-next",
                    "cursor": first.batch.travel_refresh_next_cursor,
                }
            )
        )
        assert following.batch.travel_refresh_listing_identifiers == tuple(
            str(100 + i) for i in range(20, 30)
        )
        assert following.batch.travel_refresh_next_cursor is None


@pytest.mark.parametrize("include_unknown", (False, True))
async def test_included_unknown_routes_are_counted_and_reported_per_item(
    tmp_path: Path, include_unknown: bool
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path, code_provenance=_provenance_async)
        workspace = await _workspace(app, 1)
        response = await app.acquire_review_batch(
            AcquireReviewBatchRequest(
                workspace_record_identifier=workspace.record_identifier,
                request_identifier=f"included-unknown-{include_unknown}",
                owner_identifier="owner",
                compact=True,
                travel=TravelFilters(
                    maximum_driving_distance_miles=100, include_unknown=include_unknown
                ),
            )
        )
        assert isinstance(response, PagedReviewBatchAcquisition)
        batch = response.batch
        if not include_unknown:
            assert batch.total_items == 0
            assert batch.travel_estimate_included_unknown_count == 0
            assert batch.travel_estimate_missing_count == 2
            return
        assert batch.total_items == 2
        assert batch.travel_estimate_missing_count == 0
        assert batch.travel_estimate_included_unknown_count == 2
        assert batch.route_refresh_required
        assert len(batch.travel_refresh_listing_identifiers) == 2
        assert "include_unknown=true" in (batch.travel_refresh_hint or "")
        assert "batch_record_identifier" in (batch.travel_refresh_hint or "")
        assert all(
            item.projection.route_estimate is not None
            and item.projection.route_estimate.status == "missing"
            for item in batch.items
        )
        page = await app.get_review_batch_page(
            GetReviewBatchPageRequest(batch_record_identifier=batch.record_identifier)
        )
        assert page.travel_estimate_included_unknown_count == 2
        assert '"route_estimate":{"status":"missing"}' in page.model_dump_json()


@pytest.mark.parametrize("include_travel", (False, True))
async def test_unfiltered_travel_reports_missing_status_without_requiring_refresh(
    tmp_path: Path, include_travel: bool
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path, code_provenance=_provenance_async)
        workspace = await _workspace(app, 1)
        response = await app.acquire_review_batch(
            AcquireReviewBatchRequest(
                workspace_record_identifier=workspace.record_identifier,
                request_identifier="unfiltered-travel",
                owner_identifier="owner",
                compact=True,
                include_travel=include_travel,
            )
        )
        assert isinstance(response, PagedReviewBatchAcquisition)
        batch = response.batch
        assert batch.total_items == 2
        assert batch.travel_estimate_included_unknown_count == 0
        assert not batch.route_refresh_required
        assert {
            None
            if item.projection.route_estimate is None
            else item.projection.route_estimate.status
            for item in batch.items
        } == ({"missing"} if include_travel else {None})


@pytest.mark.parametrize("attempts", (1, 3))
async def test_concurrent_claims_during_acquire_rescan_or_are_reported(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, attempts: int
) -> None:
    import carl.review

    monkeypatch.setattr(carl.review, "_ACQUIRE_CONCURRENT_CLAIM_ATTEMPTS", attempts)
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path, code_provenance=_provenance_async)
        workspace = await _workspace(app, 1)
        original = ReviewApplication._build_review_batch_candidate
        interfered = False

        async def build(
            self: ReviewApplication, request: AcquireReviewBatchRequest, *, created_at_utc_ns: int
        ) -> object:
            nonlocal interfered
            batch = await original(self, request, created_at_utc_ns=created_at_utc_ns)
            if request.owner_identifier == "first" and not interfered:
                # Another reviewer claims one scanned candidate before this one publishes.
                interfered = True
                other = await self.acquire_review_batch(
                    AcquireReviewBatchRequest(
                        workspace_record_identifier=workspace.record_identifier,
                        request_identifier="other",
                        owner_identifier="other",
                        page_size=1,
                    )
                )
                assert isinstance(other, ReviewBatchAcquisition) and other.lease is not None
            return batch

        monkeypatch.setattr(ReviewApplication, "_build_review_batch_candidate", build)
        response = await app.acquire_review_batch(
            AcquireReviewBatchRequest(
                workspace_record_identifier=workspace.record_identifier,
                request_identifier="first",
                owner_identifier="first",
                page_size=2,
                compact=True,
            )
        )
        assert isinstance(response, PagedReviewBatchAcquisition)
        assert interfered
        assert response.batch.total_items == 1
        assert response.lease is not None
        assert response.batch.concurrently_claimed_count == (1 if attempts == 1 else 0)
