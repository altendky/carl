"""Strict travel filters distinguish missing routes from known out-of-range routes."""

# Reuse retained marketplace evidence; fake providers must never be called by reads.
# pyright: reportPrivateUsage=false

from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path

import pytest

from carl._tests.test_review_travel import FakeTravelService, _listing_records, _retained_estimates
from carl._tests.test_review_workspace import _search_run_value
from carl._tests.test_stage_storage import _scalar
from carl._tests.test_travel_record_lookup import _completed
from carl.core.composed_projection import (
    ComposedListingFilters,
    ListComposedSearchRequest,
    ListingStatus,
)
from carl.core.models import RecordDraft
from carl.core.travel import TravelDestination, TravelEstimate, TravelFilters
from carl.io.sqlite import Database
from carl.review import ReviewApplication

pytestmark = pytest.mark.anyio


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


def _request(*, mixed: bool, include_unknown: bool = False) -> ListComposedSearchRequest:
    return ListComposedSearchRequest(
        search_run_record_identifier="fb-run",
        additional_search_run_record_identifiers=("ebay-run",) if mixed else (),
        filters=ComposedListingFilters(
            travel=TravelFilters(maximum_driving_distance_miles=10, include_unknown=include_unknown)
        ),
        page_size=10,
    )


@pytest.mark.parametrize("mixed", (False, True))
async def test_missing_routes_are_explicit_and_reads_do_not_queue_or_compute_them(
    tmp_path: Path, mixed: bool
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        await _listing_records(database, mixed=mixed)
        service = FakeTravelService()
        application = ReviewApplication(database, tmp_path, travel_service=service)
        page = await application.list_composed_search(_request(mixed=mixed))
        assert page.listings == ()
        assert page.travel_estimate_missing_count == (4 if mixed else 3)
        assert page.travel_estimate_unavailable_count == 0
        assert set(page.travel_refresh_listing_identifiers) == {"1001", "1002", "1003"} | (
            {"ebay:256123456789"} if mixed else set()
        )
        assert not page.travel_refresh_listings_truncated
        assert page.travel_refresh_hint is not None
        assert "request_listing_route_refresh" in page.travel_refresh_hint
        assert "request_identifier" in page.travel_refresh_hint
        assert "worker completion" in page.travel_refresh_hint
        assert "fresh scan" in page.travel_refresh_hint
        assert "old cursors keep their snapshot" in page.travel_refresh_hint
        assert service.batches == []
        # Route requests are an explicit durable action, never a side effect of a read.
        assert await database.records_by_kind(("carl", "travel", "estimate")) == ()
        assert (
            await _scalar(
                database,
                'SELECT count(*) FROM work_items WHERE kind_parts_json=\'["carl","travel","refresh_listing"]\'',
            )
            == 0
        )


@pytest.mark.parametrize("mixed", (False, True))
async def test_retained_unavailable_routes_are_distinct_from_missing_routes(
    tmp_path: Path, mixed: bool
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        await _listing_records(database, mixed=mixed)
        service = FakeTravelService()
        await _retained_estimates(database, service, mixed=mixed)
        page = await ReviewApplication(
            database, tmp_path, travel_service=service
        ).list_composed_search(_request(mixed=mixed))
        assert [item.listing_identifier for item in page.listings] == ["1001"]
        assert page.travel_estimate_missing_count == 0
        assert page.travel_refresh_listing_identifiers == ()
        assert not page.travel_refresh_listings_truncated
        assert page.travel_estimate_unavailable_count == (2 if mixed else 1)
        assert page.travel_refresh_hint is not None
        assert "unavailable_reason" in page.travel_refresh_hint
        assert service.batches == []


async def test_missing_route_action_identifiers_are_bounded_and_report_truncation(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        run = _search_run_value("tools")
        run["search_run_identifier"] = "many-routes"
        identifiers = tuple(str(1000 + i) for i in range(22))
        await _completed(
            database,
            "source",
            RecordDraft(
                identifier="fb-run",
                kind=("carl", "facebook", "search_run"),
                schema_version=1,
                value=run,
            ),
            *tuple(
                RecordDraft(
                    identifier=f"card-{identifier}",
                    kind=("carl", "facebook", "search_listing_occurrence"),
                    schema_version=1,
                    value={
                        "search_run_identifier": "many-routes",
                        "listing_identifier": identifier,
                        "page_ordinal": 1,
                        "edge_index": index,
                        "acquisition_record_identifier": "acquisition",
                        "original": {"marketplace_listing_title": "Tool", "is_live": True},
                    },
                )
                for index, identifier in enumerate(identifiers)
            ),
        )
        service = FakeTravelService()
        page = await ReviewApplication(
            database, tmp_path, travel_service=service
        ).list_composed_search(_request(mixed=False))
        assert page.listings == ()
        assert page.travel_estimate_missing_count == 22
        assert page.travel_refresh_listing_identifiers == identifiers[:20]
        assert page.travel_refresh_listings_truncated
        assert page.travel_refresh_next_cursor is not None
        following = await ReviewApplication(
            database, tmp_path, travel_service=service
        ).list_composed_search(
            _request(mixed=False).model_copy(update={"cursor": page.travel_refresh_next_cursor})
        )
        assert following.travel_refresh_listing_identifiers == identifiers[20:]
        assert following.travel_refresh_next_cursor is None
        assert not following.travel_refresh_listings_truncated
        assert (
            page.travel_refresh_hint is not None
            and "not eligible review-batch items" in page.travel_refresh_hint
        )
        assert service.batches == []


@pytest.mark.parametrize("mixed", (False, True))
async def test_route_suggestions_page_independently_of_empty_review_results(
    tmp_path: Path, mixed: bool
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        await _listing_records(database, mixed=mixed)
        service = FakeTravelService()
        application = ReviewApplication(database, tmp_path, travel_service=service)
        request = _request(mixed=mixed).model_copy(update={"maximum_travel_refresh_listings": 1})
        identifiers: list[str] = []
        while True:
            page = await application.list_composed_search(request)
            assert page.listings == () and page.next_cursor is None
            assert len(page.travel_refresh_listing_identifiers) == 1
            identifiers.extend(page.travel_refresh_listing_identifiers)
            if page.travel_refresh_next_cursor is None:
                break
            request = request.model_copy(update={"cursor": page.travel_refresh_next_cursor})
        assert len(identifiers) == len(set(identifiers)) == (4 if mixed else 3)
        assert set(identifiers) == {"1001", "1002", "1003"} | (
            {"ebay:256123456789"} if mixed else set()
        )
        assert service.batches == []


@pytest.mark.parametrize("mixed", (False, True))
async def test_expired_retained_outside_coverage_never_returns_as_missing_route(
    tmp_path: Path, mixed: bool
) -> None:
    class OutsideCoverageService(FakeTravelService):
        async def estimate_many(
            self, destinations: Sequence[TravelDestination]
        ) -> tuple[TravelEstimate, ...]:
            return tuple(
                TravelEstimate(status="unavailable", unavailable_reason="location_outside_coverage")
                for _ in destinations
            )

    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        await _listing_records(database, mixed=mixed)
        service = OutsideCoverageService()
        await _retained_estimates(database, service, mixed=mixed)
        application = ReviewApplication(
            database,
            tmp_path,
            travel_service=service,
            utc_now_ns=lambda: int(datetime(2100, 1, 1, tzinfo=UTC).timestamp() * 1_000_000_000),
        )
        page = await application.list_composed_search(_request(mixed=mixed))
        assert page.listings == ()
        assert page.travel_estimate_missing_count == 0
        assert page.travel_estimate_unavailable_count == 0
        assert page.travel_refresh_listing_identifiers == ()
        assert page.travel_refresh_next_cursor is None
        assert page.travel_refresh_hint is None
        assert service.batches == []


@pytest.mark.parametrize("mixed", (False, True))
async def test_known_out_of_range_routes_and_unexamined_rows_do_not_suggest_refresh(
    tmp_path: Path, mixed: bool
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        await _listing_records(database, mixed=mixed)
        service = FakeTravelService()
        await _retained_estimates(database, service, mixed=mixed)
        application = ReviewApplication(database, tmp_path, travel_service=service)
        # The last retained unavailable route is hydrated with this chunk, but not examined.
        first = await application.list_composed_search(
            _request(mixed=mixed).model_copy(update={"page_size": 1})
        )
        assert [item.listing_identifier for item in first.listings] == ["1001"]
        # A mixed scope examines its newer unavailable eBay card first; count it,
        # while excluding the later unexamined unavailable Facebook row.
        expected_unavailable = 1 if mixed else 0
        assert first.travel_estimate_missing_count == 0
        assert first.travel_estimate_unavailable_count == expected_unavailable
        assert (first.travel_refresh_hint is not None) == mixed
        # Scan only two known routes; neither a ready far route nor the unexamined
        # unavailable third listing means another route computation is required.
        known = await application.list_composed_search(
            _request(mixed=mixed).model_copy(
                update={
                    "maximum_candidate_listings_examined": 3 if mixed else 2,
                    "filters": ComposedListingFilters(
                        travel=TravelFilters(
                            maximum_driving_distance_miles=0, include_unknown=False
                        )
                    ),
                }
            )
        )
        assert known.listings == ()
        assert known.travel_estimate_missing_count == 0
        assert known.travel_estimate_unavailable_count == expected_unavailable
        assert (known.travel_refresh_hint is not None) == mixed
        assert known.next_cursor is not None
        assert service.batches == []


@pytest.mark.parametrize("mixed", (False, True))
async def test_other_filters_and_including_unknown_routes_do_not_report_travel_exclusions(
    tmp_path: Path, mixed: bool
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        await _listing_records(database, mixed=mixed)
        service = FakeTravelService()
        application = ReviewApplication(database, tmp_path, travel_service=service)
        allowed = await application.list_composed_search(
            _request(mixed=mixed, include_unknown=True)
        )
        assert len(allowed.listings) == (4 if mixed else 3)
        assert (
            allowed.travel_estimate_missing_count == allowed.travel_estimate_unavailable_count == 0
        )
        assert allowed.travel_refresh_hint is None
        filtered = await application.list_composed_search(
            _request(mixed=mixed).model_copy(
                update={
                    "filters": ComposedListingFilters(
                        statuses=(ListingStatus.SOLD,),
                        travel=TravelFilters(
                            maximum_driving_distance_miles=10, include_unknown=False
                        ),
                    )
                }
            )
        )
        assert filtered.listings == ()
        assert (
            filtered.travel_estimate_missing_count
            == filtered.travel_estimate_unavailable_count
            == 0
        )
        assert filtered.travel_refresh_hint is None
        assert service.batches == []
