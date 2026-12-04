"""Automatic route intake freezes only the exact location evidence it needs."""

# Compare against real public composition, then forbid unrelated projection work.
# pyright: reportPrivateUsage=false

from pathlib import Path
from time import time_ns
from uuid import uuid4

import pytest

import carl.marketplace_projection as marketplace
from carl._tests.test_marketplace_listing import _record
from carl._tests.test_review_travel import _listing_records
from carl._tests.test_travel_record_lookup import _completed
from carl._tests.test_workspace_refresh_routes import _parent
from carl.core.composed_projection import GetComposedListingRequest
from carl.core.models import RecordDraft
from carl.core.travel_refresh import travel_destination_identity
from carl.core.worker import RetryWork
from carl.io.sqlite import Database
from carl.refresh_route_workers import _route_inputs, queue_workspace_refresh_routes
from carl.review import ReviewApplication

pytestmark = pytest.mark.anyio


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


async def _locations(database: Database) -> None:
    await _listing_records(database, mixed=True)
    await _completed(
        database,
        "route-acquisitions",
        RecordDraft(
            identifier="old-acquisition",
            kind=("carl", "http", "acquisition"),
            schema_version=1,
            value={},
        ),
        RecordDraft(
            identifier="new-acquisition",
            kind=("carl", "http", "acquisition"),
            schema_version=1,
            value={},
        ),
        RecordDraft(
            identifier="fb-location",
            kind=("carl", "facebook", "listing_observation"),
            schema_version=1,
            value={
                "listing_id": "1001",
                "acquisition_record_id": "new-acquisition",
                "response_classification": {"kind": "full_listing"},
                "images": [],
                "fields": {
                    "location_text": {
                        "state": "present",
                        "evidence": [{"state": "present", "normalized": "Red Lion, PA"}],
                    },
                    "location": {
                        "state": "present",
                        "evidence": [
                            {
                                "state": "present",
                                "normalized": {"latitude": 39.9, "longitude": -76.6},
                            }
                        ],
                    },
                },
            },
        ),
        _record(
            "new-ebay-location",
            "listing_observation",
            item_identifier="256123456789",
            acquisition_record_identifier="new-acquisition",
            classification="detail",
            location_text="New Town, PA",
        ),
        _record(
            "only-card-ebay-location",
            "search_listing_occurrence",
            item_identifier="256123456790",
            search_run_record_identifier="ebay-run",
            location_text="Card Town, PA",
        ),
    )
    # A later offline extraction of an older acquisition must not supersede
    # the location selected by acquisition freshness.
    await _completed(
        database,
        "late-old-extraction",
        _record(
            "old-ebay-location",
            "listing_observation",
            item_identifier="256123456789",
            acquisition_record_identifier="old-acquisition",
            classification="detail",
            location_text="Old Town, PA",
        ),
    )


async def test_batched_location_inputs_match_destination_identity_and_provenance(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with Database.managed(tmp_path / "database.sqlite3", initialize=True) as database:
        await _locations(database)
        app = ReviewApplication(database, tmp_path)
        listings = ("1001", "1002", "1003", "ebay:256123456789", "ebay:256123456790")
        projections = tuple(
            [
                await app.get_composed_listing(
                    GetComposedListingRequest(
                        listing_identifier=identifier,
                        maximum_analyses=0,
                        maximum_gallery_images=0,
                        include_travel=False,
                    )
                )
                for identifier in listings
            ]
        )
        destinations, sources = await app._travel_inputs(projections)
        expected = dict(zip(listings, zip(destinations, sources, strict=True), strict=True))
        assert expected["1001"][0].coordinate is not None
        assert expected["1001"][0].label == "Red Lion, PA"
        assert expected["ebay:256123456789"][0].label == "New Town, PA"
        assert expected["ebay:256123456790"][0].label == "Card Town, PA"

        async def forbidden(*_args: object, **_kwargs: object) -> None:
            pytest.fail("Route intake must not compose analyses, galleries or membership")

        for name in (
            "get_composed_listing",
            "_projection_analyses_by_listing",
            "_projection_galleries",
            "_projection_search_scope",
        ):
            monkeypatch.setattr(ReviewApplication, name, forbidden)
        for name in (
            "facebook_projection_search_occurrences",
            "facebook_projection_membership_occurrences",
        ):
            monkeypatch.setattr(database, name, forbidden)
        monkeypatch.setattr(marketplace, "_analyses", forbidden)
        monkeypatch.setattr(marketplace, "_ebay_projection", forbidden)
        calls: list[tuple[str, ...]] = []
        original = database.facebook_projection_item_observations

        async def observations(identifiers, **kwargs):
            calls.append(tuple(identifiers))
            return await original(identifiers, **kwargs)

        monkeypatch.setattr(database, "facebook_projection_item_observations", observations)
        actual = await _route_inputs(database, listings)
        assert calls == [("1001", "1002", "1003")]
        assert actual == expected
        assert tuple(travel_destination_identity(actual[item][0]) for item in listings) == tuple(
            travel_destination_identity(expected[item][0]) for item in listings
        )


async def test_replayed_route_selection_skips_all_destination_preparation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import carl.refresh_route_workers as routes

    async with Database.managed(tmp_path / "database.sqlite3", initialize=True) as database:
        await _locations(database)
        parent = await _parent(database, "refresh")

        async def queue() -> RetryWork:
            return await queue_workspace_refresh_routes(
                database=database,
                workspace_identifier="workspace",
                refreshed_search_run_identifier="fb-run",
                listing_identifiers=("1001", "1002"),
                checkpoint={"stage": "items_complete"},
                context=parent,
                new_identifier=lambda: str(uuid4()),
                utc_now_ns=time_ns,
            )

        first = await queue()
        original = routes._route_inputs
        requested: list[tuple[str, ...]] = []

        async def empty_only(database, identifiers):
            requested.append(identifiers)
            assert identifiers == ()
            return await original(database, identifiers)

        monkeypatch.setattr(routes, "_route_inputs", empty_only)
        assert await queue() == first
        assert requested == [()]
