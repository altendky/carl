"""Workspace browsing hydrates bounded scalars without full-detail followups."""

# Fixtures share source-qualified marketplace records and inspect browse I/O.
# pyright: reportPrivateUsage=false

from pathlib import Path
from typing import Any

import apsw
import pytest

from carl import marketplace_projection
from carl._tests.test_ebay_analysis import ITEM, _application, _seed
from carl._tests.test_marketplace_listing import _publish, _record
from carl._tests.test_mixed_workspace import _complete
from carl._tests.test_review_travel import FakeTravelService, _listing_records, _retained_estimates
from carl.core.composed_projection import GetComposedListingRequest
from carl.core.json import encode_json
from carl.core.review import RequestAnalysisRequest
from carl.ebay_analysis_workers import request_ebay_listing_analysis
from carl.io.sqlite import Database
from carl.marketplace_projection import _boundary, _ebay_projection
from carl.review import ReviewApplication
from carl.workspace_listing_evidence import workspace_listing_projections

pytestmark = pytest.mark.anyio


async def test_facebook_browse_freezes_objects_published_under_an_older_completion(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        await _listing_records(database, mixed=False)
        as_of = await database.current_completion_boundary()
        boundary = await _boundary(database)

        def publish_late(connection: apsw.Connection) -> None:
            operation = next(
                connection.execute(
                    "SELECT created_by_operation_id FROM objects WHERE id='card-1001'"
                )
            )[0]
            for identifier, kind, value in (
                (
                    "late-card",
                    ("carl", "facebook", "search_listing_occurrence"),
                    {
                        "search_run_identifier": "internal-run",
                        "acquisition_record_identifier": "acquisition",
                        "listing_identifier": "1001",
                        "page_ordinal": 100,
                        "edge_index": 100,
                        "original": {"marketplace_listing_title": "Later", "is_sold": True},
                    },
                ),
                ("late-acquisition", ("carl", "http", "acquisition"), {}),
                (
                    "late-observation",
                    ("carl", "facebook", "listing_observation"),
                    {
                        "listing_id": "1001",
                        "acquisition_record_id": "late-acquisition",
                        "response_classification": {"kind": "full_listing"},
                        "fields": {},
                    },
                ),
            ):
                _ = connection.execute(
                    "INSERT INTO objects VALUES(?,'record',?,?)",
                    (identifier, encode_json(list(kind)), operation),
                )
                _ = connection.execute(
                    "INSERT INTO records VALUES(?,1,?)", (identifier, encode_json(value))
                )

        await database._connections.run_write(publish_late)
        assert await database.current_completion_boundary() == as_of
        observations = await database.facebook_projection_item_observations(
            ("1001",), as_of_completion_sequence=as_of, maximum_per_listing=100
        )
        assert len(observations) == 1
        assert (
            await database.facebook_projection_item_observations(
                ("1001",),
                as_of_completion_sequence=as_of,
                maximum_per_listing=100,
                maximum_object_rowid=boundary,
            )
            == ()
        )
        cards = await database.facebook_projection_search_cards(
            ("1001",), as_of_completion_sequence=as_of, maximum_per_listing=100
        )
        frozen_cards = await database.facebook_projection_search_cards(
            ("1001",),
            as_of_completion_sequence=as_of,
            maximum_per_listing=100,
            maximum_object_rowid=boundary,
        )
        assert len(cards) == 2 and len(frozen_cards) == 1
        statuses = await database.facebook_projection_search_occurrences(
            ("1001",), as_of_completion_sequence=as_of
        )
        frozen_statuses = await database.facebook_projection_search_occurrences(
            ("1001",),
            as_of_completion_sequence=as_of,
            maximum_object_rowid=boundary,
        )
        assert len(statuses) == 1 and len(frozen_statuses) == 1
        assert statuses[0].evidence.evidence_record_identifier == "late-card"
        assert frozen_statuses[0].evidence.evidence_record_identifier == "card-1001"
        (projection,) = await workspace_listing_projections(
            ReviewApplication(database, tmp_path),
            ("1001",),
            runs=("fb-run",),
            as_of_completion_sequence=as_of,
            maximum_object_rowid=boundary,
            product_guide_record_identifier=None,
        )
        assert projection.title and projection.title.value == "Tool"


async def test_mixed_browse_skips_analyses_galleries_lineages_and_reuses_route_inputs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        await _listing_records(database, mixed=True)
        service = FakeTravelService()
        await _retained_estimates(database, service, mixed=True)
        application = ReviewApplication(database, tmp_path, travel_service=service)

        async def forbidden(*_args: object, **_kwargs: object) -> Any:
            pytest.fail("Browsing must not load full-detail metadata")

        monkeypatch.setattr(ReviewApplication, "_projection_galleries", forbidden)
        monkeypatch.setattr(ReviewApplication, "_projection_search_scope", forbidden)
        monkeypatch.setattr(ReviewApplication, "_projection_analyses_by_listing", forbidden)
        monkeypatch.setattr(marketplace_projection, "_analyses", forbidden)
        records = marketplace_projection._records
        kinds: list[tuple[str, ...]] = []

        async def source_records(db: Database, kind: tuple[str, ...], **kwargs: Any) -> Any:
            assert kind[-1] in {"listing_observation", "search_listing_occurrence"}
            assert "search_run_record_identifier" not in kwargs.get("where", "")
            kinds.append(kind)
            return await records(db, kind, **kwargs)

        monkeypatch.setattr(marketplace_projection, "_records", source_records)
        identifiers = ("1001", "ebay:256123456789", "1002")
        projections = await workspace_listing_projections(
            application,
            identifiers,
            runs=("fb-run", "ebay-run"),
            as_of_completion_sequence=await database.current_completion_boundary(),
            maximum_object_rowid=await _boundary(database),
            product_guide_record_identifier=None,
            include_travel=True,
        )
        assert tuple(item.listing_identifier for item in projections) == identifiers
        assert all(item.gallery is None and item.search_membership is None for item in projections)
        assert all(item.analyses == () and not item.analyses_truncated for item in projections)
        assert all(item.route_estimate is not None for item in projections)
        assert len(kinds) == 3
        assert service.batches == []


async def test_ebay_summary_preserves_scalars_without_loading_gallery_or_saved_description(
    tmp_path: Path,
) -> None:
    item = "256123456789"
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        await _publish(
            database,
            (
                _record("run", "search_run"),
                _record(
                    "card",
                    "search_listing_occurrence",
                    item_identifier=item,
                    search_run_record_identifier="run",
                    title="Card",
                    location_text="York, PA",
                    displayed_price="$50",
                    listing_state="active",
                ),
                _record(
                    "detail",
                    "listing_observation",
                    item_identifier=item,
                    classification="detail",
                    title="Detail",
                    location_text="York, PA",
                    displayed_price="$40",
                    description="Inline description",
                    condition="Used",
                    shipping_text="Local pickup",
                    gallery_urls=["https://example.test/image.jpg"],
                ),
                _record(
                    "reference",
                    "gallery_image_reference",
                    observation_record_identifier="detail",
                    url="https://example.test/image.jpg",
                ),
                _record(
                    "image",
                    "image_result",
                    observation_record_identifier="detail",
                    reference_record_identifier="reference",
                    url="https://example.test/image.jpg",
                    state="saved",
                ),
            ),
        )
        as_of = await database.current_completion_boundary()
        boundary = await _boundary(database)
        full = await _ebay_projection(
            database,
            GetComposedListingRequest(listing_identifier="ebay:" + item),
            ("run",),
            boundary=boundary,
            as_of=as_of,
        )
        (summary,) = await workspace_listing_projections(
            ReviewApplication(database, tmp_path),
            ("ebay:" + item,),
            runs=("run",),
            as_of_completion_sequence=as_of,
            maximum_object_rowid=boundary,
            product_guide_record_identifier=None,
        )
        for field in (
            "status",
            "title",
            "price",
            "location",
            "condition",
            "shipping",
            "description",
        ):
            assert getattr(summary, field) == getattr(full, field)
        assert full.gallery is not None
        assert summary.gallery is None and summary.search_membership is None


@pytest.mark.parametrize("include_analysis", (False, True))
async def test_browse_reads_analysis_presence_only_for_an_explicit_filter(
    tmp_path: Path, include_analysis: bool
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        await _seed(database)
        application, guide = await _application(database, tmp_path)
        requested = await request_ebay_listing_analysis(
            application,
            RequestAnalysisRequest(
                listing_observation_record_identifier="observation",
                product_guide_record_identifier=guide,
            ),
        )
        await _complete(
            database,
            requested.work_identifier,
            records=(_record("analysis", "item_analysis", state="completed", warnings=[]),),
            result={"state": "completed"},
        )
        (projection,) = await workspace_listing_projections(
            application,
            ("ebay:" + ITEM,),
            runs=(),
            as_of_completion_sequence=await database.current_completion_boundary(),
            maximum_object_rowid=await _boundary(database),
            product_guide_record_identifier=guide,
            include_analysis=include_analysis,
        )
        assert projection.analyses == ()
        assert projection.analyses_truncated is include_analysis
        assert projection.gallery is None and projection.search_membership is None


@pytest.mark.parametrize(
    "identifiers",
    (
        tuple(str(1000 + i) for i in range(21)),
        ("1000", "1000"),
        ("not-a-listing",),
    ),
)
async def test_browse_evidence_rejects_unbounded_or_invalid_listing_sets(
    tmp_path: Path, identifiers: tuple[str, ...]
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        with pytest.raises(ValueError, match="twenty unique"):
            _ = await workspace_listing_projections(
                ReviewApplication(database, tmp_path),
                identifiers,
                runs=(),
                as_of_completion_sequence=0,
                maximum_object_rowid=0,
                product_guide_record_identifier=None,
            )
