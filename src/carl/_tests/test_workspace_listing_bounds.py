"""Workspace browsing bounds SQL, scans and bytes without losing continuation."""

# Exercise actual retained marketplace evidence and the pooled reader lifecycle.
# pyright: reportPrivateUsage=false

from pathlib import Path
from time import monotonic
from typing import Any

import apsw
import pytest

from carl import workspace_listing_index
from carl._tests.test_compact_review import _projection
from carl._tests.test_marketplace_listing import _publish, _record
from carl._tests.test_mixed_bulk_review import _workspace
from carl._tests.test_review_workspace import _provenance
from carl._tests.test_travel_record_lookup import _completed
from carl.core.composed_projection import (
    ComposedField,
    ComposedListingFilters,
    ComposedPreviewImage,
    ListingStatus,
    ProjectionGalleryImageDescriptor,
)
from carl.core.models import CodeProvenance, RecordDraft
from carl.core.review_errors import ReviewInputError
from carl.core.review_workspace import ListWorkspaceListingsRequest
from carl.io.sqlite import Database
from carl.review import ReviewApplication

pytestmark = pytest.mark.anyio


async def _code_provenance() -> CodeProvenance:
    return _provenance()


async def test_native_reader_deadline_interrupts_and_leaves_pool_reusable(tmp_path: Path) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        started = monotonic()
        with pytest.raises(apsw.InterruptError):
            async with database._connections.reader_with_deadline(started + 0.02) as connection:
                await (
                    await connection.execute(
                        "WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<100000000) SELECT sum(x) FROM n"
                    )
                ).fetchone()
        assert monotonic() - started < 2
        async with database._connections.reader() as connection:
            assert await (await connection.execute("SELECT 42")).fetchone() == (42,)
        assert database._connections._reader_deadlines == {}


async def test_legacy_large_candidate_request_is_capped_before_hydration(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path, code_provenance=_code_provenance)
        workspace = await _workspace(app, 1)
        original = workspace_listing_index.listing_candidates
        limits: list[int] = []

        async def candidates(*args: Any, **kwargs: Any):
            limits.append(int(kwargs["limit"]))
            return await original(*args, **kwargs)

        monkeypatch.setattr(workspace_listing_index, "listing_candidates", candidates)
        await app.list_workspace_listings(
            ListWorkspaceListingsRequest(
                workspace_record_identifier=workspace.record_identifier,
                maximum_candidate_listings_examined=10_000,
                include_travel=False,
            )
        )
        assert limits == [501]  # Five hundred candidates plus a continuation lookahead.


async def test_oversized_first_row_shrinks_with_explicit_metadata(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path, code_provenance=_code_provenance)
        workspace = await _workspace(app, 1)
        projection = _projection("100000000000", None)
        assert projection.title is not None
        field = ComposedField(value="x" * 480, evidence=projection.title.evidence)
        projection = projection.model_copy(
            update={
                **dict.fromkeys(
                    ("title", "price", "location", "condition", "shipping", "last_sale"), field
                ),
                "preview_image": ComposedPreviewImage(
                    descriptor=ProjectionGalleryImageDescriptor(
                        gallery_order=0,
                        gallery_reference_record_identifier=None,
                        original_url="https://example.test/" + "x" * 1900,
                        photo_identifier=None,
                        image_result_record_identifier=None,
                        image_artifact_identifier=None,
                        download_state="not_requested",
                        sha256=None,
                        media_type=None,
                    ),
                    evidence=projection.title.evidence,
                ),
            }
        )

        async def candidates(*_args: object, **_kwargs: object):
            return ((projection.listing_identifier, ("fb-run",)),)

        async def projections(*_args: object, **_kwargs: object):
            return (projection,)

        monkeypatch.setattr(workspace_listing_index, "listing_candidates", candidates)
        monkeypatch.setattr(workspace_listing_index, "workspace_listing_projections", projections)
        page = await app.list_workspace_listings(
            ListWorkspaceListingsRequest(
                workspace_record_identifier=workspace.record_identifier,
                include_preview_images=True,
                include_travel=False,
                response_byte_budget=4096,
            )
        )
        assert len(page.listings) == 1
        assert page.response_bytes == len(page.model_dump_json().encode()) <= 4096
        assert {"title", "price", "location"}.issubset(page.listings[0].truncated_fields)


async def test_index_skips_full_projection_and_history_and_obeys_byte_budget(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path, code_provenance=_code_provenance)
        workspace = await _workspace(app, 20)

        async def forbidden(*_args: object, **_kwargs: object):
            pytest.fail("Browsing must not hydrate full review evidence")

        monkeypatch.setattr(ReviewApplication, "list_composed_search", forbidden)
        monkeypatch.setattr(ReviewApplication, "_projection_galleries", forbidden)
        monkeypatch.setattr(ReviewApplication, "_projection_analyses_by_listing", forbidden)
        request = ListWorkspaceListingsRequest(
            workspace_record_identifier=workspace.record_identifier,
            page_size=100,
            response_byte_budget=4096,
            include_travel=False,
            text_query="EYEpiece",
        )
        seen: list[str] = []
        for _ in range(20):
            page = await app.list_workspace_listings(request)
            assert page.response_bytes == len(page.model_dump_json().encode()) <= 4096
            assert page.listings
            seen.extend(item.listing_identifier for item in page.listings)
            assert all(item.projection_revision_sha256 is None for item in page.listings)
            assert all(item.analysis_available is None for item in page.listings)
            if page.next_cursor is None:
                break
            assert page.has_more and page.scan_stop_reason == "response_byte_limit"
            with pytest.raises(ReviewInputError, match="different filters"):
                await app.list_workspace_listings(
                    request.model_copy(
                        update={"cursor": page.next_cursor, "location_query": "Elsewhere"}
                    )
                )
            request = request.model_copy(update={"cursor": page.next_cursor})
        else:
            pytest.fail("Workspace byte pagination did not terminate")
        assert len(seen) == len(set(seen)) == 40


async def test_empty_filtered_pages_advance_at_candidate_limit(tmp_path: Path) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path, code_provenance=_code_provenance)
        workspace = await _workspace(app, 6)
        request = ListWorkspaceListingsRequest(
            workspace_record_identifier=workspace.record_identifier,
            maximum_candidate_listings_examined=5,
            filters=ComposedListingFilters(statuses=(ListingStatus.SOLD,)),
            include_travel=False,
        )
        examined = 0
        cursors: set[str] = set()
        for _ in range(4):
            page = await app.list_workspace_listings(request)
            assert page.listings == () and page.examined_candidate_listing_count <= 5
            examined += page.examined_candidate_listing_count
            if page.next_cursor is None:
                assert page.scan_stop_reason == "exhausted"
                break
            assert page.next_cursor not in cursors
            cursors.add(page.next_cursor)
            assert page.candidate_examination_limit_reached
            request = request.model_copy(update={"cursor": page.next_cursor})
        assert examined == 12


async def test_combined_text_and_location_filters_use_retained_composed_values(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path, code_provenance=_code_provenance)
        workspace = await _workspace(app, 1)
        await _publish(
            database,
            (
                _record(
                    "located-detail",
                    "listing_observation",
                    item_identifier="256123450000",
                    classification="detail",
                    title="Eyepiece",
                    location_text="York, PA",
                    displayed_price="$10",
                ),
            ),
        )
        request = ListWorkspaceListingsRequest(
            workspace_record_identifier=workspace.record_identifier,
            text_query="EYEpiece",
            location_query="york, pa",
            include_travel=False,
        )
        page = await app.list_workspace_listings(request)
        assert [listing.listing_identifier for listing in page.listings] == ["ebay:256123450000"]
        assert page.next_cursor is None
        mismatch = await app.list_workspace_listings(
            request.model_copy(update={"text_query": "Telescope"})
        )
        assert mismatch.listings == () and not mismatch.has_more


async def test_time_limit_retains_completed_prefix_and_resumes_native_work(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path, code_provenance=_code_provenance)
        workspace = await _workspace(app, 30)
        original = workspace_listing_index.workspace_listing_projections
        calls = 0

        async def slow(*args, **kwargs):
            nonlocal calls
            calls += 1
            if calls == 2:
                async with database._connections.reader() as connection:
                    await (
                        await connection.execute(
                            "WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<100000000) SELECT sum(x) FROM n"
                        )
                    ).fetchone()
            return await original(*args, **kwargs)

        monkeypatch.setattr(workspace_listing_index, "workspace_listing_projections", slow)
        request = ListWorkspaceListingsRequest(
            workspace_record_identifier=workspace.record_identifier,
            page_size=100,
            maximum_scan_seconds=0.5,
            response_byte_budget=32000,
            include_travel=False,
        )
        started = monotonic()
        first = await app.list_workspace_listings(request)
        assert monotonic() - started < 2
        assert first.scan_stop_reason == "time_limit" and first.next_cursor is not None
        assert len(first.listings) == 20
        monkeypatch.setattr(workspace_listing_index, "workspace_listing_projections", original)
        following = await app.list_workspace_listings(
            request.model_copy(update={"cursor": first.next_cursor, "maximum_scan_seconds": 5})
        )
        seen = [item.listing_identifier for item in (*first.listings, *following.listings)]
        assert len(seen) == len(set(seen)) == 60
        assert following.next_cursor is None


async def test_listing_cursor_freezes_membership_and_later_evidence(tmp_path: Path) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path, code_provenance=_code_provenance)
        workspace = await _workspace(app, 2)
        request = ListWorkspaceListingsRequest(
            workspace_record_identifier=workspace.record_identifier,
            page_size=1,
            include_travel=False,
            filters=ComposedListingFilters(statuses=tuple(ListingStatus)),
        )
        first = await app.list_workspace_listings(request)
        assert first.next_cursor is not None
        await _completed(
            database,
            "future-evidence",
            RecordDraft(
                identifier="future-card",
                kind=("carl", "facebook", "search_listing_occurrence"),
                schema_version=1,
                value={
                    "search_run_identifier": "fb-internal",
                    "acquisition_record_identifier": "fb-acquisition",
                    "listing_identifier": "999999999999",
                    "page_ordinal": 1,
                    "edge_index": 99,
                    "original": {"marketplace_listing_title": "Future", "is_live": True},
                },
            ),
            RecordDraft(
                identifier="future-detail",
                kind=("carl", "facebook", "listing_observation"),
                schema_version=1,
                value={
                    "listing_id": "100000000001",
                    "response_classification": "full_listing",
                    "title": "Future detail",
                    "is_live": True,
                },
            ),
        )
        rest = await app.list_workspace_listings(
            request.model_copy(update={"cursor": first.next_cursor, "page_size": 100})
        )
        assert len(rest.listings) == 3
        assert all(item.title == "Eyepiece" for item in rest.listings)
        fresh = await app.list_workspace_listings(request.model_copy(update={"page_size": 100}))
        assert len(fresh.listings) == 5
