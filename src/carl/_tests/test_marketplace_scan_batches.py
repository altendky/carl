"""Mixed review scans share rich evidence reads without changing exact revisions."""

# Projection and query-cost boundaries intentionally exercise private adapters.
# pyright: reportPrivateUsage=false

import json
from decimal import Decimal
from pathlib import Path
from typing import Any

import apsw
import pytest

from carl import marketplace_projection
from carl._tests.test_marketplace_listing import _publish, _record
from carl._tests.test_mixed_bulk_review import _workspace
from carl._tests.test_review_workspace import _provenance
from carl._tests.test_workset_ancestry_bounds import _older_ancestry
from carl.core.composed_projection import (
    ComposedListingFilters,
    GetComposedListingRequest,
    ListComposedSearchRequest,
    ListingStatus,
)
from carl.core.facebook_work import SearchPriceRange
from carl.core.json import encode_json
from carl.core.marketplace_search import Marketplace
from carl.core.models import CodeProvenance
from carl.core.workspace_price_scope import WorkspacePriceRule, WorkspacePriceScope
from carl.io.selected_workspace_scope import expand_workspace_run_ancestry
from carl.io.sqlite import Database
from carl.io.workspace_listing_scan import listing_parent_runs
from carl.marketplace_projection import _boundary, _ebay_projection, _facebook_projection
from carl.review import ReviewApplication

pytestmark = pytest.mark.anyio


async def _code_provenance() -> CodeProvenance:
    return _provenance()


async def test_mixed_scan_batches_rich_reads_and_preserves_full_projection_values(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path, code_provenance=_code_provenance)
        workspace = await _workspace(app, 30)

        def distinct_facebook_titles(connection: apsw.Connection) -> None:
            for index in range(30):
                _ = connection.execute(
                    "UPDATE records SET value_json=json_set(value_json,'$.original.marketplace_listing_title',?) WHERE object_id=?",
                    (f"Facebook title {index}", f"fb-card-{index}"),
                )

        await database._connections.run_write(distinct_facebook_titles)
        await _publish(
            database,
            tuple(
                record
                for index in range(30)
                for record in (
                    _record(
                        f"detail-{index}",
                        "listing_observation",
                        item_identifier=str(256123450000 + index),
                        classification="detail",
                        title=f"Exact title {index}",
                        description="D" * 2_000,
                        gallery_urls=[f"https://example.test/{index}.jpg"],
                    ),
                    _record(
                        f"reference-{index}",
                        "gallery_image_reference",
                        observation_record_identifier=f"detail-{index}",
                        url=f"https://example.test/{index}.jpg",
                    ),
                    _record(
                        f"image-{index}",
                        "image_result",
                        observation_record_identifier=f"detail-{index}",
                        reference_record_identifier=f"reference-{index}",
                        state="saved",
                        url=f"https://example.test/{index}.jpg",
                        sha256="a" * 64,
                    ),
                )
            ),
        )
        roots = app._workspace_current_search_runs(workspace)
        as_of = await database.current_completion_boundary()
        boundary = await _boundary(database)
        expected = {}
        for index in range(30):
            facebook = str(100000000000 + index)
            ebay = "ebay:" + str(256123450000 + index)
            expected[facebook] = await _facebook_projection(
                app, GetComposedListingRequest(listing_identifier=facebook), ("fb-run",), as_of
            )
            expected[ebay] = await _ebay_projection(
                database,
                GetComposedListingRequest(listing_identifier=ebay),
                roots,
                boundary=boundary,
                as_of=as_of,
            )

        ancestry_calls = 0
        parent_graph_calls = 0
        facebook_batches: list[int] = []
        ebay_batches: list[int] = []
        ancestry = ReviewApplication._projection_search_scope
        gallery = ReviewApplication._projection_galleries
        evidence = marketplace_projection._ebay_bulk_evidence
        parents = marketplace_projection.listing_parent_runs

        async def parent_graph(db: Database, **kwargs: Any):
            nonlocal parent_graph_calls
            parent_graph_calls += 1
            return await parents(db, **kwargs)

        async def scoped(application: ReviewApplication, *args: Any, **kwargs: Any):
            nonlocal ancestry_calls
            ancestry_calls += 1
            return await ancestry(application, *args, **kwargs)

        async def galleries(application: ReviewApplication, observations: Any, **kwargs: Any):
            facebook_batches.append(len(observations))
            return await gallery(application, observations, **kwargs)

        async def ebay_evidence(db: Database, items: tuple[str, ...], *args: Any, **kwargs: Any):
            ebay_batches.append(len(items))
            return await evidence(db, items, *args, **kwargs)

        async def no_scalar_facebook(*_args: object, **_kwargs: object):
            pytest.fail("Mixed scans must not hydrate Facebook evidence one listing at a time")

        async def no_repeated_expansion(*_args: object, **_kwargs: object):
            pytest.fail("Concrete scopes and price lineages must share the retained parent graph")

        monkeypatch.setattr(ReviewApplication, "_projection_search_scope", scoped)
        monkeypatch.setattr(ReviewApplication, "_projection_galleries", galleries)
        monkeypatch.setattr(marketplace_projection, "_ebay_bulk_evidence", ebay_evidence)
        monkeypatch.setattr(marketplace_projection, "_facebook_projection", no_scalar_facebook)
        monkeypatch.setattr(marketplace_projection, "expand_search_runs", no_repeated_expansion)
        monkeypatch.setattr(marketplace_projection, "listing_parent_runs", parent_graph)
        page = await app.list_composed_search(
            ListComposedSearchRequest(
                search_run_record_identifier=roots[0],
                additional_search_run_record_identifiers=roots[1:],
                maximum_gallery_images_per_listing=10,
                maximum_analyses_per_listing=5,
                page_size=100,
                include_travel=False,
                workspace_price_scope=WorkspacePriceScope(
                    tracks=(
                        WorkspacePriceRule(
                            track_identifier="facebook",
                            search_run_record_identifier="fb-run",
                            specification_version=1,
                            marketplace=Marketplace.FACEBOOK,
                        ),
                        WorkspacePriceRule(
                            track_identifier="ebay",
                            search_run_record_identifier="ebay-run",
                            specification_version=1,
                            marketplace=Marketplace.EBAY,
                        ),
                    )
                ),
            )
        )
        assert len(page.listings) == len(expected) == 60
        assert page.next_cursor is None
        assert ancestry_calls == 1
        assert parent_graph_calls == 1
        assert sum(facebook_batches) == sum(ebay_batches) == 30
        assert len(facebook_batches) == len(ebay_batches) == 2
        assert all(1 <= size <= 20 for size in (*facebook_batches, *ebay_batches))
        for projection in page.listings:
            assert projection == expected[projection.listing_identifier]
            if projection.listing_identifier.startswith("ebay:"):
                assert projection.description and projection.description.value == "D" * 2_000
                assert projection.gallery and len(projection.gallery.images) == 1
                assert projection.gallery.saved_image_count == 1


async def test_batch_lookahead_does_not_hydrate_past_requested_page_size(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path, code_provenance=_code_provenance)
        workspace = await _workspace(app, 20)
        roots = app._workspace_current_search_runs(workspace)
        hydrated: list[str] = []
        evidence = marketplace_projection._ebay_bulk_evidence

        async def ebay_evidence(db: Database, items: tuple[str, ...], *args: Any, **kwargs: Any):
            hydrated.extend(items)
            return await evidence(db, items, *args, **kwargs)

        monkeypatch.setattr(marketplace_projection, "_ebay_bulk_evidence", ebay_evidence)
        page = await app.list_composed_search(
            ListComposedSearchRequest(
                search_run_record_identifier=roots[0],
                additional_search_run_record_identifiers=roots[1:],
                page_size=1,
                include_travel=False,
            )
        )
        assert len(page.listings) == len(hydrated) == 1
        assert page.next_cursor is not None
        assert page.listings[0].listing_identifier == "ebay:" + hydrated[0]


async def test_shared_concrete_ancestry_preserves_bounded_breadth_first_order(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path, code_provenance=_code_provenance)
        workspace = await _workspace(app, 1)
        await _older_ancestry(database, mixed=True)
        roots = app._workspace_current_search_runs(workspace)
        as_of = await database.current_completion_boundary()
        boundary = await _boundary(database)
        parents = await listing_parent_runs(database, as_of=as_of, boundary=boundary)
        expanded = await expand_workspace_run_ancestry(
            database, roots, as_of=as_of, boundary=boundary, parents=parents
        )
        assert len(expanded) == 204
        for sources in (roots, ("fb-run",), ("ebay-run",)):
            actual = await expand_workspace_run_ancestry(
                database, sources, as_of=as_of, boundary=boundary, parents=parents
            )
            for limit in (1, 17, 100, 101):
                expected = await marketplace_projection.expand_search_runs(
                    database,
                    sources,
                    as_of_completion_sequence=as_of,
                    maximum_object_rowid=boundary,
                    maximum_runs=limit,
                )
                assert actual[:limit] == expected


async def test_search_group_scope_keeps_enabled_execution_expansion(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path, code_provenance=_code_provenance)
        workspace = await _workspace(app, 2)
        calls: list[tuple[str, ...]] = []
        expand = marketplace_projection.expand_search_runs

        async def group_expansion(db: Database, roots: tuple[str, ...], **kwargs: Any):
            calls.append(roots)
            return await expand(db, roots, **kwargs)

        async def no_concrete_expansion(*_args: object, **_kwargs: object):
            pytest.fail("A marketplace group must retain enabled-execution selection semantics")

        monkeypatch.setattr(marketplace_projection, "expand_search_runs", group_expansion)
        monkeypatch.setattr(
            marketplace_projection, "expand_workspace_run_ancestry", no_concrete_expansion
        )
        page = await app.list_composed_search(
            ListComposedSearchRequest(
                search_run_record_identifier=workspace.search_run_record_identifier,
                page_size=100,
                include_travel=False,
            )
        )
        assert len(page.listings) == 4
        assert calls == [(workspace.search_run_record_identifier,)]


@pytest.mark.parametrize("reject_first", (False, True))
async def test_price_membership_only_reads_the_hydrated_window_and_advances_rejections(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, reject_first: bool
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path, code_provenance=_code_provenance)
        workspace = await _workspace(app, 3)
        roots = app._workspace_current_search_runs(workspace)

        def sold_cards(connection: apsw.Connection) -> None:
            for index in range(3):
                value = json.loads(
                    str(
                        next(
                            connection.execute(
                                "SELECT value_json FROM records WHERE object_id=?",
                                (f"fb-card-{index}",),
                            )
                        )[0]
                    )
                )
                value["original"]["is_sold"] = True
                value["original"]["listing_price"] = {
                    "amount": "500" if reject_first and index == 0 else "50",
                    "currency": "USD",
                }
                _ = connection.execute(
                    "UPDATE records SET value_json=? WHERE object_id=?",
                    (encode_json(value), f"fb-card-{index}"),
                )

        await database._connections.run_write(sold_cards)
        membership = Database.facebook_projection_membership_occurrences
        examined: list[tuple[str, ...]] = []

        async def occurrences(db: Database, identifiers: Any, *args: Any, **kwargs: Any):
            examined.append(tuple(identifiers))
            return await membership(db, identifiers, *args, **kwargs)

        monkeypatch.setattr(Database, "facebook_projection_membership_occurrences", occurrences)
        request = ListComposedSearchRequest(
            search_run_record_identifier=roots[0],
            additional_search_run_record_identifiers=roots[1:],
            filters=ComposedListingFilters(statuses=(ListingStatus.SOLD,)),
            page_size=1,
            include_travel=False,
            workspace_price_scope=WorkspacePriceScope(
                tracks=(
                    WorkspacePriceRule(
                        track_identifier="facebook",
                        search_run_record_identifier="fb-run",
                        specification_version=1,
                        marketplace=Marketplace.FACEBOOK,
                        price=SearchPriceRange(
                            currency="USD", minimum=Decimal("0"), maximum=Decimal("100")
                        ),
                    ),
                )
            ),
        )
        first = await app.list_composed_search(request)
        first_index = 1 if reject_first else 0
        assert [item.listing_identifier for item in first.listings] == [
            str(100000000000 + first_index)
        ]
        assert all(len(identifiers) == 1 for identifiers in examined)
        assert {identifier for identifiers in examined for identifier in identifiers} == {
            str(100000000000 + index) for index in range(first_index + 1)
        }
        assert first.next_cursor is not None
        second = await app.list_composed_search(
            request.model_copy(update={"cursor": first.next_cursor})
        )
        assert [item.listing_identifier for item in second.listings] == [
            str(100000000001 + first_index)
        ]
