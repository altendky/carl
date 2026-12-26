"""Current price intent hides history only in current workspace review views."""

from decimal import Decimal
from pathlib import Path
from typing import cast

import pytest

from carl._tests.test_marketplace_listing import _record
from carl._tests.test_mixed_workspace import _complete
from carl._tests.test_review_workspace import _provenance, _search_run_value
from carl._tests.test_workspace_track_revisions import _facebook_search
from carl.core.composed_projection import GetComposedListingRequest, ListComposedSearchRequest
from carl.core.ebay import EbaySearchRequest
from carl.core.facebook_work import SearchPriceRange
from carl.core.marketplace_search import (
    CreateMarketplaceSearchRequest,
    EbaySearchTargetSpecification,
    FacebookSearchTargetSpecification,
    Marketplace,
)
from carl.core.models import CodeProvenance, JsonValue, RecordDraft
from carl.core.review_workspace import (
    AcquireReviewBatchRequest,
    CreateReviewWorkspaceRequest,
    ListWorkspaceListingsRequest,
    ReviewWorkspace,
    ReviseWorkspaceSearchTrackRequest,
    WorkspaceSearchTrack,
)
from carl.core.workspace_price_scope import (
    WorkspacePriceRule,
    WorkspacePriceScope,
    workspace_price_eligibility,
    workspace_price_scope,
)
from carl.io.sqlite import Database
from carl.review import ReviewApplication


def _rule(identifier: str, maximum: str, *, currency: str = "USD") -> WorkspacePriceRule:
    return WorkspacePriceRule(
        track_identifier=identifier,
        search_run_record_identifier=identifier,
        specification_version=2,
        marketplace=Marketplace.FACEBOOK,
        price=SearchPriceRange(currency=currency, minimum=Decimal("10"), maximum=Decimal(maximum)),
    )


@pytest.mark.parametrize(
    ("amount", "currency", "runs", "expected", "warning"),
    (
        ("9.99", "USD", ("old-low",), False, None),
        ("10", "USD", ("old-low",), True, None),
        ("400", "USD", ("old-low",), True, None),
        ("400.01", "USD", ("old-low",), False, None),
        ("600", "USD", ("old-low",), False, None),
        ("600", "USD", ("old-high",), True, None),
        ("600", "USD", ("old-low", "old-high"), True, None),
        ("600", None, ("old-low",), False, "workspace_price_scope_currency_inferred"),
        ("300", None, ("old-low",), True, "workspace_price_scope_currency_inferred"),
        (None, "USD", ("old-low",), True, "workspace_price_scope_price_unknown"),
        ("600", "EUR", ("old-low",), True, "workspace_price_scope_currency_not_comparable"),
        ("600", "USD", ("disabled",), True, "workspace_price_scope_membership_unknown"),
    ),
)
def test_price_scope_uses_actual_lineage_membership_and_preserves_unknowns(
    amount: str | None,
    currency: str | None,
    runs: tuple[str, ...],
    expected: bool,
    warning: str | None,
) -> None:
    scope = WorkspacePriceScope(tracks=(_rule("low", "400"), _rule("high", "800")))
    allowed, warnings = workspace_price_eligibility(
        {"amount_decimal": amount, "currency": currency},
        marketplace=Marketplace.FACEBOOK,
        membership_runs=runs,
        scope=scope,
        lineages={"low": ("low", "old-low"), "high": ("high", "old-high")},
    )
    assert allowed is expected
    assert warnings == (() if warning is None else (warning,))


def test_unbounded_actual_track_and_other_marketplaces_are_unrestricted() -> None:
    unbounded = _rule("high", "800").model_copy(update={"price": None})
    scope = WorkspacePriceScope(tracks=(_rule("low", "400"), unbounded))
    for marketplace, runs in (
        (Marketplace.FACEBOOK, ("low", "high")),
        (Marketplace.EBAY, ("low",)),
    ):
        assert workspace_price_eligibility(
            {"amount_decimal": "999", "currency": "USD"},
            marketplace=marketplace,
            membership_runs=runs,
            scope=scope,
            lineages={"low": ("low",), "high": ("high",)},
        ) == (True, ())


def test_disabled_tracks_are_excluded_from_current_scope() -> None:
    active = WorkspaceSearchTrack(
        track_identifier="active",
        query="griddle",
        marketplace=Marketplace.FACEBOOK,
        current_search_run_record_identifier="run-active",
        creation_work_identifier=None,
        creation_work_state=None,
        origin_search_run_record_identifier="run-active",
        latest_refresh_work_identifier=None,
        latest_refresh_work_state=None,
        search_specification=FacebookSearchTargetSpecification(search=_facebook_search("400")),
    )
    disabled = active.model_copy(
        update={
            "track_identifier": "disabled",
            "enabled": False,
            "search_specification": FacebookSearchTargetSpecification(
                search=_facebook_search("800")
            ),
        }
    )
    scope = workspace_price_scope((active, disabled))
    assert scope is not None
    assert tuple(rule.track_identifier for rule in scope.tracks) == ("active",)
    assert workspace_price_scope((disabled,)) is None


async def _workspace(app: ReviewApplication, *, mixed: bool) -> ReviewWorkspace:
    facebook = FacebookSearchTargetSpecification(search=_facebook_search("800"))
    group = await app.create_marketplace_search(
        CreateMarketplaceSearchRequest(
            targets=(
                facebook,
                EbaySearchTargetSpecification(search=EbaySearchRequest(query="griddle")),
            )
            if mixed
            else (facebook,)
        )
    )
    ids = ("100000000001", "100000000002", "100000000003", "100000000004")
    run = _search_run_value("griddle")
    run["search_run_identifier"] = "fb-internal"
    run["request"] = facebook.search.request.model_dump(mode="json")
    run["traversal_strategy"] = facebook.search.traversal_strategy.model_dump(mode="json")
    cast(dict[str, object], run["traversal"])["unique_listing_identifiers"] = list(ids)
    await _complete(
        app.database,
        group.targets[0].executions[0].work_identifier,
        records=(
            RecordDraft(
                identifier="fb-run",
                kind=("carl", "facebook", "search_run"),
                schema_version=1,
                value=run,
            ),
            *(
                RecordDraft(
                    identifier=f"fb-card-{index}",
                    kind=("carl", "facebook", "search_listing_occurrence"),
                    schema_version=1,
                    value={
                        "search_run_identifier": "fb-internal",
                        "acquisition_record_identifier": "fb-acquisition",
                        "listing_identifier": item,
                        "page_ordinal": 0,
                        "edge_index": index,
                        "original": {
                            "marketplace_listing_title": "Griddle",
                            "is_live": True,
                            "listing_price": {"amount": amount} if amount is not None else None,
                        },
                    },
                )
                for index, (item, amount) in enumerate(
                    zip(ids, ("600", "400", None, "300"), strict=True)
                )
            ),
        ),
        result={"search_run_record_identifier": "fb-run"},
    )
    if mixed:
        await _complete(
            app.database,
            group.targets[1].executions[0].work_identifier,
            records=(
                _record("ebay-run", "search_run", request={"query": "griddle"}, listing_count=1),
                _record(
                    "ebay-card",
                    "search_listing_occurrence",
                    search_run_record_identifier="ebay-run",
                    item_identifier="256123450000",
                    title="Griddle",
                    displayed_price="$900.00",
                    listing_state="active",
                ),
            ),
            result={"search_run_record_identifier": "ebay-run"},
        )
    workspace = await app.create_review_workspace(
        CreateReviewWorkspaceRequest(
            name="Griddle", search_run_record_identifier=group.record_identifier
        )
    )
    await app.revise_workspace_search_track(
        ReviseWorkspaceSearchTrackRequest(
            workspace_record_identifier=workspace.record_identifier,
            track_identifier=group.targets[0].record_identifier,
            expected_version=1,
            search=_facebook_search("400"),
        )
    )
    return await app.get_review_workspace(workspace.record_identifier)


@pytest.mark.anyio
@pytest.mark.parametrize("mixed", (False, True))
async def test_current_spec_filters_before_paging_and_batch_without_changing_history(
    tmp_path: Path, mixed: bool
) -> None:
    async def provenance() -> CodeProvenance:
        return _provenance()

    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path, code_provenance=provenance)
        workspace = await _workspace(app, mixed=mixed)
        request = ListWorkspaceListingsRequest(
            workspace_record_identifier=workspace.record_identifier,
            include_travel=False,
            page_size=1,
        )
        seen: dict[str, tuple[str, ...]] = {}
        cursor = None
        for _ in range(10):
            page = await app.list_workspace_listings(request.model_copy(update={"cursor": cursor}))
            seen.update((item.listing_identifier, item.warnings) for item in page.listings)
            cursor = page.next_cursor
            if cursor is None:
                break
        assert cursor is None
        expected = {"100000000002", "100000000003", "100000000004"}
        if mixed:
            expected.add("ebay:256123450000")
        assert set(seen) == expected
        assert "workspace_price_scope_price_unknown" in seen["100000000003"]
        assert "workspace_price_scope_currency_inferred" in seen["100000000002"]
        raw = await app.list_composed_search(
            ListComposedSearchRequest(search_run_record_identifier="fb-run", include_travel=False)
        )
        assert "100000000001" in {item.listing_identifier for item in raw.listings}
        frozen = await app.get_composed_listing(
            GetComposedListingRequest(
                listing_identifier="100000000001",
                search_run_record_identifier="fb-run",
                include_travel=False,
            )
        )
        assert frozen.price is not None
        assert cast(dict[str, JsonValue], frozen.price.value)["amount_decimal"] == "600"
        _, _, current_bulk = await app._workspace_bulk_review_projections(
            workspace, maximum_candidate_listings_examined=100
        )
        assert {item.listing_identifier for item in current_bulk} == expected
        _, _, explicit_history = await app._workspace_bulk_review_projections(
            workspace,
            maximum_candidate_listings_examined=100,
            selected_listing_identifiers=("100000000001",),
        )
        assert tuple(item.listing_identifier for item in explicit_history) == ("100000000001",)
        batch = await app.acquire_review_batch(
            AcquireReviewBatchRequest(
                workspace_record_identifier=workspace.record_identifier,
                request_identifier="batch",
                owner_identifier="reviewer",
                compact=False,
                include_travel=False,
            )
        )
        assert {item.projection.listing_identifier for item in batch.batch.items} == expected
        assert not batch.has_more


@pytest.mark.anyio
async def test_hidden_candidate_at_scan_limit_returns_continuation(tmp_path: Path) -> None:
    async def provenance() -> CodeProvenance:
        return _provenance()

    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path, code_provenance=provenance)
        workspace = await _workspace(app, mixed=False)
        request = ListWorkspaceListingsRequest(
            workspace_record_identifier=workspace.record_identifier,
            include_travel=False,
            page_size=1,
            maximum_candidate_listings_examined=1,
        )
        first = await app.list_workspace_listings(request)
        assert first.listings == ()
        assert first.candidate_examination_limit_reached
        assert first.next_cursor is not None
        following = await app.list_workspace_listings(
            request.model_copy(update={"cursor": first.next_cursor})
        )
        assert tuple(item.listing_identifier for item in following.listings) == ("100000000002",)


@pytest.mark.anyio
@pytest.mark.parametrize("mixed", (False, True))
async def test_workspace_cursor_rejects_changed_current_price_intent(
    tmp_path: Path, mixed: bool
) -> None:
    async def provenance() -> CodeProvenance:
        return _provenance()

    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path, code_provenance=provenance)
        workspace = await _workspace(app, mixed=mixed)
        request = ListWorkspaceListingsRequest(
            workspace_record_identifier=workspace.record_identifier,
            include_travel=False,
            page_size=1,
        )
        first = await app.list_workspace_listings(request)
        assert first.next_cursor is not None
        track = next(
            track for track in workspace.search_tracks if track.marketplace is Marketplace.FACEBOOK
        )
        await app.revise_workspace_search_track(
            ReviseWorkspaceSearchTrackRequest(
                workspace_record_identifier=workspace.record_identifier,
                track_identifier=track.track_identifier,
                expected_version=2,
                search=_facebook_search("350"),
            )
        )
        with pytest.raises(ValueError, match=r"cursor|scope"):
            await app.list_workspace_listings(
                request.model_copy(update={"cursor": first.next_cursor})
            )
