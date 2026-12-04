"""Claim credentials bound a bulk disposition before reads and at publication."""

# Use retained marketplace evidence and the real publication transaction.
# pyright: reportPrivateUsage=false

from pathlib import Path
from time import time_ns

import pytest
from pydantic import ValidationError

from carl._tests.test_mixed_bulk_review import _workspace
from carl._tests.test_review_bulk_claim_ownership import _bulk, _provenance_async
from carl.core.models import RecordDraft
from carl.core.review_errors import ReviewInputError
from carl.core.review_workspace import (
    AcquireReviewBatchRequest,
    CreateReviewWorksetRequest,
    CreateSelectionSnapshotRequest,
    ListingIdsSelection,
    ReleaseReviewClaimRequest,
    ReviewWorkset,
    SelectionSnapshotBulkReviewSelection,
    WorksetBulkReviewSelection,
)
from carl.io.sqlite import Database
from carl.review import ReviewApplication

pytestmark = pytest.mark.anyio


@pytest.mark.parametrize("token", (" token", "token ", " "))
def test_bulk_rejects_untrimmed_claim_tokens(token: str) -> None:
    with pytest.raises(ValidationError, match="trimmed"):
        _bulk("workspace", claim_token=token)


async def test_workspace_token_bulk_cannot_expand_hundred_member_claim(tmp_path: Path) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path, code_provenance=_provenance_async)
        workspace = await _workspace(app, 53)
        acquisition = await app.acquire_review_batch(
            AcquireReviewBatchRequest(
                workspace_record_identifier=workspace.record_identifier,
                request_identifier="acquire",
                owner_identifier="owner",
                page_size=100,
                include_travel=False,
            )
        )
        assert acquisition.lease is not None
        lease = acquisition.lease
        assert len(lease.listing_identifiers) == 100
        result = await app.record_workspace_bulk_review(
            _bulk(
                workspace.record_identifier,
                claim_token=lease.claim_token,
                claim_owner_identifier="owner",
                exclude_listing_identifiers=lease.listing_identifiers[:4],
            )
        )
        assert result.candidate_listings_examined == 100
        assert result.selection_member_count == 100
        assert result.explicitly_excluded_count == 4
        assert result.recorded_count == 96
        _, _, projections = await app._workspace_bulk_review_projections(
            workspace, maximum_candidate_listings_examined=1000
        )
        reviews = await database.latest_listing_reviews(
            workspace_record_identifier=workspace.record_identifier,
            listing_identifiers=tuple(item.listing_identifier for item in projections),
        )
        assert set(reviews) == set(lease.listing_identifiers[4:])


async def test_owner_only_bulk_intersects_all_owned_claims(tmp_path: Path) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path, code_provenance=_provenance_async)
        workspace = await _workspace(app, 4)
        owned: set[str] = set()
        other = None
        for index, (owner, size) in enumerate((("owner", 2), ("owner", 1), ("other", 1))):
            acquired = await app.acquire_review_batch(
                AcquireReviewBatchRequest(
                    workspace_record_identifier=workspace.record_identifier,
                    request_identifier=f"acquire-{index}",
                    owner_identifier=owner,
                    page_size=size,
                    include_travel=False,
                )
            )
            assert acquired.lease is not None
            if owner == "owner":
                owned.update(acquired.lease.listing_identifiers)
            else:
                other = acquired.lease
        result = await app.record_workspace_bulk_review(
            _bulk(workspace.record_identifier, claim_owner_identifier="owner")
        )
        assert result.selection_member_count == result.recorded_count == 3
        assert (
            set(
                await database.latest_listing_reviews(
                    workspace_record_identifier=workspace.record_identifier,
                    listing_identifiers=tuple(owned),
                )
            )
            == owned
        )
        assert other is not None
        remaining = await database.active_review_claims(
            workspace_record_identifier=workspace.record_identifier, now_utc_ns=time_ns()
        )
        assert len(remaining) == 1 and remaining[0].claim_token == other.claim_token


@pytest.mark.parametrize("selection_kind", ("workset", "snapshot"))
async def test_explicit_selection_intersects_claim_members(
    tmp_path: Path, selection_kind: str
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path, code_provenance=_provenance_async)
        workspace = await _workspace(app, 3)
        acquired = await app.acquire_review_batch(
            AcquireReviewBatchRequest(
                workspace_record_identifier=workspace.record_identifier,
                request_identifier="acquire",
                owner_identifier="owner",
                page_size=2,
                include_travel=False,
            )
        )
        assert acquired.lease is not None
        members = acquired.lease.listing_identifiers
        _, _, projections = await app._workspace_bulk_review_projections(
            workspace, maximum_candidate_listings_examined=100
        )
        outside = next(
            item.listing_identifier
            for item in projections
            if item.listing_identifier not in members
        )
        explicit = (members[0], outside)
        if selection_kind == "workset":
            workset = await app.create_review_workset(
                CreateReviewWorksetRequest(
                    workspace_record_identifier=workspace.record_identifier,
                    name="Mixed scope",
                    listing_identifiers=explicit,
                )
            )
            assert isinstance(workset, ReviewWorkset)
            selection = WorksetBulkReviewSelection(workset_identifier=workset.workset_identifier)
        else:
            snapshot = await app.create_selection_snapshot(
                CreateSelectionSnapshotRequest(
                    workspace_record_identifier=workspace.record_identifier,
                    selection=ListingIdsSelection(listing_identifiers=explicit),
                )
            )
            selection = SelectionSnapshotBulkReviewSelection(
                selection_snapshot_record_identifier=snapshot.record_identifier
            )
        result = await app.record_workspace_bulk_review(
            _bulk(
                workspace.record_identifier,
                claim_token=acquired.lease.claim_token,
                selection=selection.model_dump(mode="json"),
            )
        )
        assert result.selection_member_count == result.recorded_count == 1
        assert set(
            await database.latest_listing_reviews(
                workspace_record_identifier=workspace.record_identifier,
                listing_identifiers=explicit,
            )
        ) == {members[0]}


async def test_token_scope_rejects_exclusions_outside_claim(tmp_path: Path) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path, code_provenance=_provenance_async)
        workspace = await _workspace(app, 3)
        acquired = await app.acquire_review_batch(
            AcquireReviewBatchRequest(
                workspace_record_identifier=workspace.record_identifier,
                request_identifier="acquire",
                owner_identifier="owner",
                page_size=1,
                include_travel=False,
            )
        )
        assert acquired.lease is not None
        _, _, projections = await app._workspace_bulk_review_projections(
            workspace, maximum_candidate_listings_examined=100
        )
        outside = next(
            item.listing_identifier
            for item in projections
            if item.listing_identifier not in acquired.lease.listing_identifiers
        )
        with pytest.raises(ReviewInputError, match="outside"):
            await app.record_workspace_bulk_review(
                _bulk(
                    workspace.record_identifier,
                    claim_token=acquired.lease.claim_token,
                    exclude_listing_identifiers=(outside,),
                )
            )


@pytest.mark.parametrize("credentials", ("token", "owner"))
async def test_storage_rejects_unclaimed_records_even_when_owned_claim_exists(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, credentials: str
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path, code_provenance=_provenance_async)
        workspace = await _workspace(app, 3)
        acquired = await app.acquire_review_batch(
            AcquireReviewBatchRequest(
                workspace_record_identifier=workspace.record_identifier,
                request_identifier="acquire",
                owner_identifier="owner",
                page_size=1,
                include_travel=False,
            )
        )
        assert acquired.lease is not None
        _, _, projections = await app._workspace_bulk_review_projections(
            workspace, maximum_candidate_listings_examined=100
        )
        outside = next(
            item.listing_identifier
            for item in projections
            if item.listing_identifier not in acquired.lease.listing_identifiers
        )
        original = database.publish_workspace_bulk_review_records

        async def widen(**kwargs):
            first = kwargs["records"][0]
            kwargs["expected_prior_review_identifiers"][outside] = None
            kwargs["records"] = (
                *kwargs["records"],
                RecordDraft(
                    identifier="forged-outside-review",
                    kind=first.kind,
                    schema_version=first.schema_version,
                    value={
                        **first.value,
                        "record_identifier": "forged-outside-review",
                        "listing_identifier": outside,
                    },
                ),
            )
            return await original(**kwargs)

        monkeypatch.setattr(database, "publish_workspace_bulk_review_records", widen)
        with pytest.raises(ReviewInputError, match="concurrently"):
            await app.record_workspace_bulk_review(
                _bulk(
                    workspace.record_identifier,
                    claim_token=acquired.lease.claim_token if credentials == "token" else None,
                    claim_owner_identifier="owner" if credentials == "owner" else None,
                )
            )
        assert (
            await database.latest_listing_reviews(
                workspace_record_identifier=workspace.record_identifier,
                listing_identifiers=(outside, *acquired.lease.listing_identifiers),
            )
            == {}
        )


async def test_claim_released_after_preparation_fails_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path, code_provenance=_provenance_async)
        workspace = await _workspace(app, 2)
        acquired = await app.acquire_review_batch(
            AcquireReviewBatchRequest(
                workspace_record_identifier=workspace.record_identifier,
                request_identifier="acquire",
                owner_identifier="owner",
                page_size=2,
                include_travel=False,
            )
        )
        assert acquired.lease is not None
        lease = acquired.lease
        original = database.publish_workspace_bulk_review_records

        async def release_then_publish(**kwargs):
            await app.release_review_claim(
                ReleaseReviewClaimRequest(
                    request_identifier="release",
                    claim_token=lease.claim_token,
                    owner_identifier="owner",
                )
            )
            return await original(**kwargs)

        monkeypatch.setattr(database, "publish_workspace_bulk_review_records", release_then_publish)
        with pytest.raises(ReviewInputError, match="claim"):
            await app.record_workspace_bulk_review(
                _bulk(workspace.record_identifier, claim_token=lease.claim_token)
            )
        assert (
            await database.latest_listing_reviews(
                workspace_record_identifier=workspace.record_identifier,
                listing_identifiers=lease.listing_identifiers,
            )
            == {}
        )
