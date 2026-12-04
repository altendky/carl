"""Bulk dispositions honor an actor's own claim without weakening race fences."""

# Reuse retained marketplace fixtures; every publication uses the real SQLite fence.
# pyright: reportPrivateUsage=false

import hashlib
import json
from pathlib import Path
from time import time_ns

import pytest

from carl._tests.test_mixed_bulk_review import _workspace
from carl._tests.test_review_workspace import _provenance
from carl.core.models import CodeProvenance
from carl.core.review_errors import ReviewInputError
from carl.core.review_workspace import (
    AcquireReviewBatchRequest,
    CreateReviewWorkspaceRequest,
    ListingReviewInput,
    RecordListingReviewsRequest,
    RecordWorkspaceBulkReviewRequest,
    ReviewBatchAcquisition,
    ReviewDisposition,
    review_mutation_request_sha256,
)
from carl.io.sqlite import Database
from carl.review import ReviewApplication

pytestmark = pytest.mark.anyio


async def _provenance_async() -> CodeProvenance:
    return _provenance()


def _bulk(workspace: str, **updates: object) -> RecordWorkspaceBulkReviewRequest:
    return RecordWorkspaceBulkReviewRequest.model_validate(
        {
            "request_identifier": "bulk",
            "workspace_record_identifier": workspace,
            "disposition": "rejected",
            **updates,
        }
    )


@pytest.mark.parametrize(
    "provided", ({"claim_token": "token"}, {"claim_owner_identifier": "owner"})
)
def test_bulk_claim_credentials_accept_token_or_owner(provided: dict[str, str]) -> None:
    request = _bulk("workspace", **provided)
    assert request.claim_token == provided.get("claim_token")
    assert request.claim_owner_identifier == provided.get("claim_owner_identifier")


def test_adding_optional_claim_credentials_preserves_unclaimed_command_replay_hash() -> None:
    request = _bulk("workspace")
    value = request.model_dump(
        mode="json", exclude={"request_identifier", "claim_token", "claim_owner_identifier"}
    )
    encoded = json.dumps(
        {"action": "record_workspace_bulk_review", "request_schema_version": 1, "request": value},
        allow_nan=False,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode()
    assert (
        review_mutation_request_sha256("record_workspace_bulk_review", request)
        == hashlib.sha256(encoded).hexdigest()
    )


@pytest.mark.parametrize("credentials", ("token", "owner", "both"))
async def test_bulk_accepts_own_claim_releases_only_reviewed_members_and_replays(
    tmp_path: Path,
    credentials: str,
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
        unreviewed_claim_member = acquired.lease.listing_identifiers[-1]
        request = _bulk(
            workspace.record_identifier,
            claim_token=None if credentials == "owner" else acquired.lease.claim_token,
            claim_owner_identifier=None if credentials == "token" else "owner",
            exclude_listing_identifiers=[unreviewed_claim_member],
        )
        result = await app.record_workspace_bulk_review(request)
        assert result.recorded_count == 1
        assert result.selection_member_count == 2
        assert result.candidate_listings_examined == 2
        claims = await database.active_review_claims(
            workspace_record_identifier=workspace.record_identifier, now_utc_ns=time_ns()
        )
        assert len(claims) == 1
        assert claims[0].listing_identifiers == (unreviewed_claim_member,)
        assert claims[0].claim_token == acquired.lease.claim_token
        assert await app.record_workspace_bulk_review(request) == result
        final = await app.record_workspace_bulk_review(
            request.model_copy(
                update={"request_identifier": "last-member", "exclude_listing_identifiers": ()}
            )
        )
        assert final.recorded_count == 1
        assert (
            await database.active_review_claims(
                workspace_record_identifier=workspace.record_identifier, now_utc_ns=time_ns()
            )
            == ()
        )
        # Replaying the original command remains valid after its claim is consumed.
        assert await app.record_workspace_bulk_review(request) == result


@pytest.mark.parametrize("invalid", ("token", "owner", "expired", "workspace"))
async def test_wrong_or_expired_own_claim_cannot_publish_bulk_reviews(
    tmp_path: Path, invalid: str
) -> None:
    now = [time_ns()]
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(
            database, tmp_path, code_provenance=_provenance_async, utc_now_ns=lambda: now[0]
        )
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
        target_workspace = workspace
        if invalid == "workspace":
            target_workspace = await app.create_review_workspace(
                CreateReviewWorkspaceRequest(
                    name="Other workspace",
                    search_run_record_identifier=workspace.search_run_record_identifier,
                )
            )
        if invalid == "expired":
            now[0] = acquired.lease.lease_expires_at_utc_ns
        request = _bulk(
            target_workspace.record_identifier,
            claim_token="wrong" if invalid == "token" else acquired.lease.claim_token,
            claim_owner_identifier="wrong" if invalid == "owner" else "owner",
        )
        with pytest.raises(ReviewInputError, match="claim"):
            await app.record_workspace_bulk_review(request)
        assert (
            await database.latest_listing_reviews(
                workspace_record_identifier=workspace.record_identifier,
                listing_identifiers=acquired.lease.listing_identifiers,
            )
            == {}
        )


async def test_other_claim_outside_owned_scope_does_not_block_publication(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path, code_provenance=_provenance_async)
        workspace = await _workspace(app, 3)
        acquired = await app.acquire_review_batch(
            AcquireReviewBatchRequest(
                workspace_record_identifier=workspace.record_identifier,
                request_identifier="own",
                owner_identifier="owner",
                page_size=2,
                include_travel=False,
            )
        )
        assert acquired.lease is not None
        original = database.publish_workspace_bulk_review_records
        other = []

        async def racing(**kwargs):
            other.append(
                await app.acquire_review_batch(
                    AcquireReviewBatchRequest(
                        workspace_record_identifier=workspace.record_identifier,
                        request_identifier="other",
                        owner_identifier="other",
                        page_size=1,
                        include_travel=False,
                    )
                )
            )
            return await original(**kwargs)

        monkeypatch.setattr(database, "publish_workspace_bulk_review_records", racing)
        result = await app.record_workspace_bulk_review(
            _bulk(
                workspace.record_identifier,
                claim_token=acquired.lease.claim_token,
                claim_owner_identifier="owner",
            )
        )
        assert result.recorded_count == 2
        reviews = await database.latest_listing_reviews(
            workspace_record_identifier=workspace.record_identifier,
            listing_identifiers=acquired.lease.listing_identifiers,
        )
        assert set(reviews) == set(acquired.lease.listing_identifiers)
        claims = await database.active_review_claims(
            workspace_record_identifier=workspace.record_identifier, now_utc_ns=time_ns()
        )
        assert {claim.owner_identifier for claim in claims} == {"other"}


async def test_review_head_changed_after_bulk_snapshot_rejects_whole_publication(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path, code_provenance=_provenance_async)
        workspace = await _workspace(app, 2)
        acquired = await app.acquire_review_batch(
            AcquireReviewBatchRequest(
                workspace_record_identifier=workspace.record_identifier,
                request_identifier="own",
                owner_identifier="owner",
                page_size=2,
                include_travel=False,
            )
        )
        assert acquired.lease is not None
        original = database.publish_workspace_bulk_review_records
        assert isinstance(acquired, ReviewBatchAcquisition)
        lease = acquired.lease
        assert lease is not None
        reviewed = acquired.batch.items[0].projection

        async def racing(**kwargs):
            await app.record_listing_reviews(
                RecordListingReviewsRequest(
                    request_identifier="concurrent-review",
                    workspace_record_identifier=workspace.record_identifier,
                    batch_record_identifier=acquired.batch.record_identifier,
                    claim_token=lease.claim_token,
                    claim_owner_identifier="owner",
                    reviews=(
                        ListingReviewInput(
                            listing_identifier=reviewed.listing_identifier,
                            projection_revision=reviewed.projection_revision,
                            disposition=ReviewDisposition.PROMISING,
                        ),
                    ),
                )
            )
            return await original(**kwargs)

        monkeypatch.setattr(database, "publish_workspace_bulk_review_records", racing)
        with pytest.raises(ReviewInputError, match="concurrently"):
            await app.record_workspace_bulk_review(
                _bulk(
                    workspace.record_identifier,
                    claim_token=acquired.lease.claim_token,
                    claim_owner_identifier="owner",
                )
            )
        reviews = await database.latest_listing_reviews(
            workspace_record_identifier=workspace.record_identifier,
            listing_identifiers=acquired.lease.listing_identifiers,
        )
        assert tuple(reviews) == (reviewed.listing_identifier,)
        assert reviews[reviewed.listing_identifier].disposition == ReviewDisposition.PROMISING
