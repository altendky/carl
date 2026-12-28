"""Issued review leases remain releasable after their members are recorded."""

from pathlib import Path
from time import time_ns

import pytest

from carl._tests.test_mixed_bulk_review import _workspace
from carl._tests.test_review_workspace import _provenance
from carl.core.json import encode_json
from carl.core.models import CodeProvenance
from carl.core.review_errors import ReviewInputError
from carl.core.review_workspace import (
    AcquireReviewBatchRequest,
    ListingReviewInput,
    RecordListingReviewsRequest,
    RecordWorkspaceBulkReviewRequest,
    ReleaseReviewClaimRequest,
    RenewReviewClaimRequest,
    ReviewDisposition,
    ReviewProjectionRevisionReference,
    ReviewState,
)
from carl.io.sqlite import Database
from carl.review import ReviewApplication

pytestmark = pytest.mark.anyio


async def _code_provenance() -> CodeProvenance:
    return _provenance()


@pytest.mark.parametrize("record_method", ("bulk", "listing"))
async def test_release_consumed_claim_returns_zero_and_replays(
    tmp_path: Path, record_method: str
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path, code_provenance=_code_provenance)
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
        if record_method == "bulk":
            await app.record_workspace_bulk_review(
                RecordWorkspaceBulkReviewRequest(
                    request_identifier="record",
                    workspace_record_identifier=workspace.record_identifier,
                    disposition=ReviewDisposition.REJECTED,
                    claim_token=lease.claim_token,
                )
            )
        else:
            await app.record_listing_reviews(
                RecordListingReviewsRequest(
                    request_identifier="record",
                    workspace_record_identifier=workspace.record_identifier,
                    batch_record_identifier=acquired.batch.record_identifier,
                    claim_token=lease.claim_token,
                    reviews=tuple(
                        ListingReviewInput(
                            listing_identifier=item.projection.listing_identifier,
                            projection_revision=ReviewProjectionRevisionReference(
                                aggregate_sha256=item.projection.projection_revision.aggregate_sha256
                            ),
                        )
                        for item in acquired.batch.items
                    ),
                )
            )
        assert not await database.active_review_claims(
            workspace_record_identifier=workspace.record_identifier, now_utc_ns=time_ns()
        )
        request = ReleaseReviewClaimRequest(
            request_identifier="release",
            claim_token=lease.claim_token,
            owner_identifier="owner",
        )
        released = await app.release_review_claim(request)
        assert released.released_listing_count == 0
        assert await app.release_review_claim(request) == released
        again = await app.release_review_claim(
            request.model_copy(update={"request_identifier": "release-again"})
        )
        assert again.released_listing_count == 0


@pytest.mark.parametrize("invalid", ("token", "owner"))
async def test_release_consumed_claim_preserves_token_and_owner_fences(
    tmp_path: Path, invalid: str
) -> None:
    now = [time_ns()]
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(
            database,
            tmp_path,
            code_provenance=_code_provenance,
            utc_now_ns=lambda: now[0],
        )
        workspace = await _workspace(app, 1)
        acquired = await app.acquire_review_batch(
            AcquireReviewBatchRequest(
                workspace_record_identifier=workspace.record_identifier,
                request_identifier="acquire",
                owner_identifier="owner",
                include_travel=False,
            )
        )
        assert acquired.lease is not None
        await app.record_workspace_bulk_review(
            RecordWorkspaceBulkReviewRequest(
                request_identifier="record",
                workspace_record_identifier=workspace.record_identifier,
                disposition=ReviewDisposition.REJECTED,
                claim_token=acquired.lease.claim_token,
            )
        )
        with pytest.raises(ReviewInputError, match="missing, expired, or owned elsewhere"):
            await app.release_review_claim(
                ReleaseReviewClaimRequest(
                    request_identifier="release",
                    claim_token="unknown-token"
                    if invalid == "token"
                    else acquired.lease.claim_token,
                    owner_identifier="other-owner" if invalid == "owner" else "owner",
                )
            )


@pytest.mark.parametrize("consumed", (False, True))
async def test_release_known_owned_expired_claim_succeeds_without_touching_new_owner(
    tmp_path: Path, consumed: bool
) -> None:
    now = [time_ns()]
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(
            database,
            tmp_path,
            code_provenance=_code_provenance,
            utc_now_ns=lambda: now[0],
        )
        workspace = await _workspace(app, 1)
        acquired = await app.acquire_review_batch(
            AcquireReviewBatchRequest(
                workspace_record_identifier=workspace.record_identifier,
                request_identifier="acquire",
                owner_identifier="owner",
                include_travel=False,
                lease_duration_seconds=60,
            )
        )
        assert acquired.lease is not None
        if consumed:
            await app.record_workspace_bulk_review(
                RecordWorkspaceBulkReviewRequest(
                    request_identifier="record",
                    workspace_record_identifier=workspace.record_identifier,
                    disposition=ReviewDisposition.REJECTED,
                    claim_token=acquired.lease.claim_token,
                )
            )
        now[0] = acquired.lease.lease_expires_at_utc_ns
        newer = await app.acquire_review_batch(
            AcquireReviewBatchRequest(
                workspace_record_identifier=workspace.record_identifier,
                request_identifier="new-owner-acquire",
                owner_identifier="new-owner",
                include_travel=False,
                include_review_states=tuple(ReviewState),
            )
        )
        new_claims = await database.active_review_claims(
            workspace_record_identifier=workspace.record_identifier, now_utc_ns=now[0]
        )
        released = await app.release_review_claim(
            ReleaseReviewClaimRequest(
                request_identifier="release",
                claim_token=acquired.lease.claim_token,
                owner_identifier="owner",
            )
        )
        assert released.released_listing_count == 0
        assert newer.lease is not None
        assert len(new_claims) == 1
        assert new_claims[0].claim_token == newer.lease.claim_token
        assert (
            await database.active_review_claims(
                workspace_record_identifier=workspace.record_identifier, now_utc_ns=now[0]
            )
            == new_claims
        )
        with pytest.raises(ReviewInputError, match="missing, expired, or owned elsewhere"):
            await app.renew_review_claim(
                RenewReviewClaimRequest(
                    request_identifier="expired-renew",
                    claim_token=acquired.lease.claim_token,
                    owner_identifier="owner",
                )
            )


async def test_zero_release_cost_is_independent_of_claim_history(tmp_path: Path) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path, code_provenance=_code_provenance)
        workspace = await _workspace(app, 1)
        acquired = await app.acquire_review_batch(
            AcquireReviewBatchRequest(
                workspace_record_identifier=workspace.record_identifier,
                request_identifier="acquire",
                owner_identifier="owner",
                include_travel=False,
            )
        )
        assert acquired.lease is not None
        claim_token = acquired.lease.claim_token
        await app.record_workspace_bulk_review(
            RecordWorkspaceBulkReviewRequest(
                request_identifier="record",
                workspace_record_identifier=workspace.record_identifier,
                disposition=ReviewDisposition.REJECTED,
                claim_token=acquired.lease.claim_token,
            )
        )

        async def release_cost(request: str) -> int:
            ticks = 0

            def count() -> bool:
                nonlocal ticks
                ticks += 100
                return False

            async with database._connections.writer() as connection:
                await connection.set_progress_handler(count, nsteps=100, id="claim-release-cost")
                try:
                    released = await app.release_review_claim(
                        ReleaseReviewClaimRequest(
                            request_identifier=request,
                            claim_token=claim_token,
                            owner_identifier="owner",
                        )
                    )
                    assert released.released_listing_count == 0
                finally:
                    await connection.set_progress_handler(None, id="claim-release-cost")
            return ticks

        baseline_cost = await release_cost("baseline-release")
        async with database._connections.writer() as connection:
            operation = await (
                await connection.execute(
                    "SELECT operation_id FROM review_mutation_requests WHERE action='acquire_batch' "
                    "AND request_identifier='acquire'"
                )
            ).fetchone()
            assert operation is not None
            await connection.executemany(
                """INSERT INTO review_mutation_requests(action,request_identifier,request_sha256,
                    request_schema_version,response_schema_version,response_json,operation_id,
                    created_at_utc_ns) VALUES('acquire_batch',? ,?,1,1,?,?,0)""",
                (
                    (
                        f"history-{index}",
                        "0" * 64,
                        encode_json(
                            {
                                "lease": {
                                    "claim_token": f"history-{index}",
                                    "owner_identifier": "owner",
                                }
                            }
                        ),
                        operation[0],
                    )
                    for index in range(20_000)
                ),
            )
        history_cost = await release_cost("history-release")
        assert history_cost < baseline_cost + 500
