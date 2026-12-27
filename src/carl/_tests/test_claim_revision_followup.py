"""Compact review pages are sufficient to publish reviews under a caller's claim."""

# Reuse retained marketplace fixtures and exercise the SQLite publication fence.
# pyright: reportPrivateUsage=false

from pathlib import Path

import pytest
from mcp import Client
from pydantic import ValidationError

from carl._tests.test_mixed_bulk_review import _workspace
from carl._tests.test_review_bulk_claim_ownership import _provenance_async
from carl.core.json import encode_json
from carl.core.review_errors import ReviewInputError
from carl.core.review_response_pages import PagedReviewBatchAcquisition
from carl.core.review_workspace import (
    AcquireReviewBatchRequest,
    RecordListingReviewsReceipt,
    RecordListingReviewsRequest,
    RecordListingReviewsResult,
)
from carl.io.sqlite import Database
from carl.mcp_server import build_server
from carl.review import ReviewApplication

pytestmark = pytest.mark.anyio


@pytest.mark.parametrize("credential", ("token", "owner", "both"))
async def test_claimed_compact_revision_resolves_from_stored_batch_and_replays(
    tmp_path: Path,
    credential: str,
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
                compact=True,
            )
        )
        assert isinstance(acquired, PagedReviewBatchAcquisition)
        assert acquired.lease is not None
        item = acquired.batch.items[0].projection
        request = RecordListingReviewsRequest.model_validate(
            {
                "request_identifier": "review",
                "workspace_record_identifier": workspace.record_identifier,
                "batch_record_identifier": acquired.batch.record_identifier,
                "claim_token": acquired.lease.claim_token if credential != "owner" else None,
                "claim_owner_identifier": "owner" if credential != "token" else None,
                "reviews": [
                    {
                        "listing_identifier": item.listing_identifier,
                        "projection_revision": {
                            "aggregate_sha256": item.projection_revision.aggregate_sha256
                        },
                        "disposition": "promising",
                    }
                ],
            }
        )
        wrong_hash = request.model_copy(
            update={
                "reviews": (
                    request.reviews[0].model_copy(
                        update={
                            "projection_revision": request.reviews[
                                0
                            ].projection_revision.model_copy(update={"aggregate_sha256": "0" * 64})
                        }
                    ),
                )
            }
        )
        with pytest.raises(ReviewInputError, match="revision"):
            _ = await app.record_listing_reviews(wrong_hash)
        wrong_owner = request.model_copy(
            update={"claim_token": None, "claim_owner_identifier": "other"}
        )
        with pytest.raises(ReviewInputError, match="claim"):
            _ = await app.record_listing_reviews(wrong_owner)
        stored = await app.get_review_batch(acquired.batch.record_identifier)
        async with Client(build_server(app)) as client:
            unclaimed = await client.call_tool(
                "record_listing_reviews",
                {
                    "request": request.model_dump(
                        mode="json", exclude={"claim_token", "claim_owner_identifier"}
                    )
                },
            )
            assert unclaimed.is_error
            returned = await client.call_tool(
                "record_listing_reviews",
                {"request": {**request.model_dump(mode="json"), "include_records": True}},
            )
            assert not returned.is_error
            full = RecordListingReviewsReceipt.model_validate_json(
                encode_json(returned.structured_content)
            )
            assert full.stored_records is not None
            result = RecordListingReviewsResult(records=full.stored_records)
            replayed = await client.call_tool(
                "record_listing_reviews", {"request": request.model_dump(mode="json")}
            )
            assert not replayed.is_error
            receipt = RecordListingReviewsReceipt.model_validate_json(
                encode_json(replayed.structured_content)
            )
        assert receipt.batch_record_identifier == acquired.batch.record_identifier
        assert [
            (record.record_identifier, record.listing_identifier, record.aggregate_sha256)
            for record in receipt.records
        ] == [
            (
                record.record_identifier,
                record.listing_identifier,
                record.projection_revision.aggregate_sha256,
            )
            for record in result.records
        ]
        assert receipt.stored_records is None
        assert full.records == receipt.records
        assert "scalar_fields_snapshot" not in encode_json(replayed.structured_content)
        assert (
            result.records[0].projection_revision == stored.items[0].projection.projection_revision
        )
        assert await app.record_listing_reviews(request) == result
        claims = await database.active_review_claims(
            workspace_record_identifier=workspace.record_identifier, now_utc_ns=app.utc_now_ns()
        )
        assert len(claims) == 1
        assert claims[0].listing_identifiers == (acquired.lease.listing_identifiers[1],)
        assert claims[0].claim_token == acquired.lease.claim_token


def test_aggregate_revision_requires_a_stored_batch() -> None:
    with pytest.raises(ValidationError, match="requires a review batch"):
        _ = RecordListingReviewsRequest.model_validate(
            {
                "request_identifier": "review",
                "workspace_record_identifier": "workspace",
                "reviews": [
                    {
                        "listing_identifier": "123",
                        "projection_revision": {"aggregate_sha256": "0" * 64},
                    }
                ],
            }
        )
