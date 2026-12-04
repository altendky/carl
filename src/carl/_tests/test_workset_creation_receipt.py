"""MCP workset creation returns a small receipt while retaining full membership."""

from pathlib import Path

import pytest
from mcp import Client

from carl.core.review_workspace import CreateReviewWorksetRequest, ReviewWorkset
from carl.io.sqlite import Database
from carl.mcp_server import build_server
from carl.review import ReviewApplication

pytestmark = pytest.mark.anyio


async def test_mcp_workset_receipt_omits_members_by_default_and_allows_full_response(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    members = tuple(str(n) for n in range(10000, 11000))
    workset = ReviewWorkset(
        record_identifier="record",
        workset_identifier="workset",
        workspace_record_identifier="workspace",
        name="Shortlist",
        version=1,
        listing_identifiers=members,
        created_at_utc="2026-11-06T00:00:00+00:00",
    )

    async def create(
        _application: ReviewApplication, request: CreateReviewWorksetRequest
    ) -> ReviewWorkset:
        assert set(request.listing_identifiers) <= set(members)
        return workset.model_copy(
            update={"listing_identifiers": tuple(request.listing_identifiers)}
        )

    monkeypatch.setattr(ReviewApplication, "create_review_workset", create)
    async with (
        Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database,
        Client(build_server(ReviewApplication(database, tmp_path))) as client,
    ):
        arguments = {
            "request": {
                "workspace_record_identifier": "workspace",
                "name": "Shortlist",
                "listing_identifiers": list(members),
            }
        }
        compact = await client.call_tool("create_review_workset", arguments)
        assert compact.structured_content is not None
        receipt = compact.structured_content.get("result", compact.structured_content)
        assert receipt["workset_identifier"] == "workset"
        assert receipt["member_count"] == 1000
        assert "listing_identifiers" not in receipt
        full_arguments = {
            "request": {**arguments["request"], "listing_identifiers": list(members[:3])},
            "compact": False,
        }
        full = await client.call_tool("create_review_workset", full_arguments)
        assert full.structured_content is not None
        complete = full.structured_content.get("result", full.structured_content)
        assert complete["listing_identifiers"] == list(members[:3])
        assert workset.listing_identifiers == members
