"""Bulk reversal restores review state through the public MCP contract."""

from pathlib import Path

import pytest
from mcp import Client

from carl._tests.test_mixed_bulk_review import _workspace
from carl._tests.test_review_workspace import _provenance
from carl.core.models import CodeProvenance
from carl.core.review_workspace import RecordWorkspaceBulkReviewRequest, ReviewDisposition
from carl.io.sqlite import Database
from carl.mcp_server import build_server
from carl.review import ReviewApplication


async def _code_provenance() -> CodeProvenance:
    return _provenance()


@pytest.mark.anyio
async def test_bulk_reversion_preserves_exclusions_and_replays_through_mcp(tmp_path: Path) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path, code_provenance=_code_provenance)
        workspace = await _workspace(app, 2)
        source = await app.record_workspace_bulk_review(
            RecordWorkspaceBulkReviewRequest(
                request_identifier="bulk",
                workspace_record_identifier=workspace.record_identifier,
                disposition=ReviewDisposition.REJECTED,
            )
        )
        arguments = {
            "request": {
                "request_identifier": "undo",
                "operation_identifier": source.operation_identifier,
                "exclude_listing_identifiers": ["100000000000"],
            }
        }
        async with Client(build_server(app)) as client:
            result = await client.call_tool("revert_workspace_bulk_review", arguments)
            assert not result.is_error and result.structured_content is not None
            assert result.structured_content["source_review_count"] == 4
            assert result.structured_content["preserved_count"] == 1
            assert result.structured_content["reverted_count"] == 3
            replay = await client.call_tool("revert_workspace_bulk_review", arguments)
            assert replay.structured_content == result.structured_content
        heads = await database.latest_listing_reviews(
            workspace_record_identifier=workspace.record_identifier,
            listing_identifiers=(
                "100000000000",
                "100000000001",
                "ebay:256123450000",
                "ebay:256123450001",
            ),
        )
        assert tuple(heads) == ("100000000000",)
