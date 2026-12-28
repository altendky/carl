"""Bulk review reversals preserve evidence and restore only the selected review heads."""

# Exercise the real publication transaction and retained marketplace fixtures.
# pyright: reportPrivateUsage=false

from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

import pytest

from carl._tests.test_mixed_bulk_review import _workspace
from carl._tests.test_review_workspace import _provenance
from carl.core.models import CodeProvenance
from carl.core.review_errors import ReviewInputError
from carl.core.review_retractions import (
    BULK_REVIEW_REVERSION_KIND,
    LISTING_REVIEW_RETRACTION_KIND,
    RevertWorkspaceBulkReviewRequest,
    RevertWorkspaceBulkReviewResult,
)
from carl.core.review_workspace import (
    LISTING_REVIEW_KIND,
    RecordWorkspaceBulkReviewRequest,
    ReviewDisposition,
    ReviewState,
)
from carl.io.review_retractions import revert_workspace_bulk_review
from carl.io.sqlite import Database
from carl.review import ReviewApplication

pytestmark = pytest.mark.anyio
_LISTINGS = ("100000000000", "100000000001", "ebay:256123450000", "ebay:256123450001")


async def _code_provenance() -> CodeProvenance:
    return _provenance()


async def _revert(
    database: Database, request: RevertWorkspaceBulkReviewRequest
) -> RevertWorkspaceBulkReviewResult:
    now = datetime.now(UTC).isoformat()
    return await revert_workspace_bulk_review(
        database,
        request,
        operation_identifier=str(uuid4()),
        new_identifier=lambda: str(uuid4()),
        provenance=_provenance(),
        invocation={},
        started_at_utc=now,
        ended_at_utc=now,
        duration_ns=0,
    )


async def test_partial_reversion_restores_unreviewed_and_preserves_claim_members(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path, code_provenance=_code_provenance)
        workspace = await _workspace(app, 2)
        original = await app.record_workspace_bulk_review(
            RecordWorkspaceBulkReviewRequest(
                request_identifier="source",
                workspace_record_identifier=workspace.record_identifier,
                disposition=ReviewDisposition.REJECTED,
            )
        )
        assert original.recorded_count == 4
        before = await database.latest_listing_reviews(
            workspace_record_identifier=workspace.record_identifier, listing_identifiers=_LISTINGS
        )
        request = RevertWorkspaceBulkReviewRequest(
            request_identifier="revert",
            operation_identifier=original.operation_identifier,
            exclude_listing_identifiers=(_LISTINGS[0], "999999999999"),
        )
        reverted = await _revert(database, request)
        assert reverted.source_review_count == 4
        assert reverted.preserved_count == 1
        assert reverted.reverted_count == reverted.review_heads_changed_count == 3
        assert reverted.already_reverted_count == 0
        after = await database.latest_listing_reviews(
            workspace_record_identifier=workspace.record_identifier, listing_identifiers=_LISTINGS
        )
        assert after == {_LISTINGS[0]: before[_LISTINGS[0]]}
        # Retraction is append-only: all four original reviews remain readable.
        assert len(await database.records_by_kind(LISTING_REVIEW_KIND)) == 4
        assert len(await database.records_by_kind(LISTING_REVIEW_RETRACTION_KIND)) == 3
        assert len(await database.records_by_kind(BULK_REVIEW_REVERSION_KIND)) == 1
        assert await _revert(database, request) == reverted
        repeated = await _revert(
            database, request.model_copy(update={"request_identifier": "again"})
        )
        assert repeated.reverted_count == repeated.review_heads_changed_count == 0
        assert repeated.already_reverted_count == 3
        assert len(await database.records_by_kind(LISTING_REVIEW_RETRACTION_KIND)) == 3
        with pytest.raises(ReviewInputError, match="different request"):
            await _revert(database, request.model_copy(update={"exclude_listing_identifiers": ()}))


async def test_reversion_exposes_prior_reviews_without_overwriting_later_reviews(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path, code_provenance=_code_provenance)
        workspace = await _workspace(app, 2)
        request = RecordWorkspaceBulkReviewRequest(
            request_identifier="prior",
            workspace_record_identifier=workspace.record_identifier,
            disposition=ReviewDisposition.PROMISING,
            include_review_states=tuple(ReviewState),
        )
        await app.record_workspace_bulk_review(request)
        prior = await database.latest_listing_reviews(
            workspace_record_identifier=workspace.record_identifier, listing_identifiers=_LISTINGS
        )
        source = await app.record_workspace_bulk_review(
            request.model_copy(
                update={"request_identifier": "source", "disposition": ReviewDisposition.REJECTED}
            )
        )
        await app.record_workspace_bulk_review(
            request.model_copy(
                update={
                    "request_identifier": "later",
                    "exclude_listing_identifiers": _LISTINGS[:-1],
                    "note": "New deliberate decision",
                }
            )
        )
        later = await database.latest_listing_reviews(
            workspace_record_identifier=workspace.record_identifier, listing_identifiers=_LISTINGS
        )
        result = await _revert(
            database,
            RevertWorkspaceBulkReviewRequest(
                request_identifier="restore",
                operation_identifier=source.operation_identifier,
            ),
        )
        assert result.reverted_count == 4 and result.review_heads_changed_count == 3
        after = await database.latest_listing_reviews(
            workspace_record_identifier=workspace.record_identifier, listing_identifiers=_LISTINGS
        )
        assert after == {**prior, _LISTINGS[-1]: later[_LISTINGS[-1]]}
        assert len(await database.records_by_kind(LISTING_REVIEW_KIND)) == 9


@pytest.mark.parametrize("source", ("missing", "workspace_operation", "failed_bulk"))
async def test_only_exact_completed_bulk_review_operations_can_be_reverted(
    tmp_path: Path, source: str
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path, code_provenance=_code_provenance)
        workspace = await _workspace(app, 2)
        bulk = await app.record_workspace_bulk_review(
            RecordWorkspaceBulkReviewRequest(
                request_identifier="source",
                workspace_record_identifier=workspace.record_identifier,
                disposition=ReviewDisposition.REJECTED,
            )
        )
        identifier = "missing"
        if source == "workspace_operation":
            async with database._connections.reader() as connection:
                row = await (
                    await connection.execute(
                        "SELECT created_by_operation_id FROM objects WHERE id=?",
                        (workspace.record_identifier,),
                    )
                ).fetchone()
            assert row is not None
            identifier = str(row[0])
        elif source == "failed_bulk":
            identifier = bulk.operation_identifier
            async with database._connections.writer() as connection:
                await connection.execute(
                    "UPDATE operations SET state='failed' WHERE id=?", (identifier,)
                )
        with pytest.raises(ReviewInputError, match="exact completed bulk-review"):
            await _revert(
                database,
                RevertWorkspaceBulkReviewRequest(
                    request_identifier="invalid", operation_identifier=identifier
                ),
            )
        assert len(await database.records_by_kind(LISTING_REVIEW_RETRACTION_KIND)) == 0


@pytest.mark.parametrize("failure_phase", ("publication", "marker"))
async def test_reversion_failure_rolls_back_receipt_retractions_and_operation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failure_phase: str
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path, code_provenance=_code_provenance)
        workspace = await _workspace(app, 2)
        bulk = await app.record_workspace_bulk_review(
            RecordWorkspaceBulkReviewRequest(
                request_identifier="source",
                workspace_record_identifier=workspace.record_identifier,
                disposition=ReviewDisposition.REJECTED,
            )
        )
        async with database._connections.reader() as connection:
            before = await (await connection.execute("SELECT count(*) FROM operations")).fetchone()
        original = Database._complete_operation

        async def fail_after_publication(*args: object, **kwargs: object) -> None:
            await original(*args, **kwargs)  # pyright: ignore[reportArgumentType]
            raise RuntimeError("injected publication failure")

        request = RevertWorkspaceBulkReviewRequest(
            request_identifier="atomic", operation_identifier=bulk.operation_identifier
        )
        if failure_phase == "publication":
            monkeypatch.setattr(Database, "_complete_operation", fail_after_publication)
            with pytest.raises(RuntimeError, match="injected"):
                await _revert(database, request)
        else:

            def fail_marker(_cursor: object, statement: str, _bindings: object) -> bool:
                if statement.startswith("INSERT INTO review_listing_retractions"):
                    raise RuntimeError("injected marker failure")
                return True

            async with database._connections.writer() as connection:
                connection.set_exec_trace(fail_marker)
                try:
                    with pytest.raises(RuntimeError, match="injected"):
                        await _revert(database, request)
                finally:
                    connection.set_exec_trace(None)
        assert await database.records_by_kind(LISTING_REVIEW_RETRACTION_KIND) == ()
        assert await database.records_by_kind(BULK_REVIEW_REVERSION_KIND) == ()
        async with database._connections.reader() as connection:
            assert await (
                await connection.execute("SELECT count(*) FROM review_listing_retractions")
            ).fetchone() == (0,)
            assert (
                await (await connection.execute("SELECT count(*) FROM operations")).fetchone()
                == before
            )
