"""Bulk route refreshes page exact members without provider work or review writes."""

# Reuse retained mixed-marketplace fixtures and inspect atomic publication boundaries.
# pyright: reportPrivateUsage=false

from collections.abc import Sequence
from pathlib import Path
from typing import Any

import pytest

from carl import workspace_route_refresh
from carl._tests.test_marketplace_listing import _publish, _record
from carl._tests.test_mixed_bulk_review import _workspace
from carl._tests.test_review_workspace import _provenance
from carl._tests.test_travel_record_lookup import _completed
from carl._tests.test_workset_ancestry_bounds import _older_ancestry
from carl.core.composed_projection import ListingStatus
from carl.core.json import encode_json
from carl.core.models import CodeProvenance, RecordDraft
from carl.core.review_errors import ReviewInputError
from carl.core.review_workspace import CreateReviewBatchRequest
from carl.core.travel import TravelDestination, TravelEstimate
from carl.core.travel_refresh import (
    REFRESH_LISTING_ROUTE_WORK_KIND,
    TRAVEL_ESTIMATE_RECORD_KIND,
    TravelEstimateRecord,
    TravelRefreshPayload,
    travel_destination_identity,
)
from carl.core.workspace_route_refresh import (
    WORKSPACE_ROUTE_REFRESH_RECEIPT_KIND,
    RequestWorkspaceRouteRefresh,
)
from carl.io.sqlite import Database
from carl.refresh_route_workers import _route_inputs
from carl.review import ReviewApplication
from carl.workspace_route_refresh import request_workspace_route_refresh

pytestmark = pytest.mark.anyio


class NoProviderCalls:
    cached_identity: str | None = "origin"

    async def cached_origin_identity(self) -> str | None:
        return self.cached_identity

    async def origin_identity(self) -> str:
        pytest.fail("Request intake must not resolve an origin")

    async def estimate_many(
        self, destinations: Sequence[TravelDestination]
    ) -> tuple[TravelEstimate, ...]:
        pytest.fail("Request intake must not calculate routes")


async def _code_provenance() -> CodeProvenance:
    return _provenance()


def _app(
    database: Database, root: Path, service: NoProviderCalls | None = None
) -> ReviewApplication:
    return ReviewApplication(
        database,
        root,
        code_provenance=_code_provenance,
        travel_service=service or NoProviderCalls(),
    )


async def test_pages_are_bounded_replayable_and_scope_bound(tmp_path: Path) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = _app(database, tmp_path)
        workspace = await _workspace(app, 3)
        request = RequestWorkspaceRouteRefresh(
            request_identifier="page-1",
            workspace_record_identifier=workspace.record_identifier,
            page_size=2,
        )
        first = await request_workspace_route_refresh(app, request)
        assert first.examined_listing_count == first.created_work_count == 2
        assert first.has_more and first.next_cursor is not None and len(first.next_cursor) < 100
        assert await request_workspace_route_refresh(app, request) == first
        with pytest.raises(ReviewInputError, match="different inputs"):
            await request_workspace_route_refresh(app, request.model_copy(update={"page_size": 3}))
        with pytest.raises(ReviewInputError, match="different scope"):
            await request_workspace_route_refresh(
                app,
                request.model_copy(
                    update={
                        "request_identifier": "bad",
                        "cursor": first.next_cursor,
                        "statuses": (ListingStatus.SOLD,),
                    }
                ),
            )
        with pytest.raises(ReviewInputError, match="different scope"):
            await request_workspace_route_refresh(
                app,
                request.model_copy(
                    update={
                        "request_identifier": "bad-workspace",
                        "cursor": first.next_cursor,
                        "workspace_record_identifier": "another-workspace",
                    }
                ),
            )
        # A later member of an already-frozen run is excluded from this traversal.
        await _publish(
            database,
            (
                _record(
                    "late-card",
                    "search_listing_occurrence",
                    search_run_record_identifier="ebay-run",
                    item_identifier="999999999999",
                    title="Late",
                    listing_state="active",
                ),
            ),
        )
        seen = list(first.listing_identifiers)
        page = first
        for ordinal in range(2, 5):
            if not page.has_more:
                break
            page = await request_workspace_route_refresh(
                app,
                request.model_copy(
                    update={"request_identifier": f"page-{ordinal}", "cursor": page.next_cursor}
                ),
            )
            assert page.examined_listing_count <= 2
            seen.extend(page.listing_identifiers)
        assert not page.has_more
        assert len(seen) == len(set(seen)) == 6
        assert "ebay:999999999999" not in seen
        assert any(identifier.startswith("ebay:") for identifier in seen)
        assert any(identifier.isdecimal() for identifier in seen)
        for identifier in (*first.work_identifiers, *page.work_identifiers):
            work = await database.work(identifier)
            assert work["kind"] == list(REFRESH_LISTING_ROUTE_WORK_KIND)
            payload = TravelRefreshPayload.model_validate_json(encode_json(work["payload"]))
            assert payload.origin_identity is None
            assert payload.request.workspace_record_identifier == workspace.record_identifier
        assert len(await database.records_by_kind(WORKSPACE_ROUTE_REFRESH_RECEIPT_KIND)) == 3


async def test_current_expired_missing_and_settled_routes_and_force(tmp_path: Path) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = _app(database, tmp_path)
        workspace = await _workspace(app, 2)
        current, expired, coverage = "100000000000", "100000000001", "ebay:256123450000"
        inputs = await _route_inputs(database, (current, expired, coverage))
        records = []
        for identifier, estimate in (
            (
                current,
                TravelEstimate(
                    status="ready",
                    distance_meters=10,
                    duration_seconds=1,
                    expires_at_utc="2100-01-01T00:00:00+00:00",
                ),
            ),
            (
                expired,
                TravelEstimate(
                    status="ready",
                    distance_meters=10,
                    duration_seconds=1,
                    expires_at_utc="2000-01-01T00:00:00+00:00",
                ),
            ),
            (
                coverage,
                TravelEstimate(
                    status="unavailable",
                    unavailable_reason="location_outside_coverage",
                    expires_at_utc="2000-01-01T00:00:00+00:00",
                ),
            ),
        ):
            destination, _ = inputs[identifier]
            record = TravelEstimateRecord(
                record_identifier=f"route-{identifier}",
                listing_id=identifier,
                origin_identity="origin",
                destination_identity=travel_destination_identity(destination),
                destination=destination,
                estimate=estimate,
                recorded_at_utc="2026-01-01T00:00:00+00:00",
            )
            records.append(
                RecordDraft(
                    identifier=record.record_identifier,
                    kind=TRAVEL_ESTIMATE_RECORD_KIND,
                    schema_version=1,
                    value=record.model_dump(mode="json"),
                )
            )
        await _completed(database, "route-records", *records)
        request = RequestWorkspaceRouteRefresh(
            request_identifier="missing", workspace_record_identifier=workspace.record_identifier
        )
        result = await request_workspace_route_refresh(app, request)
        assert result.examined_listing_count == result.matching_status_count == 4
        assert result.skipped_current_estimate_count == 2
        assert set(result.listing_identifiers) == {expired, "ebay:256123450001"}
        forced = await request_workspace_route_refresh(
            app,
            request.model_copy(
                update={"request_identifier": "force", "only_missing_or_expired": False}
            ),
        )
        assert forced.requested_listing_count == 4 and forced.skipped_current_estimate_count == 0


async def test_frozen_batch_scope_and_status_filters_ignore_review_claims(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = _app(database, tmp_path)
        workspace = await _workspace(app, 3)
        batch = await app.create_review_batch(
            CreateReviewBatchRequest(
                workspace_record_identifier=workspace.record_identifier,
                page_size=1,
                include_travel=False,
            )
        )

        async def forbidden(*_args: object, **_kwargs: object) -> Any:
            pytest.fail("Routes do not inspect or mutate claims and review dispositions")

        monkeypatch.setattr(ReviewApplication, "_latest_listing_reviews", forbidden)
        monkeypatch.setattr(Database, "active_review_claims", forbidden)
        request = RequestWorkspaceRouteRefresh(
            request_identifier="batch",
            workspace_record_identifier=workspace.record_identifier,
            batch_record_identifier=batch.record_identifier,
        )
        result = await request_workspace_route_refresh(app, request)
        assert result.examined_listing_count == 1
        assert result.listing_identifiers == (batch.items[0].projection.listing_identifier,)
        assert not result.has_more
        sold = await request_workspace_route_refresh(
            app,
            request.model_copy(
                update={"request_identifier": "sold", "statuses": (ListingStatus.SOLD,)}
            ),
        )
        assert sold.skipped_status_count == 1 and sold.requested_listing_count == 0
        wrong_batch = batch.model_copy(update={"workspace_record_identifier": "elsewhere"})

        async def other_batch(_self: ReviewApplication, _identifier: str):
            return wrong_batch

        monkeypatch.setattr(ReviewApplication, "get_review_batch", other_batch)
        with pytest.raises(ReviewInputError, match="different workspace"):
            await request_workspace_route_refresh(
                app, request.model_copy(update={"request_identifier": "wrong-batch"})
            )


async def test_missing_cached_origin_queues_work_without_resolving_it(tmp_path: Path) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        service = NoProviderCalls()
        service.cached_identity = None
        app = _app(database, tmp_path, service)
        workspace = await _workspace(app, 1)
        result = await request_workspace_route_refresh(
            app,
            RequestWorkspaceRouteRefresh(
                request_identifier="no-origin",
                workspace_record_identifier=workspace.record_identifier,
            ),
        )
        assert not result.cached_origin_available and result.requested_listing_count == 2


async def test_old_only_members_beyond_hundred_ancestor_runs_are_reachable(tmp_path: Path) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = _app(database, tmp_path)
        workspace = await _workspace(app, 1)
        await _older_ancestry(database, mixed=True)
        result = await request_workspace_route_refresh(
            app,
            RequestWorkspaceRouteRefresh(
                request_identifier="deep-ancestry",
                workspace_record_identifier=workspace.record_identifier,
                statuses=tuple(ListingStatus),
            ),
        )
        assert result.requested_listing_count == 2
        assert set(result.listing_identifiers) == {"100000000000", "ebay:256123450000"}


async def test_receipt_and_queue_publication_are_atomic(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = _app(database, tmp_path)
        workspace = await _workspace(app, 1)

        async def failed_publication(*_args: object, **_kwargs: object) -> None:
            raise RuntimeError("Receipt publication failed")

        monkeypatch.setattr(Database, "publish_records_operation", failed_publication)
        with pytest.raises(RuntimeError, match="Receipt publication failed"):
            await request_workspace_route_refresh(
                app,
                RequestWorkspaceRouteRefresh(
                    request_identifier="atomic",
                    workspace_record_identifier=workspace.record_identifier,
                ),
            )
        assert await database.records_by_kind(WORKSPACE_ROUTE_REFRESH_RECEIPT_KIND) == ()
        async with database._connections.reader() as connection:
            row = await (
                await connection.execute(
                    'SELECT count(*) FROM work_items WHERE kind_parts_json=\'["carl","travel","refresh_listing"]\''
                )
            ).fetchone()
        assert row == (0,)


async def test_native_timeout_queues_nothing_and_can_be_retried(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = _app(database, tmp_path)
        workspace = await _workspace(app, 1)
        original = workspace_route_refresh._members

        async def slow(*_args: object, **_kwargs: object) -> tuple[str, ...]:
            async with database._connections.reader() as connection:
                await (
                    await connection.execute(
                        "WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<100000000) SELECT sum(x) FROM n"
                    )
                ).fetchone()
            return ()

        monkeypatch.setattr(workspace_route_refresh, "_members", slow)
        request = RequestWorkspaceRouteRefresh(
            request_identifier="deadline",
            workspace_record_identifier=workspace.record_identifier,
            maximum_scan_seconds=0.1,
        )
        with pytest.raises(ReviewInputError, match="no work queued"):
            await request_workspace_route_refresh(app, request)
        assert await database.records_by_kind(WORKSPACE_ROUTE_REFRESH_RECEIPT_KIND) == ()
        monkeypatch.setattr(workspace_route_refresh, "_members", original)
        response = await request_workspace_route_refresh(
            app, request.model_copy(update={"maximum_scan_seconds": 10})
        )
        assert response.requested_listing_count == 2
