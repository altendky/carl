"""Refreshes route workspace members they did not observe, once per workspace."""

# Exercise the backfill handler directly with deterministic retained routes.
# pyright: reportPrivateUsage=false

from pathlib import Path
from time import time_ns
from typing import cast

import pytest

from carl._tests.test_mixed_bulk_review import _workspace
from carl._tests.test_travel_record_lookup import _completed
from carl._tests.test_workspace_refresh_routes import _parent
from carl._tests.test_workspace_route_refresh import NoProviderCalls, _app
from carl.core.models import JsonValue, RecordDraft
from carl.core.travel import TravelEstimate
from carl.core.travel_refresh import (
    REFRESH_LISTING_ROUTE_WORK_KIND,
    TRAVEL_ESTIMATE_RECORD_KIND,
    TravelEstimateRecord,
    travel_destination_identity,
)
from carl.core.work import WorkRequester
from carl.core.worker import AttemptContext, CompletedWork
from carl.core.workspace_route_refresh import (
    WORKSPACE_ROUTE_BACKFILL_WORK_KIND,
    WorkspaceRouteBackfillPayload,
    workspace_route_backfill_work,
)
from carl.io.sqlite import Database
from carl.refresh_route_workers import _route_inputs, queue_workspace_refresh_routes
from carl.review import ReviewApplication
from carl.workspace_route_backfill_workers import WorkspaceRouteBackfillDependencies, _backfill

pytestmark = pytest.mark.anyio


async def _retain_routes(database: Database, routes: dict[str, TravelEstimate]) -> None:
    inputs = await _route_inputs(database, tuple(routes))
    records = []
    for identifier, estimate in routes.items():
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


async def _backfill_context(
    database: Database, workspace_identifier: str
) -> tuple[WorkspaceRouteBackfillPayload, AttemptContext]:
    payload = WorkspaceRouteBackfillPayload(
        workspace_record_identifier=workspace_identifier, request_identifier="backfill"
    )
    enqueued = await database.enqueue_work(
        workspace_route_backfill_work(identifier="backfill", payload=payload, not_before_utc_ns=0),
        WorkRequester(
            request_identifier="backfill-request",
            kind=("carl", "test"),
            identifier=workspace_identifier,
            context=None,
        ),
        event_identifier="backfill-event",
        enqueued_at_utc_ns=time_ns(),
    )
    return payload, AttemptContext(
        work_item_identifier=enqueued.work_item_identifier,
        lease_token="lease",
        worker_identifier="worker",
        operation_identifier="operation",
        attempt=1,
    )


async def test_backfill_routes_only_members_without_any_estimate_and_shares_active_jobs(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = _app(database, tmp_path)
        workspace = await _workspace(app, 2)
        current, expired, coverage = "100000000000", "100000000001", "ebay:256123450000"
        missing = "ebay:256123450001"
        await _retain_routes(
            database,
            {
                current: TravelEstimate(
                    status="ready",
                    distance_meters=10,
                    duration_seconds=1,
                    expires_at_utc="2100-01-01T00:00:00+00:00",
                ),
                expired: TravelEstimate(
                    status="ready",
                    distance_meters=10,
                    duration_seconds=1,
                    expires_at_utc="2000-01-01T00:00:00+00:00",
                ),
                coverage: TravelEstimate(
                    status="unavailable",
                    unavailable_reason="location_outside_coverage",
                    expires_at_utc="2000-01-01T00:00:00+00:00",
                ),
            },
        )
        # A search refresh already queued this listing's route; the backfill shares it.
        refresh = await queue_workspace_refresh_routes(
            database=database,
            workspace_identifier=workspace.record_identifier,
            refreshed_search_run_identifier="ebay-run",
            listing_identifiers=(missing,),
            checkpoint={"stage": "items_complete"},
            context=await _parent(database, "refresh"),
            new_identifier=app.new_identifier,
            utc_now_ns=time_ns,
        )
        payload, context = await _backfill_context(database, workspace.record_identifier)
        outcome = await _backfill(
            payload, context, WorkspaceRouteBackfillDependencies(application=app)
        )
        assert isinstance(outcome, CompletedWork)
        result = cast(dict[str, JsonValue], outcome.result)
        assert result["stage"] == "completed"
        assert result["examined_listing_count"] == 4
        assert result["requested_listing_count"] == 1
        assert result["created_work_count"] == 0
        pending, _, _, active, _ = await database.workspace_active_work(
            workspace_record_identifier=workspace.record_identifier,
            maximum_rows=20,
            maximum_failure_rows=1,
        )
        route_work = [
            item
            for item in active
            if (await database.work(item.identifier))["kind"]
            == list(REFRESH_LISTING_ROUTE_WORK_KIND)
        ]
        assert len(route_work) == 1
        assert pending >= 1
        assert isinstance(
            cast(dict[str, JsonValue], refresh.result)["route_backfill_work_identifier"], str
        )


async def test_backfill_without_cached_origin_queues_nothing(tmp_path: Path) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        service = NoProviderCalls()
        service.cached_identity = None
        app = _app(database, tmp_path, service)
        workspace = await _workspace(app, 1)
        payload, context = await _backfill_context(database, workspace.record_identifier)
        outcome = await _backfill(
            payload, context, WorkspaceRouteBackfillDependencies(application=app)
        )
        assert isinstance(outcome, CompletedWork)
        assert cast(dict[str, JsonValue], outcome.result)["stage"] == "skipped_origin_unavailable"


async def test_backfill_without_routing_service_is_skipped(tmp_path: Path) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path)
        payload, context = await _backfill_context(database, "workspace")
        outcome = await _backfill(
            payload, context, WorkspaceRouteBackfillDependencies(application=app)
        )
        assert isinstance(outcome, CompletedWork)
        assert cast(dict[str, JsonValue], outcome.result)["stage"] == "skipped_origin_unavailable"


async def test_refresh_route_completion_queues_one_delayed_backfill_per_workspace(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        identifiers: list[str] = []
        for name in ("first-refresh", "second-refresh"):
            started = time_ns()
            outcome = await queue_workspace_refresh_routes(
                database=database,
                workspace_identifier="workspace",
                refreshed_search_run_identifier="run",
                listing_identifiers=(),
                checkpoint={"stage": "items_complete"},
                context=await _parent(database, name),
                new_identifier=lambda: str(time_ns()),
                utc_now_ns=time_ns,
            )
            result = cast(dict[str, JsonValue], outcome.result)
            assert result["route_refresh_queue_complete"] is True
            identifier = result["route_backfill_work_identifier"]
            assert isinstance(identifier, str)
            work = await database.work(identifier)
            assert work["kind"] == list(WORKSPACE_ROUTE_BACKFILL_WORK_KIND)
            assert cast(int, work["eligible_at_utc_ns"]) >= started + 59_000_000_000
            identifiers.append(identifier)
        assert identifiers[0] == identifiers[1]
