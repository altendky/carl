"""Workspace refreshes publish bounded, durable route work without provider calls."""

# pyright: reportPrivateUsage=false

from pathlib import Path
from time import time_ns
from typing import cast
from uuid import uuid4

import pytest

from carl._tests.test_ebay_item_workers import _run_next
from carl._tests.test_ebay_refresh_workers import _source_records
from carl._tests.test_review_travel import _listing_records
from carl._tests.test_route_refresh_integration import RefreshService
from carl._tests.test_travel_record_lookup import _completed
from carl._tests.test_work import _definition, _requester
from carl._tests.test_workspace_refresh_all import _workspace
from carl._tests.test_workspace_track_revisions import _application, _facebook_search
from carl.core.ebay import EbaySearchRequest
from carl.core.ebay_refresh import RefreshEbaySearchPayload
from carl.core.facebook_refresh import RefreshSearchPayload, SearchRefreshRequest
from carl.core.facebook_work import CollectSearchPayload
from carl.core.fair_scheduling import SchedulingContext, SchedulingServiceClass
from carl.core.json import encode_json
from carl.core.models import JsonValue
from carl.core.review_workspace import RequestWorkspaceRefreshAllRequest
from carl.core.travel_refresh import REFRESH_LISTING_ROUTE_WORK_KIND, TravelRefreshPayload
from carl.core.worker import AttemptContext, RetryWork
from carl.ebay_refresh_workers import (
    EbayRefreshWorkerDependencies,
    build_ebay_refresh_worker_registry,
)
from carl.facebook_refresh_workers import RefreshWorkerDependencies, build_refresh_worker_registry
from carl.io.sqlite import Database
from carl.refresh_route_workers import queue_workspace_refresh_routes
from carl.travel_workers import TravelWorkerDependencies, build_travel_worker_registry


@pytest.mark.anyio
async def test_only_workspace_refresh_requests_enable_automatic_routes(tmp_path: Path) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = await _application(database, tmp_path)
        workspace = await _workspace(app, database)
        request = await app.request_workspace_refresh_all(
            RequestWorkspaceRefreshAllRequest(
                workspace_record_identifier=workspace.record_identifier
            )
        )
        assert len(request.work_identifiers) == 2
        for identifier in request.work_identifiers:
            payload = cast(dict[str, JsonValue], (await database.work(identifier))["payload"])
            assert payload["workspace_record_identifier"] == workspace.record_identifier
        for run in ("fb-run", "ebay-run"):
            direct = await app.request_search_refresh(
                SearchRefreshRequest(base_search_run_record_identifier=run)
            )
            payload = cast(
                dict[str, JsonValue], (await database.work(direct.work_identifier))["payload"]
            )
            assert "workspace_record_identifier" not in payload


async def _parent(database: Database, identifier: str) -> AttemptContext:
    _ = await database.enqueue_work(
        _definition().model_copy(
            update={"identifier": identifier, "deduplication_identity": (identifier,)}
        ),
        _requester().model_copy(
            update={
                "request_identifier": f"request-{identifier}",
                "scheduling": SchedulingContext(
                    root_request_identifier=identifier,
                    workspace_identifier="workspace",
                    service_class=SchedulingServiceClass.BACKGROUND,
                ),
            }
        ),
        event_identifier=f"event-{identifier}",
        enqueued_at_utc_ns=time_ns(),
    )
    return AttemptContext(
        work_item_identifier=identifier,
        lease_token="lease",
        worker_identifier="worker",
        operation_identifier="operation",
        attempt=1,
    )


@pytest.mark.anyio
@pytest.mark.parametrize("marketplace", ("facebook", "ebay"))
async def test_refresh_worker_dispatches_route_phase_with_item_limit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, marketplace: str
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        await _listing_records(database, mixed=True)
        await _completed(
            database,
            "fresh-ebay",
            *_source_records("fresh-ebay-run", ("256123456789", "256123456790")),
        )
        context = await _parent(database, "refresh")
        original_work = database.work
        run = "fb-run" if marketplace == "facebook" else "fresh-ebay-run"

        async def checkpoint(identifier: str) -> dict[str, JsonValue]:
            work = await original_work(identifier)
            if identifier == "refresh":
                work["result"] = {
                    "stage": "items_complete",
                    "refreshed_search_run_record_identifier": run,
                }
            return work

        monkeypatch.setattr(database, "work", checkpoint)
        selections: list[tuple[str, ...]] = []

        async def queue(**values: object) -> RetryWork:
            listings = cast(tuple[str, ...], values["listing_identifiers"])
            maximum = cast(int | None, values["maximum_items"])
            selections.append(listings[:maximum])
            return RetryWork(
                delay_ns=0,
                reason={"kind": "continue_refresh"},
                result={
                    "route_refresh_work_count": len(selections[-1]),
                    "route_refresh_queue_complete": True,
                },
            )

        monkeypatch.setattr(
            f"carl.{marketplace}_refresh_workers.queue_workspace_refresh_routes", queue
        )
        if marketplace == "facebook":
            search = _facebook_search()
            payload = RefreshSearchPayload(
                base_search_run_record_identifier="fb-run",
                search_work_identifier="search",
                search=CollectSearchPayload(
                    request=search.request,
                    traversal=search.traversal,
                    traversal_strategy=search.traversal_strategy,
                    routing=("decodo", "personal", "carl"),
                ),
                maximum_items=1,
                workspace_record_identifier="workspace",
                item_routing=("decodo", "personal", "carl"),
                image_routing=("decodo", "personal", "carl"),
            )
            registry = build_refresh_worker_registry(
                RefreshWorkerDependencies(database, lambda: str(uuid4()))
            )
        else:
            payload = RefreshEbaySearchPayload(
                base_search_run_record_identifier="ebay-run",
                search_work_identifier="search",
                search=EbaySearchRequest(query="tools"),
                maximum_items=1,
                workspace_record_identifier="workspace",
            )
            registry = build_ebay_refresh_worker_registry(
                EbayRefreshWorkerDependencies(database, lambda: str(uuid4()))
            )
        outcome = await registry.handlers[0].execute(payload.model_dump(mode="json"), context)
        assert isinstance(outcome, RetryWork)
        result = cast(dict[str, JsonValue], outcome.result)
        assert result["route_refresh_work_count"] == 1
        assert result["route_refresh_queue_complete"] is True
        assert selections == [("1",) if marketplace == "facebook" else ("ebay:256123456789",)]


@pytest.mark.anyio
@pytest.mark.parametrize("listing,run", (("1001", "fb-run"), ("ebay:256123456789", "ebay-run")))
async def test_routes_are_replayable_visible_shared_while_active_and_refreshed_later(
    tmp_path: Path, listing: str, run: str
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        await _listing_records(database, mixed=True)
        service = RefreshService()

        def new_identifier() -> str:
            return str(uuid4())

        async def queue(parent: AttemptContext) -> dict[str, JsonValue]:
            outcome = await queue_workspace_refresh_routes(
                database=database,
                workspace_identifier="workspace",
                refreshed_search_run_identifier=run,
                listing_identifiers=(listing, "9999"),
                maximum_items=1,
                checkpoint={"stage": "items_complete"},
                context=parent,
                new_identifier=new_identifier,
                utc_now_ns=time_ns,
            )
            return cast(dict[str, JsonValue], outcome.result)

        first_parent = await _parent(database, "first-refresh")
        first = await queue(first_parent)
        assert first["route_refresh_queue_complete"] is True
        assert first["route_refresh_work_count"] == 1
        assert first["route_refresh_available_listing_count"] == 2
        assert first["route_refresh_selected_listing_count"] == 1
        assert first["route_refresh_skipped_listing_count"] == 1
        assert service.refreshes == 0
        assert (await queue(first_parent)) == first
        second = await queue(await _parent(database, "second-refresh"))
        assert (
            second["route_refresh_work_identifier_sample"]
            == first["route_refresh_work_identifier_sample"]
        )
        pending, leased, failed, active, _ = await database.workspace_active_work(
            workspace_record_identifier="workspace", maximum_rows=20, maximum_failure_rows=20
        )
        assert (pending, leased, failed, len(active)) == (1, 0, 0, 1)
        route_payload = TravelRefreshPayload.model_validate_json(
            encode_json((await database.work(active[0].identifier))["payload"])
        )
        assert route_payload.request.listing_identifier == listing
        assert route_payload.request.workspace_record_identifier == "workspace"
        registry = build_travel_worker_registry(
            TravelWorkerDependencies(service=service, new_identifier=new_identifier)
        )
        finished = await _run_next(
            database, registry, new_identifier, REFRESH_LISTING_ROUTE_WORK_KIND
        )
        assert finished["state"] == "completed"
        assert service.refreshes == 1
        assert (await queue(first_parent)) == first
        third = await queue(await _parent(database, "third-refresh"))
        assert (
            third["route_refresh_work_identifier_sample"]
            != first["route_refresh_work_identifier_sample"]
        )


@pytest.mark.anyio
async def test_route_followups_checkpoint_in_bounded_batches_and_cap_id_echo(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from carl.core.travel import TravelDestination
    from carl.review import ReviewApplication

    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        await _listing_records(database, mixed=False)
        # Reuse one retained projection so this tests intake batching separately
        # from marketplace projection parsing.
        original = ReviewApplication.get_composed_listing

        async def projection(app: ReviewApplication, _request: object) -> object:
            from carl.core.composed_projection import GetComposedListingRequest

            return await original(app, GetComposedListingRequest(listing_identifier="1001"))

        async def inputs(_app: ReviewApplication, _projections: object) -> object:
            return ((TravelDestination(label="Town"),), ((),))

        monkeypatch.setattr(ReviewApplication, "get_composed_listing", projection)
        monkeypatch.setattr(ReviewApplication, "_travel_inputs", inputs)
        parent = await _parent(database, "refresh")
        checkpoint: dict[str, JsonValue] = {"stage": "items_complete"}
        for expected in (32, 35):
            outcome = await queue_workspace_refresh_routes(
                database=database,
                workspace_identifier="workspace",
                refreshed_search_run_identifier="fb-run",
                listing_identifiers=tuple(str(1000 + i) for i in range(35)),
                checkpoint=checkpoint,
                context=parent,
                new_identifier=lambda: str(uuid4()),
                utc_now_ns=time_ns,
            )
            checkpoint = cast(dict[str, JsonValue], outcome.result)
            assert checkpoint["route_refresh_offset"] == expected
            assert checkpoint["route_refresh_work_count"] == expected
            assert (
                len(cast(list[JsonValue], checkpoint["route_refresh_work_identifier_sample"])) == 20
            )
            assert checkpoint["route_refresh_queue_complete"] is (expected == 35)
        pending, _, _, _, _ = await database.workspace_active_work(
            workspace_record_identifier="workspace", maximum_rows=50, maximum_failure_rows=1
        )
        assert pending == 35
