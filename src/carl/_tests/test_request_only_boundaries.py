"""Request clients read retained travel evidence and wait for an external executor."""

# Inspect persisted request intent and use only private test databases/providers.
# pyright: reportPrivateUsage=false

import json
from collections.abc import Sequence
from pathlib import Path

import anyio
import httpx
import pytest

from carl import cli
from carl._tests.test_review_travel import FakeTravelService, _listing_records
from carl._tests.test_stage_storage import _enqueue
from carl._tests.test_travel_service import _configured
from carl._tests.test_travel_stages import _case, _finish, _record
from carl.core.composed_projection import GetComposedListingRequest
from carl.core.travel import TravelDestination, TravelEstimate
from carl.core.travel_refresh import RequestListingRouteRefresh, TravelRefreshPayload
from carl.core.worker import CompletedWork, TerminalFailureWork
from carl.io.execution_owner import ExecutionOwnerLease
from carl.io.routing import ConfiguredTravelService
from carl.io.sqlite import Database
from carl.review import ReviewApplication

pytestmark = pytest.mark.anyio


async def test_cached_origin_lookup_never_geocodes_and_reuses_only_current_cache(
    tmp_path: Path,
) -> None:
    directories, configuration = _configured(tmp_path, label_origin=True)
    calls = 0

    def respond(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200, json={"features": [{"geometry": {"coordinates": [20, 10]}}]})

    service = ConfiguredTravelService(
        directories=directories, transport=httpx.MockTransport(respond)
    )
    assert await service.cached_origin_identity() is None
    assert calls == 0
    resolved = await service.origin_identity()
    assert calls == 1
    assert await service.cached_origin_identity() == resolved
    assert calls == 1
    configuration.write_text(configuration.read_text().replace("Example City", "Different City"))
    assert await service.cached_origin_identity() is None
    assert calls == 1


async def test_projection_and_route_intake_do_not_resolve_or_fetch_missing_travel(
    tmp_path: Path,
) -> None:
    class RequestsOnly(FakeTravelService):
        async def cached_origin_identity(self) -> str | None:
            return None

        async def origin_identity(self) -> str:
            raise AssertionError("Request intake resolved a live origin")

        async def estimate_many(
            self, destinations: Sequence[TravelDestination]
        ) -> tuple[TravelEstimate, ...]:
            raise AssertionError("Review fetched live travel estimates")

    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        await _listing_records(database, mixed=False)
        app = ReviewApplication(database, tmp_path, travel_service=RequestsOnly())
        projection = await app.get_composed_listing(
            GetComposedListingRequest(listing_identifier="1001")
        )
        assert projection.route_estimate is None
        queued = await app.request_listing_route_refresh(
            RequestListingRouteRefresh(request_identifier="route-intent", listing_identifier="1001")
        )
        definition = await database.work_definition(queued.work_identifier)
        assert (
            TravelRefreshPayload.model_validate_json(json.dumps(definition.payload)).origin_identity
            is None
        )


@pytest.mark.parametrize("configured", (False, True))
async def test_worker_resolves_origin_or_reports_missing_origin_without_fabricating_identity(
    tmp_path: Path, configured: bool
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        case = await _case(database, tmp_path, origin_intent=True)
        if not configured:
            case.configuration.unlink()
            outcome = await _finish(database, case, case.initial)
            assert isinstance(outcome, TerminalFailureWork)
            assert outcome.error == {"kind": "origin_unavailable"}
            assert case.transport.requests == []
            return
        configuration = case.configuration.read_text()
        case.configuration.write_text(
            configuration.replace(
                "[openrouteservice.origin]\nlatitude=10.0\nlongitude=20.0",
                'origin_label="Example City, ZZ"',
            )
        )
        assert case.payload.origin_identity is None and case.transport.requests == []
        outcome = await _finish(database, case, case.initial)
        assert isinstance(outcome, CompletedWork)
        record = await _record(database, outcome)
        assert record.origin_identity == await case.service.cached_origin_identity()
        assert [request.url.path for request in case.transport.requests] == [
            "/geocode/search",
            "/v2/matrix/driving-car",
        ]


async def test_foreground_without_owner_leaves_request_queued_and_explains_startup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def forbidden(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("Foreground request started a worker")

    monkeypatch.setattr(cli, "managed_worker_pool", forbidden)
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        await _enqueue(database, "request")
        with pytest.raises(RuntimeError, match=r"Work remains queued.*carl work"):
            await cli._run_foreground_work(database, ("request",))
        assert (await database.work("request"))["state"] == "pending"


async def test_foreground_waits_existing_owner_and_completed_work_needs_no_owner(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        await _enqueue(database, "request")
        owner = ExecutionOwnerLease.acquire(database.path)
        results = None

        async def complete() -> None:
            await anyio.sleep(0.01)
            async with database._connections.writer() as connection:
                await connection.execute(
                    "UPDATE work_items SET state='completed',result_json=? WHERE id='request'",
                    (json.dumps({"done": True}),),
                )

        try:
            async with anyio.create_task_group() as tasks:
                tasks.start_soon(complete)
                results = await cli._run_foreground_work(database, ("request", "request"))
        finally:
            owner.close()
        assert results is not None
        assert len(results) == 2 and results[0]["result"] == {"done": True}
        assert (await cli._run_foreground_work(database, ("request",)))[0]["state"] == "completed"
