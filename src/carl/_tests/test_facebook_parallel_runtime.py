"""Concurrent buckets cross the actual dispatcher and publish useful prefixes."""

# Reuse synthetic protocol responses; never contact a provider.
# pyright: reportPrivateUsage=false

import json
from collections import Counter
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field, replace
from decimal import Decimal
from pathlib import Path
from time import time_ns
from urllib.parse import parse_qs, urlsplit
from uuid import uuid4

import anyio
import httpx
import pytest

from carl import work_runtime
from carl._tests.test_ebay_workers import _directories
from carl._tests.test_facebook_search_workers import (
    _feed,
    _route_definition,
    _session_bootstrap,
    _Stream,
)
from carl._tests.test_facebook_session_stages import _Session
from carl._tests.test_worker import _provenance, _requester
from carl.core.facebook_search import (
    OverlappingPricePartitionSearchTraversalStrategy,
    SearchPricePartitionOrder,
    SearchTraversalPolicy,
)
from carl.core.facebook_work import (
    COLLECT_SEARCH_PAYLOAD_SCHEMA_VERSION,
    SEARCH_TRANSPORT_MAXIMUM_ATTEMPTS,
    CollectSearchPayload,
    FacebookSearchRequest,
    SearchDistanceUnit,
    SearchFacebookLocation,
    SearchPriceRange,
    SearchRadius,
    collect_search_work,
    is_transient_search_failure,
    retryable_search_failure,
)
from carl.core.models import Header
from carl.ebay_session_stages import EbaySessionStageDependencies
from carl.facebook_session_stages import BoundedFacebookSession, FacebookSessionStageDependencies
from carl.io.httpx import ClientHttpxAcquirer
from carl.io.sqlite import Database
from carl.io.stage_workers import StageHandlerRegistry
from carl.session_stages import build_session_stage_registry

pytestmark = pytest.mark.anyio


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


@dataclass
class _Sessions:
    target: int = 4
    gated: bool = True
    active: int = 0
    peak: int = 0
    entered: anyio.Event = field(default_factory=anyio.Event)
    release: anyio.Event = field(default_factory=anyio.Event)
    first_release: anyio.Event = field(default_factory=anyio.Event)
    sessions: list[_Session] = field(default_factory=list)
    calls: list[tuple[str, str]] = field(default_factory=list)
    transport_failures: int = 0
    phase_transport_failures: dict[str, int] = field(default_factory=dict)
    gate_second_wave: bool = False
    second_wave_entered: anyio.Event = field(default_factory=anyio.Event)
    second_wave_release: anyio.Event = field(default_factory=anyio.Event)

    @asynccontextmanager
    async def __call__(self, identifier: str) -> AsyncIterator[BoundedFacebookSession]:
        async def respond(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/marketplace/":
                body = _session_bootstrap()
                phase = "bootstrap"
                headers = {
                    "Content-Type": "text/html; charset=utf-8",
                    "Set-Cookie": "guest=test-cookie; Secure; Path=/",
                }
            else:
                form = parse_qs(request.content.decode("ascii"), strict_parsing=True)
                phase = parse_qs(urlsplit(form["route_url"][0]).query).get("minPrice", ["0"])[0]
                self.active += 1
                self.peak = max(self.peak, self.active)
                if self.active == self.target:
                    self.entered.set()
                try:
                    if self.phase_transport_failures.get(phase, 0):
                        self.phase_transport_failures[phase] -= 1
                        raise httpx.ConnectError("synthetic per-phase outage", request=request)
                    if phase == "0" and self.transport_failures:
                        self.transport_failures -= 1
                        raise httpx.ConnectError("synthetic transient failure", request=request)
                    if self.gate_second_wave and int(phase) >= 40:
                        self.second_wave_entered.set()
                        await self.second_wave_release.wait()
                    if self.gated:
                        await (self.first_release if phase == "0" else self.release).wait()
                    original = json.dumps(
                        _feed(ids=("1", "2"), cursor="cursor-1", has_next_page=True)
                    )
                    replacement = json.dumps(
                        _feed(
                            ids=(str(int(phase) + 1), str(int(phase) + 2)),
                            cursor="cursor-1",
                            has_next_page=True,
                        )
                    )
                    body = _route_definition().replace(original.encode(), replacement.encode())
                    headers = {"Content-Type": "application/json; charset=utf-8"}
                finally:
                    self.active -= 1
            self.calls.append((identifier, phase))
            return httpx.Response(200, headers=headers, stream=_Stream(body))

        async with httpx.AsyncClient(
            transport=httpx.MockTransport(respond), follow_redirects=False
        ) as client:
            session = _Session(
                identifier,
                ClientHttpxAcquirer(
                    client=client,
                    expected_routing=("proton", "fixture", "search"),
                    routing_observation={"state": "ready"},
                    authentication="anonymous_guest_session",
                    protected_request_headers=frozenset({b"cookie", b"x-fb-lsd"}),
                    protected_response_headers=frozenset({b"set-cookie"}),
                ),
            )
            self.sessions.append(session)
            try:
                yield session
            finally:
                session.closed = True


def _install(
    monkeypatch: pytest.MonkeyPatch, root: Path, sessions: _Sessions
) -> work_runtime.RuntimeComposition:
    def build(
        *, facebook: FacebookSessionStageDependencies, ebay: EbaySessionStageDependencies
    ) -> StageHandlerRegistry:
        return build_session_stage_registry(
            facebook=replace(
                facebook,
                session_factory=sessions,
                navigation_headers=(Header(name=b"User-Agent", value=b"fixture"),),
            ),
            ebay=ebay,
        )

    async def provenance(_root: Path):
        return _provenance()

    async def connected():
        return {"reachable": True}

    monkeypatch.setattr(work_runtime, "build_session_stage_registry", build)
    monkeypatch.setattr(work_runtime, "collect_code_provenance_async", provenance)
    return work_runtime.RuntimeComposition(
        directories=_directories(root), connectivity_probe=connected
    )


async def _enqueue(
    database: Database, query: str = "griddle", *, policy: SearchTraversalPolicy | None = None
) -> str:
    work = collect_search_work(
        identifier=str(uuid4()),
        payload=CollectSearchPayload(
            request=FacebookSearchRequest(
                query=query,
                location=SearchFacebookLocation(identifier="456"),
                radius=SearchRadius(value=60, unit=SearchDistanceUnit.MILES),
                price=SearchPriceRange(currency="USD", maximum=Decimal("80")),
            ),
            traversal=policy or SearchTraversalPolicy(maximum_results=100),
            traversal_strategy=OverlappingPricePartitionSearchTraversalStrategy(
                width=Decimal("10"), order=SearchPricePartitionOrder.ASCENDING
            ),
            routing=("proton", "fixture", "search"),
        ),
        not_before_utc_ns=0,
    )
    await database.enqueue_work(
        work,
        _requester(work.identifier),
        event_identifier=str(uuid4()),
        enqueued_at_utc_ns=time_ns(),
    )
    return work.identifier


async def _terminal(database: Database, identifier: str):
    with anyio.fail_after(30):
        while True:
            (row,) = await database.work_progress((identifier,))
            if row["state"] not in {"pending", "leased", "cancelling"}:
                return row
            await anyio.sleep(0.01)


async def test_four_lanes_stream_first_bucket_before_other_buckets_finish_and_reuse_sessions(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    sessions = _Sessions()
    composition = _install(monkeypatch, tmp_path, sessions)
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        identifier = await _enqueue(database)
        async with work_runtime.managed_worker_pool(database, tmp_path, composition=composition):
            with anyio.fail_after(20):
                await sessions.entered.wait()
                assert sessions.active == 4
                sessions.first_release.set()
                while True:
                    rows = await database.pipeline_search_occurrences(
                        search_work_identifiers=(identifier,)
                    )
                    if rows:
                        break
                    await anyio.sleep(0.01)
                (pending,) = await database.work_progress((identifier,))
                assert pending["state"] == "leased"
                assert sessions.active == 3
                assert len(rows) == 2
                sessions.release.set()
                completed = await _terminal(database, identifier)
                assert completed["state"] == "completed", completed
                assert completed["result"]["pages_processed"] == 8
                assert completed["result"]["unique_listings"] == 16
        assert len(sessions.sessions) == 4
        assert len(await database.records_by_kind(("carl", "facebook", "search_run"))) == 1
        assert len(await database.records_by_kind(("carl", "facebook", "search_lane_run"))) == 4
        assert all(session.closed for session in sessions.sessions)
        assert Counter(phase for _, phase in sessions.calls) == Counter(
            {"bootstrap": 4, **{str(n): 1 for n in range(0, 80, 10)}}
        )


@pytest.mark.parametrize(
    "policy,accepted,paid",
    [
        (SearchTraversalPolicy(maximum_pages=1), 1, 1),
        (SearchTraversalPolicy(maximum_results=1), 1, 4),
        (SearchTraversalPolicy(maximum_decoded_body_bytes=1), 1, 4),
    ],
)
async def test_global_limits_stop_grants_and_drain_lanes(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    policy: SearchTraversalPolicy,
    accepted: int,
    paid: int,
) -> None:
    sessions = _Sessions(gated=False)
    composition = _install(monkeypatch, tmp_path, sessions)
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        identifier = await _enqueue(database, policy=policy)
        async with work_runtime.managed_worker_pool(database, tmp_path, composition=composition):
            result = await _terminal(database, identifier)
            assert result["state"] == "completed", result
            assert result["result"]["pages_processed"] == accepted
            occurrences = await database.pipeline_search_occurrences(
                search_work_identifiers=(identifier,)
            )
            assert len(occurrences) == 2
        assert sum(phase != "bootstrap" for _, phase in sessions.calls) <= paid
        assert all(session.closed for session in sessions.sessions)


async def test_parent_cancellation_drains_all_four_lanes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    sessions = _Sessions()
    composition = _install(monkeypatch, tmp_path, sessions)
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        identifier = await _enqueue(database)
        async with work_runtime.managed_worker_pool(database, tmp_path, composition=composition):
            with anyio.fail_after(20):
                await sessions.entered.wait()
                (parent,) = await database.work_progress((identifier,))
                _, _, progress = await database.get_record(
                    parent["result"]["progress_record_identifier"]
                )
                children = tuple(progress["lane_identifiers"])
                await database.cancel_work(
                    identifier,
                    reason="offline parent cancellation",
                    caller="test",
                    requested_at_utc_ns=time_ns(),
                )
                row = await _terminal(database, identifier)
                assert row["state"] == "cancelled"
                for child in children:
                    assert (await _terminal(database, child))["state"] == "cancelled"
        assert sessions.active == 0
        assert all(session.closed for session in sessions.sessions)


async def test_owner_restart_keeps_lane_ids_and_does_not_repeat_accepted_buckets(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    sessions = _Sessions(gated=False, gate_second_wave=True)
    composition = _install(monkeypatch, tmp_path, sessions)
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        identifier = await _enqueue(database)
        async with work_runtime.managed_worker_pool(database, tmp_path, composition=composition):
            with anyio.fail_after(20):
                await sessions.second_wave_entered.wait()
                (parent,) = await database.work_progress((identifier,))
                _, _, before = await database.get_record(
                    parent["result"]["progress_record_identifier"]
                )
                assert before["traversal"]["partitions_processed"] == 4
        sessions.second_wave_release.set()
        async with work_runtime.managed_worker_pool(database, tmp_path, composition=composition):
            completed = await _terminal(database, identifier)
            assert completed["state"] == "completed", completed
            _, _, after = await database.get_record(
                completed["result"]["progress_record_identifier"]
            )
            assert after["generation"] == before["generation"]
            assert after["lane_identifiers"] == before["lane_identifiers"]
            assert completed["result"]["unique_listings"] == 16
        counts = Counter(phase for _, phase in sessions.calls)
        assert all(counts[str(n)] == 1 for n in range(0, 40, 10))
        assert all(session.closed for session in sessions.sessions)


async def test_manual_retry_gets_fresh_lane_budgets_without_inheriting_parent_attempt_offset(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    sessions = _Sessions(
        gated=False,
        phase_transport_failures={
            str(phase): SEARCH_TRANSPORT_MAXIMUM_ATTEMPTS for phase in (0, 10, 20, 30)
        },
    )
    composition = _install(monkeypatch, tmp_path, sessions)
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        identifier = await _enqueue(database)
        async with work_runtime.managed_worker_pool(database, tmp_path, composition=composition):
            failed = await _terminal(database, identifier)
            assert failed["state"] == "terminal_failure", failed
            assert is_transient_search_failure(failed["error"])
            assert not retryable_search_failure(failed["error"], attempt=1)
            # Every first-wave lane is unavailable, so there are no useful
            # sibling pages to publish as partial success. Some siblings may
            # be cancelled once the first lane exhausts its own budget.
            remaining = tuple(sessions.phase_transport_failures.values())
            assert 0 in remaining
            assert all(0 <= count <= SEARCH_TRANSPORT_MAXIMUM_ATTEMPTS for count in remaining)
            sessions.phase_transport_failures.clear()
            await database.retry_terminal_collect_search_work(
                work_item_identifier=identifier,
                retried_at_utc_ns=time_ns(),
                event_identifier=str(uuid4()),
                reason={"kind": "operator_retry"},
                payload_schema_version=COLLECT_SEARCH_PAYLOAD_SCHEMA_VERSION,
            )
            completed = await _terminal(database, identifier)
            assert completed["state"] == "completed", completed
            assert completed["attempt"] == 2
            assert completed["result"]["pages_processed"] == 8


async def test_many_search_lanes_share_the_existing_http25_limit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    sessions = _Sessions(target=25)
    composition = _install(monkeypatch, tmp_path, sessions)
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        identifiers = tuple(
            [await _enqueue(database, query=f"griddle {index}") for index in range(7)]
        )
        async with work_runtime.managed_worker_pool(database, tmp_path, composition=composition):
            with anyio.fail_after(30):
                await sessions.entered.wait()
                assert sessions.active == sessions.peak == 25
                sessions.first_release.set()
                sessions.release.set()
                for identifier in identifiers:
                    assert (await _terminal(database, identifier))["state"] == "completed"
        assert sessions.peak == 25
        assert all(session.closed for session in sessions.sessions)
