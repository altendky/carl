"""Real marketplace dispatch removes policy waits while retaining paid bounds."""

from __future__ import annotations

from collections import Counter

# Fixture providers are offline; inspect only retained ownership/count metadata.
# pyright: reportPrivateUsage=false
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from time import time_ns
from uuid import uuid4

import anyio
import pytest

from carl import work_runtime
from carl._tests.test_ebay_session_stages import _html
from carl._tests.test_ebay_session_stages import _Sessions as EbaySessions
from carl._tests.test_ebay_workers import _directories
from carl._tests.test_facebook_session_stages import _Sessions as FacebookSessions
from carl._tests.test_facebook_work import _payload
from carl._tests.test_worker import _provenance
from carl.core.configuration import EbayItemConfiguration, EbaySearchConfiguration
from carl.core.ebay import CollectEbaySearchPayload, EbaySearchRequest, collect_ebay_search_work
from carl.core.facebook_search import OverlappingPricePartitionSearchTraversalStrategy
from carl.core.facebook_work import (
    COLLECT_SEARCH_PAYLOAD_SCHEMA_VERSION,
    SERIAL_COLLECT_SEARCH_PAYLOAD_SCHEMA_VERSION,
    collect_search_work,
)
from carl.core.models import Header, JsonValue
from carl.core.stages import StageAttemptContext, StageDefinition, StageWaitKind, WaitWork
from carl.core.work import WorkCapability, WorkDefinition, WorkRequester
from carl.ebay_session_stages import (
    EbaySessionStageDependencies,
    SessionPhasePayload,
    build_ebay_session_stage_registry,
)
from carl.facebook_session_stages import FacebookSessionStageDependencies
from carl.io.proton import SharedProtonWireproxyManager
from carl.io.resident_sessions import ResidentSessionPool
from carl.io.routing_cache import RoutingCache
from carl.io.sqlite import Database
from carl.io.stage_publication import StageHandlerResult, StagePublication
from carl.io.stage_workers import StageHandlerRegistry, TypedStageHandler
from carl.io.stages import stage_manager
from carl.session_stages import build_session_stage_registry


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


@pytest.fixture(autouse=True)
def no_live_network(monkeypatch: pytest.MonkeyPatch) -> None:
    async def forbidden(*_arguments: object, **_keywords: object) -> None:
        raise AssertionError("Temporal-policy tests must never connect to a live provider")

    monkeypatch.setattr(anyio, "connect_tcp", forbidden)


async def _healthy() -> dict[str, JsonValue]:
    return {"reachable": True, "checks": [{"fixture": True, "reachable": True}]}


def _composition(root: Path, now: int | None = None) -> work_runtime.RuntimeComposition:
    return work_runtime.RuntimeComposition(
        directories=_directories(root),
        connectivity_probe=_healthy,
        scheduling_utc_now_ns=time_ns if now is None else lambda: now,
    )


def _install(
    monkeypatch: pytest.MonkeyPatch,
    *,
    ebay: EbaySessions | None = None,
    facebook: FacebookSessions | None = None,
    policy: EbaySearchConfiguration | None = None,
    now: int | None = None,
) -> None:
    original = build_session_stage_registry

    def build(
        *,
        facebook: FacebookSessionStageDependencies,
        ebay: EbaySessionStageDependencies,
    ) -> StageHandlerRegistry:
        return original(
            facebook=facebook
            if facebook_sessions is None
            else replace(
                facebook,
                session_factory=facebook_sessions,
                navigation_headers=(Header(name=b"User-Agent", value=b"fixture-browser"),),
                utc_now_ns=time_ns if now is None else lambda: now,
            ),
            ebay=ebay
            if ebay_sessions is None
            else replace(
                ebay,
                stacks=ebay_sessions,
                search_policy=policy,
                item_policy=EbayItemConfiguration(),
                fetch_pagination=False,
                utc_now_ns=time_ns if now is None else lambda: now,
            ),
        )

    facebook_sessions, ebay_sessions = facebook, ebay
    monkeypatch.setattr(work_runtime, "build_session_stage_registry", build)


async def _enqueue(
    database: Database, definition: WorkDefinition, *, now: int | None = None
) -> None:
    _ = await database.enqueue_work(
        definition,
        WorkRequester(
            request_identifier=str(uuid4()),
            kind=("test", "temporal_cutover"),
            identifier=definition.identifier,
            context={},
        ),
        event_identifier=str(uuid4()),
        enqueued_at_utc_ns=time_ns() if now is None else now,
    )


def _ebay(identifier: str = "search", *, not_before: int = 0) -> WorkDefinition:
    return collect_ebay_search_work(
        identifier=identifier,
        not_before_utc_ns=not_before,
        payload=CollectEbaySearchPayload(
            request=EbaySearchRequest(query=identifier, maximum_pages=1)
        ),
    )


async def _terminal(database: Database, identifier: str) -> dict[str, JsonValue]:
    with anyio.fail_after(15):
        while True:
            row = (await database.work_progress((identifier,)))[0]
            if row["state"] not in {"pending", "leased", "cancelling"}:
                return await database.work(identifier)
            await anyio.sleep(0.01)


async def _charges(database: Database, identifier: str) -> list[tuple[str, int, int]]:
    async with database._connections.reader() as connection:
        rows = await (
            await connection.execute(
                """SELECT json_extract(c.budget_identifier,'$[1]'),c.ordinal,b.maximum_attempts
            FROM logical_request_authorizations c
            JOIN logical_request_budgets b USING(work_item_id,budget_identifier)
            WHERE c.work_item_id=? ORDER BY c.budget_identifier,c.ordinal""",
                (identifier,),
            )
        ).fetchall()
    result: list[tuple[str, int, int]] = []
    for row in rows:
        assert isinstance(row[1], int) and isinstance(row[2], int)
        result.append((str(row[0]), row[1], row[2]))
    return result


@pytest.mark.anyio
@pytest.mark.parametrize("page_attempts", (7, 9))
async def test_retries_on_other_sessions_ignore_nonzero_holdoff_without_tightening_counts(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    page_attempts: int,
) -> None:
    now = time_ns()
    sessions = EbaySessions(
        [
            *[(b"home", 200), (b"blocked", 403)] * (page_attempts - 1),
            (b"home", 200),
            (_html(), 200),
        ]
    )
    policy = EbaySearchConfiguration(
        maximum_page_attempts=page_attempts,
        minimum_holdoff_seconds=60.0,
        maximum_holdoff_seconds=60.0,
    )
    _install(monkeypatch, ebay=sessions, policy=policy, now=now)
    async with Database.managed(
        tmp_path / "carl.sqlite3", initialize=True, resource_capacities={"http": 1, "cpu": 1}
    ) as database:
        definition = _ebay()
        await _enqueue(database, definition, now=now)
        async with (
            sessions.managed(),
            work_runtime.managed_worker_pool(
                database,
                tmp_path,
                composition=_composition(tmp_path, now),
                eligible_identifiers=(definition.identifier,),
            ),
        ):
            work = await _terminal(database, definition.identifier)
        assert work["state"] == "completed" and work["attempt"] == 1
        assert all(client.closed for client in sessions.clients)
        assert not sessions.responses
        assert len(sessions.clients) == len(sessions.page_plans) == page_attempts
        charges = await _charges(database, definition.identifier)
        page = [row for row in charges if row[0] == '["ebay","page","1"]']
        assert [row[1:] for row in page] == [
            (attempt, page_attempts) for attempt in range(1, page_attempts + 1)
        ]
        assert await database.resource_occupancy(stage_manager(database).resources.scope) == {}


@pytest.mark.anyio
@pytest.mark.parametrize(
    "version", (SERIAL_COLLECT_SEARCH_PAYLOAD_SCHEMA_VERSION, COLLECT_SEARCH_PAYLOAD_SCHEMA_VERSION)
)
async def test_facebook_challenge_retries_are_immediate_and_still_exhaust_five_attempts(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    version: int,
) -> None:
    now = time_ns()
    sessions = FacebookSessions(challenges=5)
    _install(monkeypatch, facebook=sessions, now=now)
    payload = _payload()
    assert payload.request.price is not None
    payload = payload.model_copy(
        update={
            "routing": ("proton", "fixture", "search"),
            "request": payload.request.model_copy(
                update={
                    "price": payload.request.price.model_copy(update={"maximum": Decimal("180")})
                }
            ),
            "traversal_strategy": OverlappingPricePartitionSearchTraversalStrategy(
                width=Decimal("90")
            ),
        }
    )
    definition = collect_search_work(
        identifier="facebook", payload=payload, not_before_utc_ns=0
    ).model_copy(update={"payload_schema_version": version})
    async with Database.managed(
        tmp_path / "carl.sqlite3", initialize=True, resource_capacities={"http": 1, "cpu": 1}
    ) as database:
        await _enqueue(database, definition, now=now)
        async with work_runtime.managed_worker_pool(
            database,
            tmp_path,
            composition=_composition(tmp_path, now),
            eligible_identifiers=(definition.identifier,),
        ):
            work = await _terminal(database, definition.identifier)
        if version == SERIAL_COLLECT_SEARCH_PAYLOAD_SCHEMA_VERSION:
            assert work["state"] == "terminal_failure"
            assert work["attempt"] == 5
            assert len(sessions.sessions) == 5
            assert [phase for _, phase, _ in sessions.requests] == [
                "bootstrap",
                "0",
                "90",
                *[phase for _ in range(4) for phase in ("bootstrap", "90")],
            ]
        else:
            assert work["state"] == "completed"
            assert work["attempt"] == 1
            result = work["result"]
            assert isinstance(result, dict)
            assert result["state"] == "partial"
            assert result["warnings"] == ["partial_search_results"]
            failure = result["partial_failure"]
            assert isinstance(failure, dict)
            assert failure["kind"] == "parallel_search_lane_failed"
            coverage = result["search_coverage"]
            assert isinstance(coverage, dict)
            assert coverage["complete"] is False
            assert coverage["accepted_partition_ordinals"] == [1]
            assert coverage["missing_partition_ordinals"] == [2]
            identifiers = await database.requested_work_identifiers(
                requester_kind=("carl", "facebook", "parallel_search", "lane"),
                requester_identifier=definition.identifier,
            )
            children = await database.work_progress(identifiers)
            assert sorted(child["state"] for child in children) == [
                "completed",
                "terminal_failure",
            ]
            assert sorted(child["attempt"] for child in children) == [1, 5]
            assert len(sessions.sessions) == 6
            assert Counter(phase for _, phase, _ in sessions.requests) == Counter(
                {"bootstrap": 6, "0": 1, "90": 5}
            )
        assert all(session.closed for session in sessions.sessions)
        assert sessions.challenges == 0
        assert await database.resource_occupancy(stage_manager(database).resources.scope) == {}


@pytest.mark.anyio
async def test_persisted_resident_delay_retires_without_replaying_paid_capture_or_resetting_counts(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    path = tmp_path / "carl.sqlite3"
    sessions = EbaySessions(
        [*[(b"home", 200), (b"blocked", 403)] * 6, (b"home", 200), (_html(), 200)]
    )
    parked: list[StageDefinition] = []
    recorded = EbaySearchConfiguration(
        maximum_page_attempts=7,
        minimum_holdoff_seconds=60.0,
        maximum_holdoff_seconds=60.0,
    )
    async with Database.managed(path, initialize=True) as database:
        pool = ResidentSessionPool(
            stage_manager(database), StageHandlerRegistry((), ()), _provenance(), {}
        )
        registry = build_ebay_session_stage_registry(
            EbaySessionStageDependencies(
                database,
                _directories(tmp_path),
                lambda: str(uuid4()),
                SharedProtonWireproxyManager(),
                sessions,
                search_policy=recorded,
                item_policy=EbayItemConfiguration(),
            )
        )
        original = next(handler for handler in registry.handlers if handler.kind[-1] == "process")

        async def retain_old_wait(
            payload: SessionPhasePayload, context: StageAttemptContext
        ) -> StageHandlerResult:
            published = await original.execute(payload.model_dump(mode="json"), context)
            outcome = published.outcome if isinstance(published, StagePublication) else published
            if not parked and isinstance(outcome, WaitWork):
                assert outcome.continuation.kind[-1] == "capture"
                deadline = time_ns() + 45_000_000_000
                continuation = outcome.continuation.model_copy(
                    update={"not_before_utc_ns": deadline}
                )
                parked.append(continuation)
                waiting = outcome.model_copy(
                    update={"continuation": continuation, "wait_kind": StageWaitKind.TIME}
                )
                return (
                    replace(published, outcome=waiting)
                    if isinstance(published, StagePublication)
                    else waiting
                )
            return published

        pool.registry = replace(
            registry,
            handlers=tuple(
                TypedStageHandler(handler.kind, 1, SessionPhasePayload, retain_old_wait)
                if handler is original
                else handler
                for handler in registry.handlers
            ),
        )
        definition = _ebay()
        await _enqueue(database, definition)
        adapter = registry.require_adapter(
            WorkCapability(
                kind=definition.kind, payload_schema_version=definition.payload_schema_version
            )
        )
        # This pool names a resident for the work, as was recorded before sessions were pooled.
        initial = adapter.initial_stage(definition, "initial", "operation")
        async with sessions.managed(), pool.managed():
            with anyio.fail_after(10):
                assert await pool.submit(initial, component=adapter.component)
                await pool.wait_idle()
        assert not pool.errors and parked
        assert parked[0].resident_session_identifier is not None
        assert (await database.work(definition.identifier))["attempt"] == 1
        assert len(sessions.clients) == 1 and sessions.clients[0].closed
        assert len(sessions.page_plans) == 1
        assert await database.resource_occupancy(stage_manager(database).resources.scope) == {}
        old = parked[0]
        explicit = _ebay("explicit", not_before=time_ns() + 3_600_000_000_000)
        await _enqueue(database, explicit)
    # The recorded retry policy must survive the administrator lowering live
    # configuration: this continuation still owns the old request maximum.
    _install(
        monkeypatch,
        ebay=sessions,
        policy=EbaySearchConfiguration(maximum_page_attempts=1),
    )
    async with Database.managed(path) as database:
        async with (
            sessions.managed(),
            work_runtime.managed_worker_pool(
                database, tmp_path, composition=_composition(tmp_path)
            ),
        ):
            work = await _terminal(database, definition.identifier)
        assert work["state"] == "completed" and work["attempt"] == 1
        assert len(work["operations"]) == 1
        assert await database.stage(old.identifier) == old
        assert (await database.operation(initial.operation_identifier))["state"] == "completed"
        assert all(client.closed for client in sessions.clients)
        assert len(sessions.clients) == len(sessions.page_plans) == 7 and not sessions.responses
        charges = await _charges(database, definition.identifier)
        assert [row[1:] for row in charges if row[0] == '["ebay","page","1"]'] == [
            (attempt, 7) for attempt in range(1, 8)
        ]
        untouched = await database.work(explicit.identifier)
        assert untouched["state"] == "pending" and untouched["attempt"] == 0
        assert untouched["eligible_at_utc_ns"] == explicit.not_before_utc_ns
        assert await database.resource_occupancy(stage_manager(database).resources.scope) == {}


@pytest.mark.anyio
async def test_marketplace_startup_preserves_hosted_travel_pacing_and_cooldown(
    tmp_path: Path,
) -> None:
    cache = RoutingCache(_directories(tmp_path), now=lambda: 100.0)
    assert (
        await cache.try_gate("geocode", action_identifier="geo", now=100)
    ).next_eligible_at == 100.65
    assert (
        await cache.try_gate("matrix", action_identifier="matrix", now=100)
    ).next_eligible_at == 101.6
    assert await cache.block_until(130) == 130
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        await work_runtime.prepare_worker_constraints(database, tmp_path)
        blocked = await cache.try_gate("geocode", action_identifier="next-geo", now=100)
        assert blocked.reason == "provider_cooldown" and blocked.next_eligible_at == 130
        assert await cache.block_until(160) == 160
        await work_runtime.prepare_worker_constraints(database, tmp_path)
        blocked = await cache.try_gate("matrix", action_identifier="next-matrix", now=100)
        assert blocked.reason == "provider_cooldown" and blocked.next_eligible_at == 160
