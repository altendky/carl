"""Pool behavior with scripted clients, then with the real Decodo clients and a local proxy."""

import base64
import json
import sqlite3
import stat
import subprocess
import sys
import threading
import tomllib
from collections.abc import AsyncGenerator, Callable, Iterator
from contextlib import asynccontextmanager, closing
from dataclasses import dataclass, field, replace
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit
from uuid import uuid4

import anyio
import pytest
import wreq
import wreq.blocking

from carl._tests.test_decodo import _settings
from carl.core.configuration import SessionPoolConfiguration
from carl.core.http import FormField, RequestPlan
from carl.core.models import JsonValue
from carl.core.routing import DecodoProduct
from carl.core.session_pool import (
    DEFAULT_WORK_LIMITS,
    DefaultPoolPolicy,
    LeasePriority,
    LeaseRequest,
    Reuse,
    WorkLimit,
)
from carl.core.site_profiles import Assessment, PageKind, Verdict
from carl.io.configuration import ConfigurationFailure
from carl.io.decodo import DecodoCredentials, StaticDecodoCredentialSource
from carl.io.decodo_pool import (
    HTTPX_TRANSPORT,
    DecodoExitSource,
    DecodoRoute,
    configured_policy,
    httpx_client_factory,
    seed_wreq_jar,
    wreq_client_factory,
)
from carl.io.direct_search import _ebay_search, _run_pooled
from carl.io.httpx import AcquiredBody, Acquisition, AcquisitionFailure, IdentifierFactory
from carl.io.session_pool import (
    ChannelClient,
    Cookies,
    PreparedRequest,
    ScreeningLimit,
    SequenceInterrupted,
    SessionPool,
    SessionSetup,
    SessionUnavailable,
    SetupRejected,
    SetupSession,
)
from carl.io.session_store import Grant, MintedExit
from carl.io.wreq import WreqTransportSettings

pytestmark = pytest.mark.anyio

_GROUP, _OTHER_GROUP = "one", "two"
# Fast enough for tests that are not about timing.
_UNLIMITED = DefaultPoolPolicy(limits=())
_SEARCH = PreparedRequest(RequestPlan(url="https://www.ebay.com/sch/i.html?_nkw=lens"))
_HOME = PreparedRequest(RequestPlan(url="https://www.ebay.com/"))
_GOOD = (
    200,
    '<title>lens | eBay</title><li class="s-card"><a href="/itm/256123456789"></a>'
    '<div class="s-card__title">Lens</div><span class="s-card__price">$20.00</span></li>',
)
_HOMEPAGE = (200, "<title>Electronics, Cars, Fashion | eBay</title>")
_BLOCKED = (403, "<title>Error Page | eBay</title>")

type Reply = tuple[int, str] | Exception


def _new_id() -> str:
    return str(uuid4())


def _acquisition(url: str, reply: tuple[int, str]) -> Acquisition:
    body = AcquiredBody(
        identifier=_new_id(),
        representation={"kind": "content_decoded_http_body", "content_decoded": True},
        media_type="text/html",
        content=reply[1].encode(),
    )
    response = {
        "status_code": reply[0],
        "url": url,
        "headers": [],
        "body": {"artifact_id": body.identifier},
    }
    return Acquisition(
        record={"hops": [{"request": {"url": url}, "response": response}]}, bodies=(body,)
    )


@dataclass
class _World:
    """Answers requests by exit number, so a test decides which exits work."""

    answer: Callable[[int, str], Reply]
    opened: list[int] = field(default_factory=list)
    closed: list[int] = field(default_factory=list)
    sent: list[tuple[int, str]] = field(default_factory=list)
    seeds: list[Cookies] = field(default_factory=list)
    routings: list[tuple[str, ...]] = field(default_factory=list)
    minted: int = 0
    block: anyio.Event | None = None
    sending: anyio.Event = field(default_factory=anyio.Event)

    @asynccontextmanager
    async def client(self, grant: Grant, cookies: Cookies) -> AsyncGenerator[ChannelClient]:
        number = int(grant.exit.state["number"])
        self.opened.append(number)
        self.seeds.append(cookies)
        try:
            yield _Client(self, number, list(cookies))
        finally:
            self.closed.append(number)


@dataclass
class _Client:
    world: _World
    number: int
    jar: list[dict[str, Any]]
    failed: bool = False

    async def send(
        self,
        plan: RequestPlan,
        form_fields: tuple[FormField, ...] | None,
        new_identifier: IdentifierFactory,
    ) -> Acquisition:
        self.world.sent.append((self.number, plan.url))
        self.world.routings.append(plan.routing)
        self.world.sending.set()
        if self.world.block is not None:
            await self.world.block.wait()
        self.jar.append({"name": f"c{len(self.jar)}"})
        reply = self.world.answer(self.number, plan.url)
        if isinstance(reply, Exception):
            self.failed = True
            raise reply
        return _acquisition(plan.url, reply)

    def cookies(self) -> Cookies:
        return tuple(self.jar)

    def is_usable(self) -> bool:
        return not self.failed


@dataclass
class _Source:
    world: _World
    group: str = _GROUP
    lifetime: float | None = 600
    capacity: int = 1

    @property
    def network_path(self) -> tuple[str, ...]:
        return "test", self.group

    def can_open(self, unavailable: frozenset[str]) -> bool:
        return True

    def mint(self, now: float, unavailable: frozenset[str]) -> MintedExit:
        self.world.minted += 1
        return MintedExit(
            {"number": self.world.minted},
            self.capacity,
            None if self.lifetime is None else now + self.lifetime,
        )


def _pool(
    world: _World,
    path: Path | None = None,
    *,
    sources: tuple[_Source, ...] | None = None,
    policy: DefaultPoolPolicy | None = None,
    **options: Any,
):
    sources = sources or (_Source(world),)
    return SessionPool.open(
        path,
        policy=policy or _UNLIMITED,
        sources={source.group: source for source in sources},
        clients={"fake": world.client},
        **options,
    )


def _request(**changes: Any) -> LeaseRequest:
    values: dict[str, Any] = {
        "site": "ebay",
        "page": PageKind.SEARCH,
        "exits": (_GROUP,),
        "transport": "fake",
        **changes,
    }
    return LeaseRequest(**values)


def _limited(start: int = 1, maximum: int | None = None, **changes: Any) -> DefaultPoolPolicy:
    limit = WorkLimit("ebay", "pages", start=start, maximum=maximum or start, **changes)
    return replace(_UNLIMITED, limits=(limit,))


async def test_working_channel_is_reused_with_its_open_client() -> None:
    world = _World(lambda _number, _url: _GOOD)
    async with _pool(world) as pool:
        for _ in range(3):
            async with pool.lease(_request()) as lease:
                exchange = await lease.capture(_SEARCH, _new_id)
                assert exchange.assessment.verdict is Verdict.TYPICAL
        assert world.opened == [1]
        assert world.closed == []
        assert world.routings == [("test", _GROUP)] * 3
    assert world.closed == [1]


async def test_refusal_is_returned_then_the_next_request_moves() -> None:
    world = _World(lambda number, _url: _BLOCKED if number == 1 else _GOOD)
    async with _pool(world) as pool:
        async with pool.lease(_request()) as lease:
            first = await lease.capture(_SEARCH, _new_id)
            second = await lease.capture(_SEARCH, _new_id)
            channels = lease.channels
        assert first.assessment.verdict is Verdict.CHALLENGED
        assert second.assessment.verdict is Verdict.TYPICAL
        assert [number for number, _ in world.sent] == [1, 2]
        assert world.closed == [1]
        bad, good = await pool.summaries(channels)
        assert (bad.retire_reason, bad.verdicts) == ("search_challenged", {"search_challenged": 1})
        assert (good.retire_reason, good.verdicts) == (None, {"search_typical": 1})


async def test_refused_homepage_does_not_condemn_a_channel_for_searching() -> None:
    world = _World(lambda _number, url: _GOOD if "/sch/" in url else _BLOCKED)
    async with _pool(world) as pool, pool.lease(_request()) as lease:
        assert (await lease.capture(_HOME, _new_id)).assessment.verdict is Verdict.CHALLENGED
        assert (await lease.capture(_SEARCH, _new_id)).assessment.verdict is Verdict.TYPICAL
        assert world.opened == [1]


async def test_replacements_are_limited_and_the_lease_stays_usable() -> None:
    def answer(number: int, _url: str) -> Reply:
        return _GOOD if number > 4 else _BLOCKED

    async def incomplete(session: SetupSession, new_identifier: IdentifierFactory) -> None:
        exchange = await session.capture(_SEARCH, new_identifier)
        if exchange.assessment.verdict is Verdict.TYPICAL:
            session.memo["ready"] = True

    world = _World(answer)
    async with (
        _pool(world, maximum_replacements=2) as pool,
        pool.lease(_request(), setup=SessionSetup("ready", incomplete)) as lease,
    ):
        with pytest.raises(SessionUnavailable) as unavailable:
            await lease.capture(_SEARCH, _new_id)
        assert "replacement_limit" in unavailable.value.reasons
        assert len(world.sent) == 3
        assert (await lease.capture(_SEARCH, _new_id)).assessment.verdict is Verdict.TYPICAL


async def test_transport_failure_raises_then_the_lease_continues_elsewhere() -> None:
    failure = AcquisitionFailure("failed", result={"stopping_condition": "transport_failure"})
    world = _World(lambda number, _url: failure if number == 1 else _GOOD)
    async with _pool(world) as pool, pool.lease(_request()) as lease:
        with pytest.raises(AcquisitionFailure):
            await lease.capture(_SEARCH, _new_id)
        await lease.capture(_SEARCH, _new_id)
        assert world.opened == [1, 2]


async def test_exhausted_provider_moves_work_to_the_next_group() -> None:
    failure = AcquisitionFailure(
        "failed", result={"network_provider_result": {"category": "proxy_quota_exhausted"}}
    )
    world = _World(lambda number, _url: failure if number == 1 else _GOOD)
    sources = (_Source(world), _Source(world, _OTHER_GROUP))
    async with (
        _pool(world, sources=sources) as pool,
        pool.lease(_request(exits=(_GROUP, _OTHER_GROUP))) as lease,
    ):
        with pytest.raises(AcquisitionFailure):
            await lease.capture(_SEARCH, _new_id)
        await lease.capture(_SEARCH, _new_id)
        assert world.routings == [("test", _GROUP), ("test", _OTHER_GROUP)]
        with pytest.raises(SessionUnavailable) as unavailable:
            async with pool.lease(_request(), maximum_wait_seconds=0.05):
                pass
        assert unavailable.value.reasons == ("group_cooling",)
        assert unavailable.value.retry_at is not None


async def test_sequence_is_interrupted_before_anything_is_sent_elsewhere() -> None:
    world = _World(lambda number, _url: _BLOCKED if number == 1 else _GOOD)
    async with _pool(world) as pool, pool.lease(_request()) as lease:
        sequence = lease.sequence()
        await lease.capture(_SEARCH, _new_id, sequence=sequence)
        with pytest.raises(SequenceInterrupted):
            await lease.capture(_SEARCH, _new_id, sequence=sequence)
        assert len(world.sent) == 1
        await lease.capture(_SEARCH, _new_id, sequence=lease.sequence())
        assert [number for number, _ in world.sent] == [1, 2]


async def test_setup_runs_once_per_channel_and_requests_use_its_values() -> None:
    world = _World(
        lambda number, url: (
            _HOMEPAGE if url.endswith(".com/") else _BLOCKED if number == 1 else _GOOD
        )
    )

    async def prepare(session: SetupSession, new_identifier: IdentifierFactory) -> None:
        await session.capture(_HOME, new_identifier)
        session.memo["token"] = f"token{len(world.sent)}"

    def build(memo: dict[str, Any]) -> PreparedRequest:
        return PreparedRequest(
            RequestPlan(url=f"https://www.ebay.com/sch/i.html?token={memo['token']}")
        )

    async with _pool(world) as pool:
        async with pool.lease(_request(), setup=SessionSetup("token", prepare)) as lease:
            for _ in range(3):
                await lease.capture(build, _new_id)
        async with pool.lease(_request(), setup=SessionSetup("token", prepare)) as lease:
            await lease.capture(build, _new_id)
    search = "https://www.ebay.com/sch/i.html?token="
    home = "https://www.ebay.com/"
    assert world.sent == [
        (1, home),
        (1, f"{search}token1"),
        (2, home),
        (2, f"{search}token3"),
        (2, f"{search}token3"),
        (2, f"{search}token3"),
    ]


async def _screen(session: SetupSession, new_identifier: IdentifierFactory) -> None:
    exchange = await session.capture(_HOME, new_identifier)
    if exchange.assessment.verdict is not Verdict.TYPICAL:
        raise SetupRejected("homepage_refused")
    session.memo["home"] = True


@pytest.mark.parametrize(
    ("limit", "expected"),
    ((ScreeningLimit(3, 60), 3), (ScreeningLimit(100, 0.000001), 1)),
)
async def test_screening_has_its_own_limits(limit: ScreeningLimit, expected: int) -> None:
    world = _World(lambda _number, _url: _BLOCKED)
    async with (
        _pool(world, maximum_replacements=0) as pool,
        pool.lease(_request(), setup=SessionSetup("home", _screen, screening=limit)) as lease,
    ):
        with pytest.raises(SessionUnavailable) as unavailable:
            await lease.capture(_SEARCH, _new_id)
        assert unavailable.value.reasons == ("screening_limit", "homepage_refused")
        assert world.closed == list(range(1, expected + 1))
        assert lease.rejected_channels == lease.channels
        summaries = await pool.summaries(lease.channels)
        assert {item.retire_reason for item in summaries} == {"homepage_refused"}


def _transport_failure(category: str | None = None) -> AcquisitionFailure:
    return AcquisitionFailure(
        "failed",
        result={"network_provider_result": {"category": category}} if category else {},
    )


async def _direct(world: _World, maximum_attempts: int = 1) -> dict[str, Any]:
    async with _pool(world) as pool:
        return await _run_pooled(
            pool,
            _ebay_search("lens", "ebay_anonymous", "fake"),
            cookies=[],
            network_path=("test", _GROUP),
            exit_group=_GROUP,
            maximum_attempts=maximum_attempts,
        )


async def test_direct_search_hunts_past_bad_exits_within_one_attempt() -> None:
    def answer(number: int, url: str) -> Reply:
        if number in (4, 9):
            return _transport_failure()
        if number < 30:
            return _BLOCKED
        return _GOOD if "/sch/" in url else _HOMEPAGE

    world = _World(answer)
    result = await _direct(world)
    assert result["worked"] is True
    assert result["exits_rejected"] == 29
    assert result["homepage"]["verdict"] == "typical"
    assert [item["requests"] for item in result["sessions"]] == [2]
    assert [number for number, url in world.sent if "/sch/" in url] == [30]


async def test_exit_refused_only_on_its_first_homepage_visit_is_kept() -> None:
    visits = 0

    def answer(_number: int, url: str) -> Reply:
        nonlocal visits
        if "/sch/" in url:
            return _GOOD
        visits += 1
        return _BLOCKED if visits == 1 else _HOMEPAGE

    world = _World(answer)
    result = await _direct(world)
    assert (result["worked"], result["exits_rejected"]) == (True, 0)
    assert [number for number, _ in world.sent] == [1, 1, 1]


async def test_blocked_ebay_page_gets_three_tries_in_a_session() -> None:
    ebay = replace(DEFAULT_WORK_LIMITS[0], gap_seconds=(0, 0))
    assert (ebay.site, ebay.refusals_before_replacing) == ("ebay", 3)
    world = _World(lambda _number, _url: _BLOCKED)
    async with (
        _pool(world, policy=DefaultPoolPolicy(limits=(ebay,))) as pool,
        pool.lease(_request()) as lease,
    ):
        for _ in range(4):
            await lease.capture(_SEARCH, _new_id)
    assert [number for number, _ in world.sent] == [1, 1, 1, 2]


async def test_direct_search_stops_hunting_at_its_limit() -> None:
    world = _World(lambda _number, _url: _BLOCKED)
    result = await _direct(world, maximum_attempts=3)
    assert (result["worked"], result["attempts"]) == (False, [])
    assert result["session_unavailable"] == ["screening_limit", "homepage_challenged"]
    # Each exit gets a second visit before it is given up.
    assert (result["exits_rejected"], len(world.sent)) == (60, 120)
    assert 290 <= result["retry_in_seconds"] <= 300


@pytest.mark.parametrize(("category", "sent"), ((None, 3), ("proxy_quota_exhausted", 1)))
async def test_direct_search_reports_an_outage_instead_of_hunting_through_it(
    category: str | None, sent: int
) -> None:
    world = _World(lambda _number, _url: _transport_failure(category))
    result = await _direct(world)
    assert [item["classification"] for item in result["attempts"]] == ["transport_failure"]
    assert len(world.sent) == sent


async def _fetch(pool: SessionPool, **changes: Any) -> Any:
    async with pool.lease(_request(**changes)) as lease:
        return await lease.capture(_SEARCH, _new_id)


@dataclass
class _Load:
    """Holds each request briefly and records how many overlapped."""

    world: _World
    peak: int = 0
    active: int = 0

    async def run(self, pool: SessionPool, count: int, **changes: Any) -> None:
        async def one() -> None:
            async with pool.lease(_request(**changes)) as lease:

                async def started() -> None:
                    self.active += 1
                    self.peak = max(self.peak, self.active)
                    await anyio.sleep(0.02)
                    self.active -= 1

                await lease.capture(_SEARCH, _new_id, before_send=started)

        async with anyio.create_task_group() as group:
            for _ in range(count):
                group.start_soon(one)


async def test_sessions_in_use_are_limited_for_each_kind_of_work() -> None:
    world = _World(lambda _number, _url: _GOOD)
    async with _pool(world, policy=_limited(2)) as pool:
        async with pool.lease(_request()), pool.lease(_request()):
            with pytest.raises(SessionUnavailable) as unavailable:
                async with pool.lease(_request(), maximum_wait_seconds=0.05):
                    pass
            assert unavailable.value.reasons == ("session_limit",)
            async with pool.lease(_request(work="images"), maximum_wait_seconds=0.05):
                pass
        load = _Load(world)
        await load.run(pool, 12)
        assert len(world.opened) <= 3
        assert load.peak == 2


@pytest.mark.parametrize(
    ("policy", "expected"),
    (
        (replace(_UNLIMITED, maximum_requests=3), 3),
        (replace(_UNLIMITED, group_requests={_GROUP: 2, _OTHER_GROUP: 9}), 2),
    ),
)
async def test_requests_in_flight_are_limited(policy: DefaultPoolPolicy, expected: int) -> None:
    world = _World(lambda _number, _url: _GOOD)
    async with _pool(world, policy=policy) as pool:
        load = _Load(world)
        await load.run(pool, 12)
        assert load.peak == expected
        assert len(world.sent) == 12


async def test_session_rests_after_sustained_use_while_another_takes_over() -> None:
    world = _World(lambda _number, _url: _GOOD)
    policy = _limited(rest_after=2, rest_seconds=(60, 60))
    async with _pool(world, policy=policy) as pool:
        async with pool.lease(_request()) as lease:
            for _ in range(3):
                await lease.capture(_SEARCH, _new_id)
        await _fetch(pool)
        assert [number for number, _ in world.sent] == [1, 1, 2, 2]
        # Pages that belong together wait for their own session instead.
        async with pool.lease(_request(), maximum_wait_seconds=0.1) as lease:
            sequence = lease.sequence()
            await lease.capture(_SEARCH, _new_id, sequence=sequence)
            await lease.capture(_SEARCH, _new_id, sequence=sequence)
            with pytest.raises(SessionUnavailable) as unavailable:
                await lease.capture(_SEARCH, _new_id, sequence=sequence)
        assert unavailable.value.reasons == ("session_gap",)
        assert unavailable.value.retry_at is not None


async def test_sessions_sharing_an_exit_space_out_their_requests() -> None:
    world = _World(lambda _number, _url: _GOOD)
    policy = replace(_UNLIMITED, exit_gap_seconds=(0.3, 0.3))
    async with (
        _pool(world, sources=(_Source(world, capacity=2),), policy=policy) as pool,
        pool.lease(_request()) as one,
        pool.lease(_request(site="facebook")) as two,
    ):
        assert world.opened == [1, 1]
        started = anyio.current_time()
        await one.capture(_SEARCH, _new_id)
        await two.capture(_SEARCH, _new_id)
        assert anyio.current_time() - started >= 0.3


async def test_session_limit_rises_with_good_pages_and_halves_under_pressure() -> None:
    blocked: set[int] = set()
    world = _World(lambda number, _url: _BLOCKED if number in blocked else _GOOD)
    policy = replace(_limited(1, 4), good_pages_before_raising=3)

    def allowed() -> int:
        row = pool._store._connection.execute("SELECT sessions FROM allowances").fetchone()
        return row["sessions"]

    async with _pool(world, policy=policy) as pool:
        for _ in range(3):
            await _fetch(pool)
        assert allowed() == 2
        # One session at a time says nothing about whether three would be tolerated.
        for _ in range(6):
            await _fetch(pool)
        assert allowed() == 2
        for _ in range(12):
            await _Load(world).run(pool, 4)
        assert allowed() == 4
        # A new exit that never worked is a bad exit, not pressure.
        blocked.update(range(world.minted + 1, 1000))
        await _fetch(pool, reuse=Reuse.FRESH)
        assert allowed() == 4
        blocked.update(range(1000))
        await _fetch(pool)
        assert allowed() == 2
        # Several blocks at the same moment count once.
        await _fetch(pool)
        assert allowed() == 2


async def test_hunts_are_limited_and_pause_after_one_fails() -> None:
    world = _World(lambda _number, _url: _BLOCKED)
    policy = replace(_UNLIMITED, maximum_hunts=2)
    setup = SessionSetup("home", _screen, screening=ScreeningLimit(3, 60))
    async with _pool(world, policy=policy) as pool:
        async with (
            pool.lease(_request(), setup=setup) as lease,
            pool.lease(_request(), setup=setup),
        ):
            with pytest.raises(SessionUnavailable) as unavailable:
                async with pool.lease(_request(), setup=setup, maximum_wait_seconds=0.05):
                    pass
            assert unavailable.value.reasons == ("hunt_limit",)
            with pytest.raises(SessionUnavailable) as unavailable:
                await lease.capture(_SEARCH, _new_id)
            assert unavailable.value.hunt is not None
            assert unavailable.value.hunt["exits_rejected"] == 3
            assert unavailable.value.hunt["reasons"] == {"homepage_refused": 3}
        sent = len(world.sent)
        with pytest.raises(SessionUnavailable) as unavailable:
            async with pool.lease(_request(avoid=frozenset(lease.channels)), setup=setup) as lease:
                pass
            async with pool.lease(_request(), setup=setup, maximum_wait_seconds=1) as lease:
                await lease.capture(_SEARCH, _new_id)
        assert "hunt_paused" in unavailable.value.reasons
        assert unavailable.value.retry_at is not None
        assert len(world.sent) == sent + 1
        # Work that does not hunt is unaffected.
        await _fetch(pool)


async def test_request_vetoed_before_sending_is_not_recorded() -> None:
    world = _World(lambda _number, _url: _GOOD)

    async def refuse() -> None:
        raise KeyError("no budget")

    async with _pool(world, policy=replace(_UNLIMITED, maximum_requests=1)) as pool:
        async with pool.lease(_request()) as lease:
            with pytest.raises(KeyError):
                await lease.capture(_SEARCH, _new_id, before_send=refuse)
            assert world.sent == []
            await lease.capture(_SEARCH, _new_id)
            (summary,) = await pool.summaries(lease.channels)
            assert (summary.requests, summary.verdicts) == (1, {"search_typical": 1})
        assert world.opened == [1]


async def test_cancelled_waiter_leaves_nothing_behind() -> None:
    world = _World(lambda _number, _url: _GOOD)
    async with _pool(world, policy=_limited(1)) as pool:
        for delay in (0, 0.001, 0.005, 0.02, 0.1):
            async with pool.lease(_request()) as lease:
                await lease.capture(_SEARCH, _new_id)
                with anyio.move_on_after(delay):
                    await _fetch(pool)
            with anyio.move_on_after(delay):
                await _fetch(pool)
        with anyio.fail_after(2):
            await _fetch(pool)
        connection = pool._store._connection
        assert connection.execute("SELECT count(*) FROM waiters").fetchone()[0] == 0
        assert (
            connection.execute(
                "SELECT count(*) FROM channels WHERE lease_token IS NOT NULL OR in_flight IS NOT NULL"
            ).fetchone()[0]
            == 0
        )


async def test_preferred_channel_is_used_when_idle() -> None:
    world = _World(lambda _number, _url: _GOOD)
    async with _pool(world) as pool:
        async with pool.lease(_request()) as one, pool.lease(_request()) as two:
            await one.capture(_SEARCH, _new_id)
            await two.capture(_SEARCH, _new_id)
            channels = (*one.channels, *two.channels)
        for channel in (*channels, *channels):
            async with pool.lease(_request(prefer=channel)) as lease:
                assert lease.channels == (channel,)
                assert lease.provenance()["channel"] == channel
                memo = pool.memo(channel)
                assert memo is not None
                memo["seen"] = channel
        assert all((pool.memo(channel) or {})["seen"] == channel for channel in channels)
        assert pool.memo("unknown") is None


def test_datacenter_exits_are_ports_and_mobile_exits_are_session_names() -> None:
    base = _settings()
    endpoint = base.route.endpoint.model_copy(update={"port": 11000})
    mobile = base.model_copy(
        update={
            "route": base.route.model_copy(update={"endpoint": endpoint}),
            "endpoint_port_end": 11002,
        }
    )
    datacenter = mobile.model_copy(
        update={
            "route": mobile.route.model_copy(update={"product": DecodoProduct.DATACENTER_PROXY})
        }
    )
    source = DecodoExitSource("decodo_datacenter", datacenter)
    taken: frozenset[str] = frozenset()
    for _ in range(3):
        assert source.can_open(taken)
        minted = source.mint(0, taken)
        assert minted.address is not None
        assert minted.address == f"decodo_datacenter:{minted.state['port']}"
        assert minted.address not in taken
        assert minted.expires_at is None
        taken |= {minted.address}
    assert not source.can_open(taken)
    source = DecodoExitSource("decodo_mobile", mobile)
    assert source.can_open(taken)
    minted = source.mint(0, taken)
    assert minted.address is None
    assert minted.expires_at is not None


async def test_refused_address_is_not_reopened_for_that_site() -> None:
    world = _World(lambda _number, url: _GOOD if "facebook" in url else _BLOCKED)

    @dataclass
    class Fixed(_Source):
        def can_open(self, unavailable: frozenset[str]) -> bool:
            return "only" not in unavailable

        def mint(self, now: float, unavailable: frozenset[str]) -> MintedExit:
            return replace(super().mint(now, unavailable), address="only")

    async with _pool(world, sources=(Fixed(world),)) as pool:
        await _fetch(pool)
        with pytest.raises(SessionUnavailable) as unavailable:
            async with pool.lease(_request(), maximum_wait_seconds=0.05):
                pass
        assert unavailable.value.reasons == ("no_exit_available",)
        async with pool.lease(_request(site="facebook")):
            pass
        assert world.minted == 2


async def test_older_pool_file_is_replaced(tmp_path: Path) -> None:
    path = tmp_path / "sessions" / "pool.sqlite3"
    path.parent.mkdir(mode=0o700)
    with closing(sqlite3.connect(path)) as connection:
        connection.executescript(
            "CREATE TABLE exits (ref); CREATE TABLE channels (ref); PRAGMA user_version=1"
        )
    path.chmod(0o600)
    world = _World(lambda _number, _url: _GOOD)
    async with _pool(world, path) as pool:
        await _fetch(pool)
    with closing(sqlite3.connect(path)) as connection:
        connection.execute("PRAGMA user_version=99")
    with pytest.raises(ConfigurationFailure):
        async with _pool(world, path):
            pass


def test_configured_limits_replace_the_defaults() -> None:
    document = tomllib.loads(
        """
        maximum_requests = 40
        maximum_exit_group_requests = { decodo_mobile = 4 }
        [[limits]]
        site = "ebay"
        work = "pages"
        sessions = { start = 3, maximum = 6 }
        gap_seconds = [1, 2.5]
        """
    )
    policy = configured_policy(SessionPoolConfiguration.model_validate(document))
    assert policy.maximum_requests == 40
    assert policy.group_requests == {"decodo_mobile": 4, "decodo_datacenter": 30}
    limits = {limit.scope: limit for limit in policy.limits}
    changed = limits["ebay", "pages"]
    assert (changed.start, changed.maximum, changed.gap_seconds) == (3, 6, (1, 2.5))
    assert limits["facebook", "searches"].maximum == 10
    with pytest.raises(ValueError, match="Duplicate"):
        SessionPoolConfiguration.model_validate({"limits": document["limits"] * 2})


async def test_late_report_corrects_the_verdict_and_retires_a_borrowed_channel() -> None:
    world = _World(lambda _number, _url: _GOOD)
    async with _pool(world) as pool:
        async with pool.lease(_request()) as lease:
            exchange = await lease.capture(_SEARCH, _new_id)
        async with pool.lease(_request()) as lease:
            await lease.capture(_SEARCH, _new_id)
            bad = Assessment(verdict=Verdict.CHALLENGED, assessor="test")
            # The newer success outweighs a correction to an older response.
            assert await pool.report(exchange.ref, bad)
            latest = await lease.capture(_SEARCH, _new_id)
            assert world.opened == [1]
            assert await pool.report(latest.ref, bad)
            await lease.capture(_SEARCH, _new_id)
            assert world.opened == [1, 2]
        (summary,) = await pool.summaries((exchange.ref.channel,))
        assert summary.requests == 3
        assert summary.verdicts == {"search_challenged": 2, "search_typical": 1}
        assert not await pool.report(type(exchange.ref)("unknown", 1), bad)


async def test_cancelled_request_retires_its_channel_but_idle_cancellation_does_not() -> None:
    world = _World(lambda _number, _url: _GOOD)
    async with _pool(world) as pool:
        with anyio.move_on_after(0.05):
            async with pool.lease(_request()) as lease:
                await lease.capture(_SEARCH, _new_id)
                await anyio.sleep_forever()
        async with pool.lease(_request()) as lease:
            await lease.capture(_SEARCH, _new_id)
        assert world.opened == [1]
        world.block, world.sending = anyio.Event(), anyio.Event()
        async with anyio.create_task_group() as group:

            async def borrow() -> None:
                async with pool.lease(_request()) as lease:
                    await lease.capture(_SEARCH, _new_id)

            group.start_soon(borrow)
            await world.sending.wait()
            group.cancel_scope.cancel()
        assert world.closed == [1]
        world.block = None
        async with pool.lease(_request()) as lease:
            await lease.capture(_SEARCH, _new_id)
        assert world.opened == [1, 2]


async def test_caller_errors_pass_through_unwrapped() -> None:
    world = _World(lambda _number, _url: _GOOD)
    with pytest.raises(KeyError):
        async with _pool(world) as pool, pool.lease(_request()):
            raise KeyError("caller")
    assert world.closed == [1]


async def test_fresh_leases_never_share() -> None:
    world = _World(lambda _number, _url: _GOOD)
    async with _pool(world) as pool:
        for _ in range(2):
            async with pool.lease(_request(reuse=Reuse.FRESH)) as lease:
                await lease.capture(_SEARCH, _new_id)
        assert world.opened == world.closed == [1, 2]


async def test_imported_cookies_stay_separate_from_anonymous_sessions() -> None:
    world = _World(lambda _number, _url: _GOOD)
    seed = ({"name": "signed_in"},)
    async with _pool(world) as pool:
        async with pool.lease(_request()) as lease:
            await lease.capture(_SEARCH, _new_id)
        async with pool.lease(_request(identity="imported"), initial_cookies=seed) as lease:
            await lease.capture(_SEARCH, _new_id)
        async with pool.lease(_request()) as lease:
            await lease.capture(_SEARCH, _new_id)
        with pytest.raises(ValueError, match="identity"):
            async with pool.lease(_request(), initial_cookies=seed):
                pass
    assert world.seeds == [(), seed]
    assert [number for number, _ in world.sent] == [1, 2, 1]


async def test_expiring_exit_is_not_used() -> None:
    world = _World(lambda _number, _url: _GOOD)
    async with _pool(world, sources=(_Source(world, lifetime=0.2),)) as pool:
        async with pool.lease(_request()) as lease:
            await lease.capture(_SEARCH, _new_id)
            await anyio.sleep(0.25)
            await lease.capture(_SEARCH, _new_id)
        assert world.opened == [1, 2]


async def test_spacing_is_applied_inside_capture() -> None:
    world = _World(lambda _number, _url: _GOOD)
    async with (
        _pool(world, policy=_limited(gap_seconds=(0.3, 0.3))) as pool,
        pool.lease(_request()) as lease,
    ):
        started = anyio.current_time()
        await lease.capture(_SEARCH, _new_id)
        await lease.capture(_SEARCH, _new_id)
        assert anyio.current_time() - started >= 0.3


async def test_full_pool_serves_interactive_work_first() -> None:
    world = _World(lambda _number, _url: _GOOD)
    order: list[str] = []
    async with _pool(world, maximum_leased=1) as pool, anyio.create_task_group() as group:

        async def borrow(name: str, priority: LeasePriority) -> None:
            async with pool.lease(_request(priority=priority)) as lease:
                order.append(name)
                await lease.capture(_SEARCH, _new_id)

        async with pool.lease(_request()):
            group.start_soon(borrow, "background", LeasePriority.BACKGROUND)
            await anyio.sleep(0.1)
            group.start_soon(borrow, "interactive", LeasePriority.INTERACTIVE)
            await anyio.sleep(0.4)
            assert order == []
    assert order == ["interactive", "background"]


async def test_pools_sharing_a_file_hand_over_cookies_without_sharing_a_channel(
    tmp_path: Path,
) -> None:
    path = tmp_path / "sessions" / "pool.sqlite3"
    first, second = (_World(lambda _number, _url: _GOOD) for _ in range(2))
    second.minted = 100
    async with _pool(first, path) as one, _pool(second, path) as two:
        async with one.lease(_request()) as lease:
            await lease.capture(_SEARCH, _new_id)
            async with two.lease(_request()) as other:
                await other.capture(_SEARCH, _new_id)
                assert second.opened == [101]
        async with two.lease(_request()) as lease, two.lease(_request()) as other:
            await lease.capture(_SEARCH, _new_id)
            await other.capture(_SEARCH, _new_id)
        # The second pool took over exit 1 with the cookies the first pool saved.
        assert second.opened == [101, 1]
        assert second.seeds == [(), ({"name": "c0"},)]
        # The first pool's own connection is now stale, so it opens another.
        async with one.lease(_request()) as lease, one.lease(_request()) as other:
            await lease.capture(_SEARCH, _new_id)
            await other.capture(_SEARCH, _new_id)
        assert sorted(first.opened) == [1, 1, 101]
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    assert stat.S_IMODE(path.parent.stat().st_mode) == 0o700


async def test_abandoned_lease_is_recovered_but_not_reused(tmp_path: Path) -> None:
    path = tmp_path / "sessions" / "pool.sqlite3"
    world = _World(lambda _number, _url: _GOOD)
    async with _pool(world, path, lease_seconds=0.4) as pool:
        async with pool.lease(_request()) as lease:
            await lease.capture(_SEARCH, _new_id)
            # Renewal keeps a live holder's lease well past its nominal length.
            await anyio.sleep(0.8)
            await lease.capture(_SEARCH, _new_id)
            assert world.opened == [1]
            # Losing the lease, as after a long suspension, moves the work elsewhere.
            pool._store._connection.execute("UPDATE channels SET lease_expires_at=0")
            await lease.capture(_SEARCH, _new_id)
        assert world.opened == [1, 2]


_RACE = """
import sys, time
from pathlib import Path
from carl.core.session_pool import DefaultPoolPolicy, LeaseRequest, WorkLimit
from carl.core.site_profiles import PageKind
from carl.io.session_store import Grant, LeaseAsk, MintedExit, SessionStore

class Source:
    network_path = ("test",)
    def can_open(self, unavailable): return "only" not in unavailable
    def mint(self, now, unavailable): return MintedExit({}, 1, None, "only")

path, log, name = Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3]
store = SessionStore(path, now=time.time, policy=DefaultPoolPolicy(limits=()),
    sources={"test": Source()}, holder=name, maximum_leased=9, lease_seconds=60)
request = LeaseRequest("ebay", PageKind.SEARCH, ("test",), "fake")
done = 0
while done < 15:
    (grant,) = store.decide((LeaseAsk(name, request, time.time()),))
    if not isinstance(grant, Grant):
        time.sleep(0.002)
        continue
    with log.open("a") as file: file.write(f"in {grant.channel}\\n")
    time.sleep(0.002)
    with log.open("a") as file: file.write(f"out {grant.channel}\\n")
    store.release(grant.lease_token, cookies=())
    done += 1
store.close()
"""


def test_separate_processes_never_hold_one_channel_together(tmp_path: Path) -> None:
    log = tmp_path / "log"
    command = [sys.executable, "-c", _RACE, str(tmp_path / "s" / "pool.sqlite3"), str(log)]
    processes = [subprocess.Popen([*command, f"holder{index}"]) for index in range(4)]
    try:
        assert [process.wait(timeout=60) for process in processes] == [0] * 4
    finally:
        for process in processes:
            if process.poll() is None:
                process.kill()
                process.wait()
    entries = [line.split() for line in log.read_text().splitlines()]
    assert [kind for kind, _ in entries] == ["in", "out"] * 60
    assert len({channel for _, channel in entries}) == 1


# Real clients. A local proxy stands in for Decodo and refuses its first session.


@dataclass
class _Proxy:
    port: int
    requests: list[tuple[str, str, str]]
    refused: set[str]


@pytest.fixture
def proxy() -> Iterator[_Proxy]:
    state = _Proxy(0, [], set())

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_GET(self) -> None:
            encoded = self.headers.get("Proxy-Authorization", "Basic ").split()[-1]
            username = base64.b64decode(encoded).decode().split(":")[0]
            session = username.partition("-session_iplock-")[2].partition("-")[0]
            path = urlsplit(self.path).path
            state.requests.append((session, path, self.headers.get("Cookie", "")))
            if session in state.refused and path != "/":
                status, text = _BLOCKED
            else:
                status, text = _HOMEPAGE if path == "/" else _GOOD
            body = text.encode()
            self.send_response(status)
            self.send_header("Content-Type", "text/html")
            self.send_header("Content-Length", str(len(body)))
            if path == "/":
                self.send_header("Set-Cookie", "host=only; Path=/; Max-Age=3600; HttpOnly")
                self.send_header("Set-Cookie", "wide=1; Path=/; Domain=.ebay.com")
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: object) -> None:
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    state.port = server.server_port
    thread = threading.Thread(target=server.serve_forever)
    thread.start()
    try:
        yield state
    finally:
        server.shutdown()
        thread.join()
        server.server_close()


def _decodo_pool(proxy: _Proxy, path: Path, sessions: Iterator[str]):
    base = _settings()
    endpoint = type(base.route.endpoint).model_validate(
        {"scheme": "http", "host": "127.0.0.1", "port": proxy.port}
    )
    settings = base.model_copy(
        update={"route": base.route.model_copy(update={"endpoint": endpoint})}
    )
    credentials = DecodoCredentials.model_validate({"proxy_password": "proxy-secret"})
    routes = {"decodo_mobile": DecodoRoute(settings, StaticDecodoCredentialSource(credentials))}
    return SessionPool.open(
        path,
        policy=_UNLIMITED,
        sources={
            "decodo_mobile": DecodoExitSource(
                "decodo_mobile", settings, session_factory=lambda: next(sessions)
            )
        },
        clients={
            HTTPX_TRANSPORT: httpx_client_factory(routes),
            "wreq": wreq_client_factory(routes, WreqTransportSettings()),
        },
    )


@pytest.mark.parametrize("transport", ("wreq", HTTPX_TRANSPORT))
async def test_direct_search_leaves_a_refused_exit_and_the_next_run_reuses_the_good_one(
    proxy: _Proxy,
    tmp_path: Path,
    transport: str,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The local proxy has no certificates. Everything else is the production client.
    real_client: Any = wreq.blocking.Client
    monkeypatch.setattr(
        wreq.blocking,
        "Client",
        lambda **options: real_client(**{**options, "https_only": False}),
    )
    path = tmp_path / "sessions" / "pool.sqlite3"
    proxy.refused.add("refused")
    route = _settings().route.network_path

    def plain_http(request: PreparedRequest) -> PreparedRequest:
        url = request.plan.url.replace("https://", "http://")
        return PreparedRequest(request.plan.model_copy(update={"url": url}))

    async def run(sessions: Iterator[str]) -> dict[str, Any]:
        search = _ebay_search("lens", "ebay_anonymous", transport)
        assert isinstance(search.request, PreparedRequest)
        search.request = plain_http(search.request)
        original = search.setup.run

        async def setup(session: SetupSession, new_identifier: IdentifierFactory) -> None:
            async def capture(request: PreparedRequest, new_id: IdentifierFactory) -> Any:
                return await session.capture(plain_http(request), new_id)

            await original(SetupSession(session.memo, capture), new_identifier)

        search.setup = replace(search.setup, run=setup)
        async with _decodo_pool(proxy, path, sessions) as pool:
            return await _run_pooled(
                pool,
                search,
                cookies=[],
                network_path=route,
                exit_group="decodo_mobile",
                maximum_attempts=3,
            )

    first = await run(iter(("refused", "accepted")))
    assert first["worked"] is True
    assert first["search"]["listing_count"] == 1
    assert [attempt["verdict"] for attempt in first["attempts"]] == ["challenged", "typical"]
    assert [item["retire_reason"] for item in first["sessions"]] == ["search_challenged", None]

    # A separate pool, as in a later command, continues with the saved session.
    second = await run(iter(()))
    assert second["worked"] is True
    assert second["homepage"] is None
    assert second["attempts"][0]["channel"] == first["attempts"][1]["channel"]
    assert [(session, path) for session, path, _ in proxy.requests] == [
        ("refused", "/"),
        ("refused", "/sch/i.html"),
        ("accepted", "/"),
        ("accepted", "/sch/i.html"),
        ("accepted", "/sch/i.html"),
    ]
    cookies = [set(item.split("; ")) - {""} for _, _, item in proxy.requests]
    assert cookies == [set(), {"host=only", "wide=1"}, set()] + [{"host=only", "wide=1"}] * 2
    exposed = json.dumps([first, second]) + caplog.text
    for secret in ("proxy-secret", "refused-", "accepted", "host=only"):
        assert secret not in exposed


def test_seed_wreq_jar_preserves_same_site_flags() -> None:
    base: dict[str, JsonValue] = {
        "domain": ".ebay.com",
        "path": "/",
        "http_only": False,
        "secure": True,
        "session": True,
    }
    cases: list[tuple[str, dict[str, JsonValue], tuple[bool, bool], str | None]] = [
        ("c_lax", {"sameSite": "Lax"}, (True, False), "SameSite=Lax"),
        ("c_strict", {"sameSite": "Strict"}, (False, True), "SameSite=Strict"),
        ("c_none", {"sameSite": "None"}, (False, False), "SameSite=None"),
        (
            "c_lax_flag",
            {"same_site_lax": True, "same_site_strict": False},
            (True, False),
            "SameSite=Lax",
        ),
        ("c_strict_flag", {"same_site_strict": True}, (False, True), "SameSite=Strict"),
        ("c_unspec", {"sameSite": "unspecified"}, (False, False), None),
        ("c_omit", {}, (False, False), None),
    ]
    cookies: list[dict[str, JsonValue]] = [
        {**base, "name": name, "value": "v", **extra} for name, extra, _, _ in cases
    ]
    jar = wreq.Jar()
    seed_wreq_jar(jar, cookies)

    for name, _, flags, directive in cases:
        found = jar.get(name, "https://ebay.com/")
        assert found is not None
        assert (found.same_site_lax, found.same_site_strict) == flags, name
        if directive is None:
            assert "SameSite" not in str(found), name
        else:
            assert directive in str(found), name
