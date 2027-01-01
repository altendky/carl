"""Lend working network sessions, replacing them when a site stops cooperating.

A caller takes a lease and sends requests. The pool chooses the exit and cookies,
waits when it must, judges each response, and moves the lease to another channel
between requests. It never resends a request.
"""

import logging
import sqlite3
from collections import Counter
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from dataclasses import dataclass, field, replace
from functools import partial
from pathlib import Path
from time import time
from typing import Any, Protocol
from uuid import uuid4

import anyio
from anyio.abc import TaskGroup, TaskStatus

from carl.core.content_encoding import decoded_stored_body
from carl.core.http import (
    FormField,
    RequestPlan,
    stored_content_encodings,
    stored_response_charset,
)
from carl.core.models import JsonValue
from carl.core.session_pool import (
    ExchangeRef,
    LeaseRequest,
    NotBefore,
    PoolPolicy,
    Refuse,
    Replace,
    Reuse,
    Wait,
)
from carl.core.site_profiles import (
    SITE_PROFILES,
    Assessment,
    PageKind,
    ResponseView,
    SiteProfile,
    Verdict,
)
from carl.io.cleanup import shielded_cleanup
from carl.io.httpx import Acquisition, AcquisitionFailure, IdentifierFactory
from carl.io.local_resources import detached_local_execution
from carl.io.session_store import (
    Admitted,
    Answer,
    Ask,
    ChannelSummary,
    ExitSource,
    Grant,
    LeaseAsk,
    LostLease,
    RequestAsk,
    SessionStore,
)

_LOGGER = logging.getLogger(__name__)
_POLL_SECONDS = 0.25

type Cookies = tuple[dict[str, JsonValue], ...]


class SessionUnavailable(Exception):
    """No session could be lent. Nothing was sent, so this consumes no attempt."""

    def __init__(
        self,
        reasons: tuple[str, ...],
        *,
        retry_at: float | None = None,
        permanent: bool = False,
        hunt: dict[str, JsonValue] | None = None,
    ):
        super().__init__(f"No network session is available: {', '.join(reasons)}")
        self.reasons = reasons
        self.retry_at = retry_at
        self.permanent = permanent
        # A summary of the exits tried, when looking for a new one failed.
        self.hunt = hunt


class SequenceInterrupted(Exception):
    """The channel changed under a sequence. Nothing was sent; start the sequence again."""


class SetupRejected(Exception):
    """Raised by setup code when this channel is not worth using. It is replaced."""

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


class ChannelClient(Protocol):
    """One live connection owner. It never changes its exit or cookie collection."""

    async def send(
        self,
        plan: RequestPlan,
        form_fields: tuple[FormField, ...] | None,
        new_identifier: IdentifierFactory,
    ) -> Acquisition: ...

    def cookies(self) -> Cookies: ...

    def is_usable(self) -> bool: ...


class ClientFactory(Protocol):
    def __call__(
        self, grant: Grant, cookies: Cookies
    ) -> AbstractAsyncContextManager[ChannelClient]: ...


@dataclass(frozen=True, slots=True)
class PreparedRequest:
    plan: RequestPlan
    form_fields: tuple[FormField, ...] | None = field(default=None, repr=False)
    page: PageKind | None = None


type ChannelMemo = dict[str, Any]
type RequestSource = PreparedRequest | Callable[[ChannelMemo], PreparedRequest]


@dataclass(slots=True)
class Sequence:
    """Requests that must share a channel. Binds to the one used first."""

    channel: str | None = None


@dataclass(frozen=True, slots=True)
class Exchange:
    acquisition: Acquisition
    assessment: Assessment
    ref: ExchangeRef


@dataclass(frozen=True, slots=True)
class SetupSession:
    """What setup code may use: requests on one channel, and that channel's memo."""

    memo: ChannelMemo = field(repr=False)
    capture: Callable[[PreparedRequest, IdentifierFactory], Any]


@dataclass(frozen=True, slots=True)
class ScreeningLimit:
    """How far one lease may go through unsuitable channels to find a suitable one."""

    channels: int
    # Time spent screening, not waiting. Checked between channels, so a slow last
    # request can overrun it.
    seconds: float

    def __post_init__(self) -> None:
        if self.channels < 1 or self.seconds <= 0:
            raise ValueError("Screening limits must be positive")


@dataclass(frozen=True, slots=True)
class SessionSetup:
    """Prepare each live client once, leaving `memo[memo_key]` behind.

    A run that raises `SetupRejected` or leaves no value means the channel is
    unsuitable, and it is replaced.
    Memo values stay in this process and never reach the store or evidence.
    """

    memo_key: str
    run: Callable[[SetupSession, IdentifierFactory], Any]
    # Skip a channel on which something other than a homepage already worked.
    skip_when_proven: bool = False
    # Without a limit, unsuitable channels count as ordinary replacements.
    screening: ScreeningLimit | None = None


@dataclass(slots=True)
class _OpenClient:
    client: ChannelClient
    close: anyio.Event
    closed: anyio.Event
    memo: ChannelMemo = field(default_factory=dict, repr=False)


@dataclass(slots=True)
class _Held:
    grant: Grant
    opened: _OpenClient
    network_path: tuple[str, ...]


@dataclass(slots=True, eq=False)
class _Pending:
    """Something this process is waiting for the shared state to allow."""

    ask: Ask
    deadline: float | None
    check_at: float = 0
    answer: Answer | Exception | None = None
    answered: anyio.Event = field(default_factory=anyio.Event)
    abandoned: bool = False

    def finish(self, answer: Answer | Exception) -> None:
        self.answer = answer
        self.answered.set()


@dataclass(slots=True)
class _Budget:
    deadline: float | None
    replacements: int


def decode_terminal(acquisition: Acquisition) -> tuple[dict[str, JsonValue], str]:
    hops = acquisition.record.get("hops")
    if not isinstance(hops, list) or not hops or not isinstance(hops[-1], dict):
        raise ValueError("Acquisition has no terminal response")
    response = hops[-1].get("response")
    if not isinstance(response, dict):
        raise ValueError("Terminal response is malformed")
    body = response.get("body")
    headers = response.get("headers")
    if not isinstance(body, dict) or not isinstance(headers, list):
        return response, ""
    artifact_id = body.get("artifact_id")
    acquired_body = next((b for b in acquisition.bodies if b.identifier == artifact_id), None)
    if acquired_body is None:
        return response, ""
    raw = decoded_stored_body(
        acquired_body.content,
        acquired_body.representation,
        stored_content_encodings(headers),
    )
    charset, _ = stored_response_charset(headers)
    try:
        text = raw.decode(charset)
    except (LookupError, UnicodeError):
        text = raw.decode("utf-8", errors="replace")
    return response, text


def _assess(profile: SiteProfile, page: PageKind, acquisition: Acquisition) -> Assessment:
    try:
        response, text = decode_terminal(acquisition)
        status, url = response.get("status_code"), response.get("url")
        return profile.assess(
            page,
            ResponseView(
                status_code=status if isinstance(status, int) else None,
                effective_url=url if isinstance(url, str) else "",
                text=text,
            ),
        )
    except Exception as error:
        # A judgement must never cost the caller a response it already paid for.
        _LOGGER.warning("Response assessment failed: %s", type(error).__name__)
        return Assessment(
            verdict=Verdict.UNDETERMINED,
            evidence=("assessment_failed",),
            assessor="session_pool",
        )


class SessionPool:
    """Use `SessionPool.open`. State is shared through the store; connections are local."""

    def __init__(
        self,
        *,
        store: SessionStore,
        clients: Mapping[str, ClientFactory],
        profiles: Mapping[str, SiteProfile],
        task_group: TaskGroup,
        maximum_idle_clients: int,
        maximum_replacements: int,
        lease_seconds: float,
        now: Callable[[], float],
    ):
        self._store = store
        self._client_factories = clients
        self._profiles = profiles
        self._task_group = task_group
        self._maximum_idle_clients = maximum_idle_clients
        self._maximum_replacements = maximum_replacements
        self._lease_seconds = lease_seconds
        self._now = now
        # Insertion order is least recently returned first.
        self._idle: dict[str, _OpenClient] = {}
        self._held: dict[str, _Held] = {}
        self._pending: list[_Pending] = []
        self._wake = anyio.Event()
        self._closed = False

    @classmethod
    @asynccontextmanager
    async def open(
        cls,
        path: Path | None,
        *,
        policy: PoolPolicy,
        sources: Mapping[str, ExitSource],
        clients: Mapping[str, ClientFactory],
        profiles: Mapping[str, SiteProfile] = SITE_PROFILES,
        maximum_leased: int = 64,
        maximum_idle_clients: int = 32,
        maximum_replacements: int = 3,
        lease_seconds: float = 60,
        now: Callable[[], float] = time,
    ) -> AsyncGenerator["SessionPool"]:
        """Open the shared pool at `path`, or a private in-memory pool for `None`."""

        store = await anyio.to_thread.run_sync(
            partial(
                SessionStore,
                path,
                now=now,
                policy=policy,
                sources=sources,
                holder=str(uuid4()),
                maximum_leased=maximum_leased,
                lease_seconds=lease_seconds,
            )
        )
        # Carried past the task groups, which would otherwise wrap it in a group.
        body_error: Exception | None = None
        try:
            async with anyio.create_task_group() as task_group:
                pool = cls(
                    store=store,
                    clients=clients,
                    profiles=profiles,
                    task_group=task_group,
                    maximum_idle_clients=maximum_idle_clients,
                    maximum_replacements=maximum_replacements,
                    lease_seconds=lease_seconds,
                    now=now,
                )
                async with anyio.create_task_group() as renewal:
                    renewal.start_soon(pool._renew_forever)
                    renewal.start_soon(pool._decide_forever)
                    try:
                        yield pool
                    except Exception as error:
                        body_error = error
                    finally:
                        pool._closed = True
                        renewal.cancel_scope.cancel()
                        for opened in pool._idle.values():
                            opened.close.set()
                        for held in pool._held.values():
                            held.opened.close.set()
        finally:
            store.close()
        if body_error is not None:
            raise body_error

    async def _renew_forever(self) -> None:
        while True:
            await anyio.sleep(self._lease_seconds / 4)
            try:
                current = await anyio.to_thread.run_sync(self._store.renew, tuple(self._held))
            except sqlite3.OperationalError as error:
                # Several renewals fit in one lease, so a busy file is survivable.
                _LOGGER.warning("Session lease renewal failed: %s", type(error).__name__)
                continue
            for channel in tuple(self._idle):
                if channel not in current:
                    self._idle.pop(channel).close.set()

    # Decisions. One task asks on behalf of every waiter in this process, so the cost of
    # waiting does not grow with the number of callers.

    async def _decide_forever(self) -> None:
        try:
            while True:
                self._wake = anyio.Event()
                now = self._now()
                due = [item for item in self._pending if item.check_at <= now]
                if due:
                    await self._decide(due)
                    continue
                if not self._pending:
                    await self._wake.wait()
                    continue
                with anyio.move_on_after(min(item.check_at for item in self._pending) - now):
                    await self._wake.wait()
        finally:
            for item in self._pending:
                item.finish(RuntimeError("The session pool is closed"))
            self._pending.clear()

    async def _decide(self, due: list[_Pending]) -> None:
        # Requests on sessions already lent finish work, so they come before new leases.
        due.sort(key=lambda item: item.ask.position if isinstance(item.ask, LeaseAsk) else (0, ""))
        try:
            answers = await anyio.to_thread.run_sync(
                self._store.decide, tuple(item.ask for item in due)
            )
        except Exception as error:
            for item in due:
                self._settle_pending(item, error)
            return
        now = self._now()
        for item, answer in zip(due, answers, strict=True):
            if item.abandoned:
                await self._undo(answer)
            elif isinstance(answer, (Wait, NotBefore)):
                until = answer.at if isinstance(answer, NotBefore) else answer.until
                if item.deadline is not None and (
                    now >= item.deadline or (until is not None and until > item.deadline)
                ):
                    if isinstance(item.ask, LeaseAsk):
                        await anyio.to_thread.run_sync(self._store.withdraw, item.ask.waiter)
                    self._settle_pending(item, SessionUnavailable(answer.reasons, retry_at=until))
                    continue
                # Another process may free something at any time, so a wait is a short
                # poll. A wait for this channel's own gap has nothing to poll for.
                poll = now + _POLL_SECONDS
                if isinstance(answer, NotBefore):
                    item.check_at = answer.at
                else:
                    item.check_at = poll if until is None else min(until, poll)
                if item.deadline is not None:
                    item.check_at = min(item.check_at, item.deadline)
            else:
                self._settle_pending(item, answer)

    def _settle_pending(self, item: _Pending, answer: Answer | Exception) -> None:
        if item in self._pending:
            self._pending.remove(item)
        item.finish(answer)

    async def _undo(self, answer: Answer) -> None:
        if isinstance(answer, Grant):
            await anyio.to_thread.run_sync(
                partial(self._store.release, answer.lease_token, cookies=answer.cookies)
            )
        elif isinstance(answer, Admitted):
            await anyio.to_thread.run_sync(self._store.abandon, answer.ref)

    def _freed(self) -> None:
        """Let waiters here use what this process just returned, without a poll's delay."""

        for item in self._pending:
            if not isinstance(item.ask, RequestAsk) or item.check_at <= self._now() + _POLL_SECONDS:
                item.check_at = 0
        self._wake.set()

    async def _ask(self, ask: Ask, deadline: float | None) -> Answer:
        if self._closed:
            raise RuntimeError("The session pool is closed")
        item = _Pending(ask, deadline)
        self._pending.append(item)
        self._wake.set()
        try:
            await item.answered.wait()
        except BaseException as error:
            item.abandoned = True
            async with shielded_cleanup("session_pool_wait", primary_error=error):
                if item in self._pending:
                    self._pending.remove(item)
                if item.answer is not None and not isinstance(item.answer, Exception):
                    await self._undo(item.answer)
                elif isinstance(ask, LeaseAsk):
                    await anyio.to_thread.run_sync(self._store.withdraw, ask.waiter)
            raise
        assert item.answer is not None
        if isinstance(item.answer, Exception):
            raise item.answer
        return item.answer

    # Clients. The task that enters a client's context must also leave it, and a
    # client outlives the lease that opened it, so each has an owner task here.

    async def _own_client(
        self, grant: Grant, cookies: Cookies, *, task_status: TaskStatus[_OpenClient]
    ) -> None:
        close, closed = anyio.Event(), anyio.Event()
        started = False
        try:
            async with self._client_factories[grant.transport](grant, cookies) as client:
                started = True
                task_status.started(_OpenClient(client, close, closed))
                # Cancellation reaches borrowers first, so their cookies can be saved
                # before the client closes. Closing the pool always sets this event.
                with anyio.CancelScope(shield=True):
                    await close.wait()
        except Exception as error:
            if not started:
                raise
            _LOGGER.warning("Closing a pooled client failed: %s", type(error).__name__)
        finally:
            closed.set()

    async def _connect(self, grant: Grant, initial_cookies: Cookies) -> _Held:
        path = self._store.sources[grant.exit.group].network_path
        existing = self._idle.pop(grant.channel, None)
        if existing is not None:
            if grant.connected_here and existing.client.is_usable():
                return _Held(grant, existing, path)
            existing.close.set()
        cookies = initial_cookies if grant.cookies is None else grant.cookies
        # A connection outlives the stage that opened it, and so do its resources.
        with detached_local_execution():
            opened = await self._task_group.start(self._own_client, grant, cookies)
        return _Held(grant, opened, path)

    async def _obtain(
        self,
        request: LeaseRequest,
        initial_cookies: Cookies,
        waiting_since: float,
        deadline: float | None,
    ) -> _Held:
        answer = await self._ask(LeaseAsk(str(uuid4()), request, waiting_since), deadline)
        if isinstance(answer, Refuse):
            raise SessionUnavailable(answer.reasons, permanent=True)
        assert isinstance(answer, Grant)
        grant = answer
        try:
            held = await self._connect(grant, initial_cookies)
        except BaseException as error:
            async with shielded_cleanup("session_pool_acquire", primary_error=error):
                await anyio.to_thread.run_sync(
                    partial(
                        self._store.release,
                        grant.lease_token,
                        cookies=grant.cookies,
                        retire_reason=(
                            "client_open_failed" if isinstance(error, Exception) else None
                        ),
                    )
                )
            raise
        self._held[grant.lease_token] = held
        return held

    async def _give_back(self, held: _Held, *, retire_reason: str | None) -> None:
        grant, opened = held.grant, held.opened
        kept = False
        try:
            cookies: Cookies | None = None
            if retire_reason is None:
                if opened.client.is_usable():
                    cookies = await anyio.to_thread.run_sync(opened.client.cookies)
                else:
                    retire_reason = "client_unusable"
            kept = await anyio.to_thread.run_sync(
                partial(
                    self._store.release,
                    grant.lease_token,
                    cookies=cookies,
                    retire_reason=retire_reason,
                )
            )
        finally:
            self._held.pop(grant.lease_token, None)
            self._freed()
            if kept:
                self._idle[grant.channel] = opened
                while len(self._idle) > self._maximum_idle_clients:
                    # Cookies are saved, so only the open connection is lost.
                    self._idle.pop(next(iter(self._idle))).close.set()
            else:
                opened.close.set()
                await opened.closed.wait()

    @asynccontextmanager
    async def lease(
        self,
        request: LeaseRequest,
        *,
        setup: SessionSetup | None = None,
        initial_cookies: Cookies = (),
        maximum_wait_seconds: float | None = None,
        waiting_since: float | None = None,
    ) -> AsyncGenerator["SessionLease"]:
        """Lend a working session, waiting as long as needed unless told otherwise.

        `initial_cookies` seed new channels only. Give them an identity of their own.
        `waiting_since` keeps a caller's place in line across separate attempts.
        """

        if request.site not in self._profiles:
            raise ValueError(f"No site profile exists for {request.site!r}")
        if request.transport not in self._client_factories:
            raise ValueError(f"No client factory exists for {request.transport!r}")
        if initial_cookies and request.identity == "anonymous":
            raise ValueError("Imported cookies require an identity other than 'anonymous'")
        lease = SessionLease(
            pool=self,
            request=replace(request, screened=setup is not None and setup.screening is not None),
            profile=self._profiles[request.site],
            setup=setup,
            initial_cookies=initial_cookies,
            maximum_wait_seconds=maximum_wait_seconds,
            started_at=self._now() if waiting_since is None else waiting_since,
        )
        body_error: BaseException | None = None
        try:
            await lease._ensure_channel(lease._new_budget())
            yield lease
        except BaseException as error:
            body_error = error
            raise
        finally:
            async with shielded_cleanup("session_pool_release", primary_error=body_error):
                await lease._finish()

    async def report(self, ref: ExchangeRef, assessment: Assessment) -> bool:
        """Correct a verdict at any time. Returns False when the exchange is forgotten."""

        kept = await anyio.to_thread.run_sync(self._store.assess, ref, assessment)
        self._freed()
        return kept

    def memo(self, channel: str) -> ChannelMemo | None:
        """A channel's private values, while its connection is open in this process."""

        opened = self._idle.get(channel) or next(
            (held.opened for held in self._held.values() if held.grant.channel == channel), None
        )
        return None if opened is None else opened.memo

    def reconfigure(
        self,
        *,
        policy: PoolPolicy,
        sources: Mapping[str, ExitSource],
        clients: Mapping[str, ClientFactory],
    ) -> None:
        """Use changed settings from the next decision on. Open connections are kept."""

        self._store.policy = policy
        self._store.sources = sources
        self._client_factories = clients

    async def summaries(self, channels: tuple[str, ...]) -> tuple[ChannelSummary, ...]:
        return await anyio.to_thread.run_sync(self._store.summaries, channels)


class SessionLease:
    """A caller's working session, on one channel at a time."""

    def __init__(
        self,
        *,
        pool: SessionPool,
        request: LeaseRequest,
        profile: SiteProfile,
        setup: SessionSetup | None,
        initial_cookies: Cookies,
        maximum_wait_seconds: float | None,
        started_at: float,
    ):
        self._pool = pool
        self._request = request
        self._profile = profile
        self._setup = setup
        self._initial_cookies = initial_cookies
        self._maximum_wait_seconds = maximum_wait_seconds
        self._started_at = started_at
        self._held: _Held | None = None
        self._avoid = request.avoid
        self._in_flight = False
        self._guard = anyio.ResourceGuard("using this session lease")
        self._channels: list[str] = []
        self._rejected: list[str] = []
        self._rejections: Counter[str] = Counter()
        self._screening_seconds = 0.0

    @property
    def channels(self) -> tuple[str, ...]:
        """Every channel used so far, oldest first."""

        return tuple(self._channels)

    @property
    def rejected_channels(self) -> tuple[str, ...]:
        """The channels that setup found unsuitable, oldest first."""

        return tuple(self._rejected)

    def _hunt(self) -> dict[str, JsonValue] | None:
        if not self._rejected:
            return None
        return {
            "exits_rejected": len(self._rejected),
            "reasons": dict(sorted(self._rejections.items())),
            "seconds": round(self._screening_seconds, 1),
        }

    def provenance(self) -> dict[str, JsonValue]:
        """How the current channel was chosen, for evidence. It holds no secrets."""

        held = self._held
        return {
            "policy": self._pool._store.policy.identifier,
            "channel": None if held is None else held.grant.channel,
            "exits": None if held is None else held.grant.exit.group,
            "selection": [] if held is None else list(held.grant.reasons),
            "hunt": self._hunt(),
        }

    def sequence(self) -> Sequence:
        return Sequence()

    async def report(self, ref: ExchangeRef, assessment: Assessment) -> bool:
        return await self._pool.report(ref, assessment)

    def _new_budget(self) -> _Budget:
        wait = self._maximum_wait_seconds
        return _Budget(
            deadline=None if wait is None else self._pool._now() + wait,
            replacements=self._pool._maximum_replacements,
        )

    async def _ensure_channel(self, budget: _Budget) -> _Held:
        if self._held is None:
            self._held = await self._pool._obtain(
                replace(self._request, avoid=self._avoid),
                self._initial_cookies,
                # A replacement keeps the lease's original place in line.
                self._started_at,
                budget.deadline,
            )
            self._channels.append(self._held.grant.channel)
        return self._held

    async def _leave(
        self, reasons: tuple[str, ...], budget: _Budget, *, retire_reason: str | None = None
    ) -> None:
        await self._drop_channel(retire_reason)
        if budget.replacements == 0:
            raise SessionUnavailable(("replacement_limit", *reasons))
        budget.replacements -= 1

    async def _drop_channel(self, retire_reason: str | None) -> None:
        held = self._held
        assert held is not None
        self._in_flight = False
        self._avoid |= {held.grant.channel, held.grant.exit.ref}
        async with shielded_cleanup("session_pool_replace", primary_error=None):
            self._held = None
            await self._pool._give_back(held, retire_reason=retire_reason)

    async def _reject(self, held: _Held, reason: str, budget: _Budget) -> None:
        setup = self._setup
        assert setup is not None
        self._rejected.append(held.grant.channel)
        self._rejections[reason] += 1
        limit = setup.screening
        if limit is None:
            await self._leave((reason,), budget, retire_reason=reason)
            return
        await self._drop_channel(reason)
        if len(self._rejected) >= limit.channels or self._screening_seconds >= limit.seconds:
            retry_at = await anyio.to_thread.run_sync(
                self._pool._store.hunt_failed, self._request.site
            )
            raise SessionUnavailable(
                ("screening_limit", reason), retry_at=retry_at, hunt=self._hunt()
            )

    async def _finish(self) -> None:
        held, self._held = self._held, None
        if held is None:
            return
        reason = None
        if self._in_flight:
            reason = "interrupted_in_flight"
        elif self._request.reuse is Reuse.FRESH:
            reason = "fresh_lease_ended"
        await self._pool._give_back(held, retire_reason=reason)

    def _needs_setup(self, held: _Held) -> bool:
        setup = self._setup
        return (
            setup is not None
            and setup.memo_key not in held.opened.memo
            and not (setup.skip_when_proven and held.grant.proven)
        )

    async def capture(
        self,
        request: RequestSource,
        new_identifier: IdentifierFactory,
        *,
        sequence: Sequence | None = None,
        before_send: Callable[[], Awaitable[None]] | None = None,
    ) -> Exchange:
        """Send one request once. A refusal is returned; only transport failure raises.

        `before_send` runs when nothing but sending remains. If it raises, nothing is sent.
        It does not run for the requests that prepare a channel.
        """

        with self._guard:
            budget = self._new_budget()
            while True:
                held = await self._ensure_channel(budget)
                if sequence is not None and sequence.channel not in (None, held.grant.channel):
                    raise SequenceInterrupted
                if self._needs_setup(held):
                    await self._run_setup(held, budget, new_identifier)
                    continue
                exchange = await self._try_send(
                    held, request, new_identifier, budget, sequence, before_send
                )
                if exchange is not None:
                    return exchange

    async def _run_setup(
        self, held: _Held, budget: _Budget, new_identifier: IdentifierFactory
    ) -> None:
        setup = self._setup
        assert setup is not None

        async def capture(request: PreparedRequest, new_id: IdentifierFactory) -> Exchange:
            if self._held is not held:
                raise SequenceInterrupted
            exchange = await self._try_send(held, request, new_id, budget, None)
            if exchange is None:
                raise SequenceInterrupted
            return exchange

        started = self._pool._now()
        reason = "setup_incomplete"
        try:
            await setup.run(SetupSession(held.opened.memo, capture), new_identifier)
        except SequenceInterrupted:
            if self._held is held:
                raise
            return
        except SetupRejected as error:
            held.opened.memo.pop(setup.memo_key, None)
            reason = error.reason
        finally:
            self._screening_seconds += self._pool._now() - started
        if self._held is held and setup.memo_key not in held.opened.memo:
            await self._reject(held, reason, budget)

    async def _try_send(
        self,
        held: _Held,
        request: RequestSource,
        new_identifier: IdentifierFactory,
        budget: _Budget,
        sequence: Sequence | None,
        before_send: Callable[[], Awaitable[None]] | None = None,
    ) -> Exchange | None:
        """Send on this channel, or leave it and return None."""

        pool, grant = self._pool, held.grant
        prepared = request if isinstance(request, PreparedRequest) else request(held.opened.memo)
        page = prepared.page or self._profile.page_kind(prepared.plan.url)
        if not held.opened.client.is_usable():
            await self._leave(("client_unusable",), budget, retire_reason="client_unusable")
            return None
        answer = await pool._ask(
            RequestAsk(
                grant.lease_token,
                page,
                in_sequence=sequence is not None and sequence.channel is not None,
            ),
            budget.deadline,
        )
        if isinstance(answer, (Replace, LostLease)):
            reasons = answer.reasons if isinstance(answer, Replace) else ("lease_lost",)
            await self._leave(reasons, budget)
            return None
        assert isinstance(answer, Admitted)
        if before_send is not None:
            try:
                await before_send()
            except BaseException as error:
                async with shielded_cleanup("session_pool_abandon", primary_error=error):
                    await anyio.to_thread.run_sync(pool._store.abandon, answer.ref)
                raise
        if sequence is not None:
            sequence.channel = grant.channel
        plan = prepared.plan.model_copy(update={"routing": held.network_path})
        self._in_flight = True
        try:
            acquisition = await held.opened.client.send(plan, prepared.form_fields, new_identifier)
        except AcquisitionFailure as error:
            provider = error.result.get("network_provider_result")
            refused = (
                isinstance(provider, dict) and provider.get("category") == "proxy_quota_exhausted"
            )
            await pool.report(
                answer.ref,
                Assessment(
                    verdict=Verdict.PROVIDER_REFUSED if refused else Verdict.TRANSPORT_FAILED,
                    evidence=("proxy_quota_exhausted",) if refused else (),
                    assessor="session_pool",
                ),
            )
            self._in_flight = False
            raise
        self._in_flight = False
        assessment = await anyio.to_thread.run_sync(_assess, self._profile, page, acquisition)
        await pool.report(answer.ref, assessment)
        return Exchange(acquisition, assessment, answer.ref)
