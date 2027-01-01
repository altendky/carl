"""Pure values and decisions for pooled network sessions.

The pool in `carl.io.session_pool` holds state and performs effects. A policy only
turns requests and recorded facts into decisions, so it can change without touching
callers. Times are wall-clock seconds supplied by the pool, since processes share them.
"""

from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from enum import Enum
from types import MappingProxyType
from typing import Protocol

from carl.core.site_profiles import REFUSED_VERDICTS, PageKind, Verdict


class Reuse(Enum):
    PREFER = "prefer"  # a suitable open channel, otherwise open one
    FRESH = "fresh"  # a new channel, closed when the lease ends


class LeasePriority(Enum):
    INTERACTIVE = "interactive"
    BACKGROUND = "background"


@dataclass(frozen=True, slots=True)
class LeaseRequest:
    site: str
    page: PageKind
    # Acceptable exit groups in order of preference. No other group is ever used.
    exits: tuple[str, ...]
    transport: str
    # Sessions are limited separately for each kind of work at a site.
    work: str = "pages"
    # Which cookie collection this work belongs to. Collections are never mixed.
    identity: str = "anonymous"
    priority: LeasePriority = LeasePriority.INTERACTIVE
    reuse: Reuse = Reuse.PREFER
    affinity: tuple[str, ...] = ()
    avoid: frozenset[str] = frozenset()
    # Use this channel when it is idle, whatever other channels offer.
    prefer: str | None = None
    # A new channel must pass the caller's screening, so finding one is a hunt.
    screened: bool = False
    minimum_remaining_seconds: float = 0

    def __post_init__(self) -> None:
        if not self.exits:
            raise ValueError("A lease request requires at least one exit group")

    @property
    def scope(self) -> tuple[str, str]:
        return self.site, self.work


@dataclass(frozen=True, slots=True)
class ExchangeRef:
    channel: str
    ordinal: int


@dataclass(frozen=True, slots=True)
class Observation:
    ref: ExchangeRef
    site: str
    page: PageKind
    verdict: Verdict
    started_at: float
    group: str
    exit: str


@dataclass(frozen=True, slots=True)
class Usage:
    opened_at: float
    requests_started: int = 0
    last_started_at: float | None = None
    last_typical_at: float | None = None
    # Counts are keyed by page kind and verdict.
    verdicts: Mapping[tuple[PageKind, Verdict], int] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class ChannelView:
    ref: str
    site: str
    transport: str
    identity: str
    group: str
    exit: str
    # The kind of work that borrowed it most recently.
    work: str
    leased: bool
    # Opened for a caller that screens its channels.
    screened: bool
    retired: bool
    expires_at: float | None
    idle_since: float | None
    affinities: frozenset[str]
    # This process last used the channel, so its original connection may still be open.
    connected_here: bool
    recent: tuple[Observation, ...]
    in_flight: bool
    # Its next request must wait until then.
    not_before: float
    # That wait is a rest after sustained use, not the gap between two requests.
    resting: bool
    usage: Usage

    @property
    def scope(self) -> tuple[str, str]:
        return self.site, self.work

    @property
    def proven(self) -> bool:
        """Something other than a homepage has worked."""

        return any(
            verdict is Verdict.TYPICAL and page is not PageKind.HOME and count > 0
            for (page, verdict), count in self.usage.verdicts.items()
        )


@dataclass(frozen=True, slots=True)
class ExitView:
    ref: str
    group: str
    users: int
    capacity: int | None
    not_before: float


@dataclass(frozen=True, slots=True)
class GroupView:
    """One flat pool of exits, with its own provider credentials and limits."""

    name: str
    can_open: bool


@dataclass(frozen=True, slots=True)
class Allowance:
    """How many sessions a site currently tolerates for one kind of work."""

    sessions: int
    good_run: int = 0
    lowered_at: float | None = None


@dataclass(frozen=True, slots=True)
class PoolView:
    now: float
    random_sample: float
    channels: tuple[ChannelView, ...]
    exits: tuple[ExitView, ...]
    groups: tuple[GroupView, ...]
    # Scopes are ("group", name), ("exit_site", exit, site) or ("hunt", site).
    cooling: Mapping[tuple[str, ...], float]
    # Keyed by site and kind of work. Absent until the limit first moves.
    allowances: Mapping[tuple[str, str], Allowance]

    def leased(self, scope: tuple[str, str]) -> int:
        return sum(channel.leased and channel.scope == scope for channel in self.channels)

    def is_cooling(self, *scope: str) -> bool:
        return self.cooling.get(scope, self.now) > self.now


@dataclass(frozen=True, slots=True)
class UseChannel:
    channel: str
    reasons: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class OpenChannel:
    group: str
    reasons: tuple[str, ...]
    exit: str | None = None  # None opens a new exit


@dataclass(frozen=True, slots=True)
class Wait:
    reasons: tuple[str, ...]
    until: float | None = None


@dataclass(frozen=True, slots=True)
class Refuse:
    reasons: tuple[str, ...]


type Selection = UseChannel | OpenChannel | Wait | Refuse


@dataclass(frozen=True, slots=True)
class RequestIntent:
    channel: ChannelView
    page: PageKind
    in_sequence: bool


@dataclass(frozen=True, slots=True)
class Proceed:
    # When the channel and its exit may each send again.
    channel_not_before: float = 0
    resting: bool = False
    exit_not_before: float = 0


@dataclass(frozen=True, slots=True)
class NotBefore:
    at: float
    reasons: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class Replace:
    reasons: tuple[str, ...]


type Admission = Proceed | NotBefore | Wait | Replace


@dataclass(frozen=True, slots=True)
class ExchangeAssessed:
    observation: Observation


@dataclass(frozen=True, slots=True)
class Tick:
    pass


@dataclass(frozen=True, slots=True)
class HuntFailed:
    """One lease tried as many new exits as it was allowed, and none was suitable."""

    site: str


type PoolEvent = ExchangeAssessed | HuntFailed | Tick


@dataclass(frozen=True, slots=True)
class RetireChannel:
    channel: str
    reason: str


@dataclass(frozen=True, slots=True)
class Cool:
    scope: tuple[str, ...]
    until: float


@dataclass(frozen=True, slots=True)
class SetAllowance:
    scope: tuple[str, str]
    allowance: Allowance


type Directive = RetireChannel | Cool | SetAllowance


class PoolPolicy(Protocol):
    @property
    def identifier(self) -> str: ...

    # None means the policy does not limit sessions for this work.
    def session_limit(self, scope: tuple[str, str], view: PoolView) -> int | None: ...

    def select(self, request: LeaseRequest, view: PoolView) -> Selection: ...

    def admit(self, intent: RequestIntent, view: PoolView) -> Admission: ...

    def settle(self, event: PoolEvent, view: PoolView) -> tuple[Directive, ...]: ...


type SecondsRange = tuple[float, float]


@dataclass(frozen=True, slots=True)
class WorkLimit:
    """How hard one kind of work may press one site."""

    site: str
    work: str
    # Sessions in use at once. The number moves between these as the site responds.
    start: int
    maximum: int
    # Random time between request starts on one session. Homepages are exempt.
    gap_seconds: SecondsRange = (0, 0)
    # A session rests after this many requests. Zero means it never does.
    rest_after: int = 0
    rest_seconds: SecondsRange = (60, 120)
    # Consecutive refusals tolerated before leaving a session. None uses the policy's.
    refusals_before_replacing: int | None = None

    def __post_init__(self) -> None:
        if not 1 <= self.start <= self.maximum:
            raise ValueError("A session limit must start between one and its maximum")
        if self.rest_after < 0 or any(
            not 0 <= low <= high for low, high in (self.gap_seconds, self.rest_seconds)
        ):
            raise ValueError("Session gaps and rests must be ordered and not negative")
        if self.refusals_before_replacing is not None and self.refusals_before_replacing < 1:
            raise ValueError("At least one refusal is needed before replacing a channel")

    @property
    def scope(self) -> tuple[str, str]:
        return self.site, self.work


DEFAULT_WORK_LIMITS = (
    WorkLimit(
        "ebay",
        "pages",
        start=2,
        maximum=12,
        gap_seconds=(2, 5),
        rest_after=20,
        # A session eBay blocks at first often works on the second or third try.
        refusals_before_replacing=3,
    ),
    WorkLimit("facebook", "searches", start=10, maximum=10, gap_seconds=(2, 5), rest_after=20),
)
# Requests in flight at once through one provider group.
DEFAULT_GROUP_REQUESTS: Mapping[str, int] = MappingProxyType(
    {"decodo_mobile": 10, "decodo_datacenter": 30}
)
# Waiting out a gap this short is cheaper than finding another exit.
_WORTH_WAITING_SECONDS = 10


def _pick(bounds: SecondsRange, sample: float) -> float:
    return bounds[0] + (bounds[1] - bounds[0]) * sample


@dataclass(frozen=True, slots=True)
class DefaultPoolPolicy:
    """Keep what works, leave what refuses, and stay within what each site tolerates."""

    limits: tuple[WorkLimit, ...] = DEFAULT_WORK_LIMITS
    # Requests in flight across every process sharing the pool. Protects this computer.
    maximum_requests: int = 15
    group_requests: Mapping[str, int] = field(default_factory=lambda: DEFAULT_GROUP_REQUESTS)
    # Leases looking for a suitable new exit at one site.
    maximum_hunts: int = 4
    hunt_pause_seconds: float = 300
    # Consecutive refusals of one page kind tolerated before leaving a channel, unless
    # the kind of work has its own number.
    refusals_before_replacing: int = 1
    # An exit's own expiry usually ends a channel first.
    idle_seconds: float = 3600
    provider_cooling_seconds: float = 60
    refused_exit_cooling_seconds: float = 600
    # Applies only when several sessions share an exit.
    exit_gap_seconds: SecondsRange = (1, 2)
    good_pages_before_raising: int = 20
    # One bad moment often blocks several sessions, and should count once.
    lowering_interval_seconds: float = 60
    identifier: str = "default_pool_policy_3"

    def __post_init__(self) -> None:
        if self.idle_seconds <= 0 or self.provider_cooling_seconds < 0:
            raise ValueError("Pool policy durations are invalid")
        if self.refusals_before_replacing < 1:
            raise ValueError("At least one refusal is needed before replacing a channel")
        if min(self.maximum_requests, self.maximum_hunts, *self.group_requests.values()) < 1:
            raise ValueError("Pool request and hunt limits must be positive")
        if len({limit.scope for limit in self.limits}) != len(self.limits):
            raise ValueError("Each kind of work at a site has one session limit")

    def _limit(self, scope: tuple[str, str]) -> WorkLimit | None:
        return next((limit for limit in self.limits if limit.scope == scope), None)

    def _allowance(self, limit: WorkLimit, view: PoolView) -> Allowance:
        # A stored value can predate a configuration change.
        stored = view.allowances.get(limit.scope, Allowance(limit.start))
        return replace(stored, sessions=min(stored.sessions, limit.maximum))

    def session_limit(self, scope: tuple[str, str], view: PoolView) -> int | None:
        limit = self._limit(scope)
        return None if limit is None else self._allowance(limit, view).sessions

    def _refused(self, channel: ChannelView, page: PageKind) -> bool:
        limit = self._limit(channel.scope)
        tolerated = self.refusals_before_replacing
        if limit is not None and limit.refusals_before_replacing is not None:
            tolerated = limit.refusals_before_replacing
        latest = [item for item in channel.recent if item.page is page][-tolerated:]
        return len(latest) == tolerated and all(item.verdict in REFUSED_VERDICTS for item in latest)

    @staticmethod
    def _struggling(channel: ChannelView, page: PageKind) -> bool:
        latest = next((item for item in reversed(channel.recent) if item.page is page), None)
        return latest is not None and latest.verdict in REFUSED_VERDICTS

    @staticmethod
    def _expired(channel: ChannelView, view: PoolView, remaining: float = 0) -> bool:
        return channel.expires_at is not None and channel.expires_at - view.now <= remaining

    def select(self, request: LeaseRequest, view: PoolView) -> Selection:
        if request.reuse is Reuse.PREFER:
            idle = [
                channel
                for channel in view.channels
                if not channel.leased
                and not channel.retired
                and channel.site == request.site
                and channel.transport == request.transport
                and channel.identity == request.identity
                and channel.group in request.exits
                and not {channel.ref, channel.exit} & request.avoid
                and not view.is_cooling("exit_site", channel.exit, request.site)
                and channel.not_before - view.now <= _WORTH_WAITING_SECONDS
                and not self._expired(channel, view, request.minimum_remaining_seconds)
                and not self._refused(channel, request.page)
            ]
            if idle:
                wanted = set(request.affinity)

                def rank(channel: ChannelView) -> tuple[bool, bool, int, bool, float, bool, float]:
                    proven = channel.usage.verdicts.get((request.page, Verdict.TYPICAL), 0) > 0
                    rested = channel.usage.last_started_at
                    return (
                        channel.ref != request.prefer,
                        self._struggling(channel, request.page),
                        -len(channel.affinities & wanted),
                        not proven,
                        max(0.0, channel.not_before - view.now),
                        not channel.connected_here,
                        view.now if rested is None else rested,
                    )

                return UseChannel(min(idle, key=rank).ref, ("reuse_open_channel",))
        openable = {item.name for item in view.groups if item.can_open}
        if not {item.name for item in view.groups} & set(request.exits):
            return Refuse(("no_permitted_exit_group",))
        if request.screened:
            if view.is_cooling("hunt", request.site):
                return Wait(("hunt_paused",), view.cooling["hunt", request.site])
            hunting = sum(
                channel.leased
                and channel.screened
                and channel.site == request.site
                and not channel.proven
                for channel in view.channels
            )
            if hunting >= self.maximum_hunts:
                return Wait(("hunt_limit",))
        cooled: list[float] = []
        for group in request.exits:
            if view.is_cooling("group", group):
                cooled.append(view.cooling["group", group])
                continue
            for item in view.exits:
                if (
                    item.group == group
                    and item.ref not in request.avoid
                    and (item.capacity is None or item.users < item.capacity)
                    and not view.is_cooling("exit_site", item.ref, request.site)
                ):
                    return OpenChannel(group, ("share_open_exit",), exit=item.ref)
            if group in openable:
                return OpenChannel(group, ("open_new_exit",))
        if cooled:
            return Wait(("group_cooling",), min(cooled))
        return Wait(("no_exit_available",))

    def admit(self, intent: RequestIntent, view: PoolView) -> Admission:
        channel = intent.channel
        if channel.retired:
            return Replace(("channel_retired",))
        if self._expired(channel, view):
            return Replace(("exit_expired",))
        # Setup judges homepages itself, and may visit one again.
        if intent.page is not PageKind.HOME and self._refused(channel, intent.page):
            return Replace(("page_refused",))
        if channel.not_before > view.now:
            # A sequence must stay here, so only independent requests go elsewhere.
            if channel.resting and not intent.in_sequence:
                return Replace(("session_resting",))
            return NotBefore(channel.not_before, ("session_gap",))
        exit_view = next((item for item in view.exits if item.ref == channel.exit), None)
        shared = exit_view is not None and exit_view.users > 1
        if exit_view is not None and shared and exit_view.not_before > view.now:
            return NotBefore(exit_view.not_before, ("exit_gap",))
        active = [item.group for item in view.channels if item.in_flight]
        if len(active) >= self.maximum_requests:
            return Wait(("request_limit",))
        allowed = self.group_requests.get(channel.group)
        if allowed is not None and active.count(channel.group) >= allowed:
            return Wait(("group_request_limit",))
        exit_not_before = view.now + _pick(self.exit_gap_seconds, view.random_sample)
        limit = self._limit(channel.scope)
        if limit is None or intent.page is PageKind.HOME:
            return Proceed(exit_not_before=exit_not_before)
        resting = (
            limit.rest_after > 0 and (channel.usage.requests_started + 1) % limit.rest_after == 0
        )
        pause = limit.rest_seconds if resting else limit.gap_seconds
        return Proceed(view.now + _pick(pause, view.random_sample), resting, exit_not_before)

    def _adapt(
        self, seen: Observation, channel: ChannelView, view: PoolView
    ) -> tuple[Directive, ...]:
        limit = self._limit(channel.scope)
        if limit is None or limit.start == limit.maximum or seen.page is PageKind.HOME:
            return ()
        current = self._allowance(limit, view)
        if seen.verdict is Verdict.TYPICAL:
            # Pages fetched below the limit say nothing about raising it.
            if current.sessions >= limit.maximum or view.leased(limit.scope) < current.sessions:
                return ()
            run = current.good_run + 1
            raised = run >= self.good_pages_before_raising
            changed = replace(
                current,
                sessions=current.sessions + raised,
                good_run=0 if raised else run,
            )
        elif seen.verdict in REFUSED_VERDICTS and channel.proven:
            # A refusal while hunting is a bad exit. One after success is pressure.
            recently = (
                current.lowered_at is not None
                and view.now - current.lowered_at < self.lowering_interval_seconds
            )
            changed = (
                replace(current, good_run=0)
                if recently
                else Allowance(max(1, current.sessions // 2), lowered_at=view.now)
            )
        else:
            return ()
        return (SetAllowance(limit.scope, changed),)

    def settle(self, event: PoolEvent, view: PoolView) -> tuple[Directive, ...]:
        if isinstance(event, Tick):
            return tuple(
                RetireChannel(channel.ref, "expired" if self._expired(channel, view) else "idle")
                for channel in view.channels
                if not channel.leased
                and not channel.retired
                and (
                    self._expired(channel, view)
                    or (
                        channel.idle_since is not None
                        and view.now - channel.idle_since >= self.idle_seconds
                    )
                )
            )
        if isinstance(event, HuntFailed):
            return (Cool(("hunt", event.site), view.now + self.hunt_pause_seconds),)
        seen = event.observation
        if seen.verdict is Verdict.PROVIDER_REFUSED:
            return (
                RetireChannel(seen.ref.channel, "provider_refused"),
                Cool(("group", seen.group), view.now + self.provider_cooling_seconds),
            )
        if seen.verdict is Verdict.TRANSPORT_FAILED:
            return (RetireChannel(seen.ref.channel, "transport_failed"),)
        channel = next((item for item in view.channels if item.ref == seen.ref.channel), None)
        if channel is None:
            return ()
        directives = self._adapt(seen, channel, view)
        # Homepages can be refused where searches work, so a refused homepage alone
        # does not condemn the channel.
        if (
            seen.verdict in REFUSED_VERDICTS
            and seen.page is not PageKind.HOME
            and self._refused(channel, seen.page)
        ):
            directives += (
                RetireChannel(channel.ref, f"{seen.page.value}_{seen.verdict.value}"),
                Cool(
                    ("exit_site", seen.exit, seen.site),
                    view.now + self.refused_exit_cooling_seconds,
                ),
            )
        return directives
