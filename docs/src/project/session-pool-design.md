# Network session pool design

## Status

Delivery steps 1 to 4 are implemented. `carl direct-search` and the workers' eBay searches
and item pages use the pool. The rest is proposed. Policies, thresholds and detection rules are deliberately simple and
expected to change.

| Part | Code |
| --- | --- |
| Values and first policy | `carl.core.session_pool` |
| Site URL forms and response checks | `carl.core.site_profiles` |
| Leases, sequences, setup, replacement | `carl.io.session_pool` |
| Shared SQLite state | `carl.io.session_store` |
| Decodo exits, wreq and HTTPX clients | `carl.io.decodo_pool` |
| Homepage screening of new exits | `carl.io.session_screening` |
| eBay stages | `carl.ebay_session_stages` |

The code differs from the interfaces below in these ways:

- **State is shared between processes through SQLite.** See [Shared state](#shared-state).
  An in-memory pool with the same behavior serves tests and one-off scripts.
- **Callers name exit groups, not routes.** `LeaseRequest.exits` lists groups such as
  `decodo_mobile` and `decodo_datacenter` in order of preference. `work` names the kind of
  work that a limit applies to, and `prefer` asks for one session again.
- **Limits are on by default.** See [Limits](#limits).
- **A cookie collection is a label on the request.** `LeaseRequest.identity` keeps
  imported cookies apart from anonymous sessions. Cookies stay with their exit, so
  there is no separate `IdentitySource` or `IdentityStore` yet.
- **A replacement keeps its place in line** by its lease's original start time. It does
  not hold the old channel's slot, so it can wait when the pool is full.
- **Setup can screen exits.** `SetupRejected` replaces a channel that is not worth
  using. `SessionSetup.screening` gives that search its own limit, separate from
  replacements and from the caller's attempts. eBay work uses it to leave an
  exit refused twice on the homepage without searching there, for up to 60 exits or
  about two minutes.
- **Profiles read the whole decoded body,** not a bounded prefix.
- **Not implemented:** `REQUIRE`, `fairness_group`, `as_acquirer`, the `fetch` helper,
  JSON bodies, exit and site health checks, idle memory limits, and image and API page
  kinds. Idle connections are limited by count instead.

Behavior was tested with scripted clients, separate processes, and the real wreq and
HTTPX clients through a local proxy. On 2026-12-28 anonymous live eBay searches gave:

- Five consecutive commands reused one exit and all succeeded.
- Later the same day, 1 of 29 new sessions could search. The other 28 were refused on both
  the homepage and the search. This is why eBay exits are screened on the homepage.
- With screening added, three consecutive commands succeeded. The first rejected one exit
  and used the second, and the others reused it. A long hunt has not been seen live.
- A homepage-only comparison opened 40 new exits in alternating groups. 5 of 20 passed one
  at a time, and 5 of 20 passed four at a time. Opening exits together did not visibly
  matter, so the 1-in-29 result more likely reflects pass rates changing over time.

The first worker run, on 2026-12-29, visited each homepage once. eBay refused about 290
exits in a row and no search was sent. A comparison refused 20 exits with Decodo's address
lock and 20 without it. Earlier evidence explained the pattern: of 215 searches whose first
homepage visit was refused, 214 were accepted on a second visit in the same session, and 82
went on to load the first results page. Of those 82, 45 needed more than one try at that
page. Screening now visits twice, and a blocked eBay page gets three tries in one session.
This has not yet been confirmed live.

Distinct sessions may have shared IP addresses, which were not recorded. [Use cases](#use-cases) describes the earlier prototype, not these tests.

## Problem

Carl opens a provider connection wherever one is needed, uses it for one
acquisition or one work item, and discards it. Each caller chooses a transport,
wires credentials, seeds cookies, and decides what a bad response means.

We want one manager that:

- gives a caller a simple object for making requests;
- holds collections of cookies, and proxy or VPN exits, and pairs them;
- keeps useful pairs together without locking them together permanently;
- recognizes ordinary challenges and failures without help from the caller;
- applies holdoffs and replaces failing connections without the caller managing either;
- lets a caller correct that judgement when it knows more.

Goals for the interfaces, in order: selection and health rules can change without
touching callers; providers and transports can be added without touching policy;
today's behavior can be reproduced exactly during migration.

Not goals: solving challenges, resending requests, or sharing live connections between
processes. Pacing is supported by the interfaces but off by default.

## Concepts

| Term | Meaning | Lifetime |
| --- | --- | --- |
| **Site** | A marketplace with its own cookies, URL forms and responses | Static |
| **Identity** | Cookies for one site, plus where they came from | Can outlive any connection |
| **Exit** | One network egress: a Decodo sticky token, a static port, a VPN tunnel | Until expiry or closure |
| **Channel** | One live client joining one identity to one exit | Until retired |
| **Lease** | One caller's working session, backed by one channel at a time | One `async with` block |
| **Sequence** | Requests in a lease that must share one channel | Until restarted or the lease ends |
| **Exchange** | One request, its response, and an assessment | Recorded fact |
| **Assessment** | What a response means for session health | Can be corrected later |

```mermaid
erDiagram
    SITE ||--o{ IDENTITY : "scopes"
    ROUTE ||--o{ EXIT : "opens"
    IDENTITY ||--o{ CHANNEL : "used by, one at a time"
    EXIT ||--o{ CHANNEL : "carries, up to capacity"
    CHANNEL }|--o{ LEASE : "backs, one at a time"
    LEASE ||--o{ EXCHANGE : "makes"
    EXCHANGE ||--|{ ASSESSMENT : "judged by"
```

A lease is a working session for a site, not a promise of one connection. The pool
may change the channel behind it between requests. A channel itself never changes:
its identity, exit and client stay together for its whole life.

The channel is the pooled object. Pooling only a token and cookies is not enough:
the [search session reference](search-session-reference.md) records the same token
and exit IP giving different outcomes on separate client connections.

Stickiness is therefore not a lock. It is what remains when policy keeps choosing
the same channel, or reopens the same identity on the same exit.

## Architecture

```mermaid
flowchart TB
    subgraph callers["Callers"]
        cli["direct-search CLI"]
        stages["Marketplace HTTP stages"]
        images["Image downloads"]
    end

    subgraph core["carl.core: pure decisions"]
        policy["PoolPolicy<br/>select, settle"]
        profiles["SiteProfile<br/>page kinds, assessment"]
        values["Requests, views,<br/>observations, directives"]
    end

    subgraph io["carl.io: effects"]
        pool["SessionPool<br/>state, reservations, owner tasks"]
        exits["ExitSource<br/>Decodo, Proton, Mullvad, direct"]
        transports["TransportFactory<br/>wreq, HTTPX"]
        identities["IdentitySource<br/>empty, imported, browser"]
        store["IdentityStore<br/>memory first"]
    end

    cli --> pool
    stages --> pool
    images --> pool
    pool --> policy
    pool --> profiles
    policy --> values
    profiles --> values
    pool --> exits
    pool --> transports
    pool --> identities
    pool --> store
```

The central split is that **policy decides and the pool acts**. `PoolPolicy` is a
pure function from facts to a decision. It cannot open anything, sleep, read a
clock, or generate randomness. The pool supplies the time and a random sample.
This matches the existing `carl.core` boundary and makes policy tests plain
value comparisons.

The second split is that **the pool stores facts and policy derives judgement**.
There is no stored health score. The pool keeps bounded, recent observations;
each policy decides what they add up to. Changing the scoring rule needs no state
migration and can be replayed over recorded observations.

## Caller interface

```python
class Reuse(JsonStringEnumeration):
    PREFER = "prefer"  # a suitable open channel, otherwise open one
    FRESH = "fresh"  # new identity and channel, closed on release
    REQUIRE = "require"  # exactly this channel, never replaced


class LeaseRequest(StrictModel):
    site: str
    page: PageKind
    routes: tuple[NetworkPath, ...]  # permitted, in preference order
    transport: TransportRequirement  # named stack and body kinds needed
    priority: LeasePriority  # interactive or background
    fairness_group: tuple[str, ...] = ()  # such as workspace, then root request
    reuse: Reuse = Reuse.PREFER
    affinity: tuple[AffinityKey, ...] = ()  # hints, strongest first
    identity: IdentityRef | None = None
    channel: ChannelRef | None = None  # with REQUIRE
    avoid: frozenset[ChannelRef | ExitRef] = frozenset()
    minimum_remaining_seconds: float = 0


class SessionPool(Protocol):
    def lease(
        self,
        request: LeaseRequest,
        *,
        setup: SessionSetup | None = None,
        maximum_wait_seconds: float | None = None,  # None waits as long as needed
    ) -> AbstractAsyncContextManager[SessionLease]: ...

    def report(self, exchange: ExchangeRef, assessment: Assessment) -> None: ...
    def view(self) -> PoolView: ...


class PreparedRequest(StrictModel):
    plan: RequestPlan
    body: FormBody | JsonBody | None = None
    page: PageKind | None = None  # defaults to the leased page kind


type RequestSource = PreparedRequest | Callable[[ChannelMemo], PreparedRequest]


class SessionLease(Protocol):
    async def capture(
        self,
        request: RequestSource,
        new_identifier: IdentifierFactory,
        *,
        sequence: Sequence | None = None,
    ) -> Exchange: ...

    def sequence(self) -> Sequence: ...
    def report(self, exchange: ExchangeRef, assessment: Assessment) -> None: ...
    def as_acquirer(self) -> HttpFormCaptureAcquirer: ...
    def observation(self) -> dict[str, JsonValue]: ...
    def is_closed(self) -> bool: ...


class SessionSetup(Protocol):
    memo_key: MemoKey  # present once a channel is set up

    async def __call__(self, session: SetupSession) -> None: ...


@dataclass(frozen=True, slots=True)
class Exchange:
    acquisition: Acquisition
    assessment: Assessment
    ref: ExchangeRef  # names the channel actually used
```

The common case has no holdoffs, exits or replacement in it:

```python
async with pool.lease(request) as session:
    for search in searches:
        exchange = await session.capture(search, new_identifier)
        if exchange.assessment.verdict is Verdict.TYPICAL:
            results = extract(exchange.acquisition)
```

If the first search is challenged, the second may quietly run on another channel.

Points that are easy to miss:

- **Waiting is the pool's business.** `lease` and `capture` take as long as holdoffs
  and capacity require. `maximum_wait_seconds` applies separately to opening the lease
  and to each capture. Beyond it, `SessionUnavailable` gives reasons, a retry time if
  known, and whether the refusal is permanent. Nothing was sent, so it is not a failure
  and consumes no retry.
- **Challenges are returned, not raised.** They are complete responses and valid
  evidence. `AcquisitionFailure` is still raised for transport failure, with its
  existing result payload. The lease remains usable after either one.
- **Reuse is the default.** `FRESH` keeps a connection one-shot, as most are today, for work
  that needs isolation or where reuse proves worse.
- **`avoid` carries advice from outside the lease,** such as an exit that failed an
  earlier attempt at the same work.
- **The pool stamps the route onto the plan.** `RequestPlan.routing` must match the
  exit, and the caller cannot know which exit will be used.
- **`as_acquirer()` is a migration adapter** for code that expects the existing
  acquirer protocols and a bare `Acquisition`.
- **Hold one lease at a time per task.** Holding one while waiting for another can
  deadlock when the pool is full.

### Replacing a channel

Before each request, policy may keep the current channel, delay, or replace it.

```mermaid
flowchart TD
    capture["capture(request)"] --> admit{"Policy admits?"}
    admit -->|"not yet"| wait["Wait, within the caller's limit"]
    wait --> admit
    admit -->|replace| swap["Retire old channel,<br/>select another"]
    swap --> admit
    admit -->|proceed| seq{"In a sequence begun<br/>on another channel?"}
    seq -->|yes| interrupted["Raise SequenceInterrupted,<br/>nothing sent"]
    seq -->|no| ready{"Setup needed and<br/>not done here?"}
    ready -->|yes| setup["Run setup"]
    setup --> build
    ready -->|no| build["Build request from<br/>this channel's memo"]
    build --> send["Send once"]
```

- **Replacement happens only between requests.** A request in flight is never moved.
- **The pool never resends.** A challenged response goes back to the caller, whose next
  `capture` may run elsewhere. Existing retry budgets and per-attempt evidence stay
  with the caller.
- **Staying is also a policy choice.** eBay search currently retries challenges in the
  same session. A policy can preserve that or replace at once; the caller just asks
  again.
- **A dead or expired channel is always replaced.**
- **The replacement takes over the old channel's slot,** so it works when the pool is
  full. It stays within the permitted routes, and avoids the exit just abandoned.
- **Replacements per request are limited.** Exceeding the limit raises
  `SessionUnavailable`.
- **Pinned things stay pinned.** With `identity` set, only the exit changes. With
  `REQUIRE`, nothing does, and the request fails instead.

### Sequences

Requests are independent unless the caller says otherwise. Some are not: an eBay page
2 uses a token from page 1, and results can shift between sessions, causing gaps or
duplicates.

```python
while True:
    sequence = session.sequence()
    try:
        first = await session.capture(page_one, new_identifier, sequence=sequence)
        second = await session.capture(page_two(first), new_identifier, sequence=sequence)
        break
    except SequenceInterrupted:
        restarts.consume()  # caller's own bounded budget
```

A `Sequence` is a small token, not a resource. It binds to the channel used by its
first request. If the pool replaces that channel, the next request in the sequence
raises `SequenceInterrupted` without sending anything, and the lease is ready to start
again. Policy can see that a sequence is under way and may tolerate a struggling
channel longer to protect it.

Forgetting to declare a sequence gives subtly inconsistent results, so the shared eBay
pagination and Facebook traversal code should declare it, not each of their callers.

### Setup and channel memory

`ChannelMemo` is a small typed store for values bound to the live session, such as
Facebook's negotiated request tokens. It counts toward the channel's memory budget, is
never written to evidence, and disappears with the channel. Traversal state such as
page numbers and the previous URL stays with the caller.

A caller whose requests need such values supplies a `SessionSetup`. It runs on each
channel that lacks its memo key, before the caller's request. A channel already set up
by an earlier borrower skips it. Setup code belongs to the caller, so its requests are
ordinary exchanges with evidence the caller can keep. If the channel must be replaced
during setup, setup starts again on the new one, within the same replacement limit.

Requests that use those values are given as a function of the memo. The pool calls it
after settling on a channel, so a request never carries tokens from the previous one.

### Resending helper

Simple callers can use a helper built on the public interface, outside the pool:

```python
async def fetch(
    session: SessionLease,
    request: RequestSource,
    new_identifier: IdentifierFactory,
    *,
    maximum_attempts: int = 3,
) -> FetchResult: ...  # final exchange and every attempt
```

It repeats only `GET` requests, and it always returns every attempt. Stages do not use
it, because they already have durable retry budgets.

## Assessment

### Site profiles

```python
class PageKind(JsonStringEnumeration):
    HOME = "home"
    SEARCH = "search"
    ITEM = "item"
    IMAGE = "image"
    API = "api"
    OTHER = "other"


class Verdict(JsonStringEnumeration):
    TYPICAL = "typical"
    CHALLENGED = "challenged"
    LOGIN_REQUIRED = "login_required"
    RATE_LIMITED = "rate_limited"
    SITE_ERROR = "site_error"
    UNRECOGNIZED = "unrecognized"  # examined fully, no rule matched
    UNDETERMINED = "undetermined"  # not examined far enough to say
    TRANSPORT_FAILED = "transport_failed"  # set by the pool
    PROVIDER_REFUSED = "provider_refused"  # set by the pool, such as quota


class Assessment(StrictModel):
    verdict: Verdict
    evidence: tuple[str, ...] = ()  # fixed tags, never response text
    assessor: str  # profile and version, or caller


class SiteProfile(Protocol):
    site: str
    inline_body_bytes: int

    def page_kind(self, url: str) -> PageKind: ...
    def assess(self, page: PageKind, response: ResponseView) -> Assessment: ...
```

`ResponseView` offers the status, headers, requested and final URLs, and a bounded
decoded body prefix with a flag saying whether it is complete.

Rules for profiles:

- Strong signals decide immediately: a `/checkpoint/` or `/login` final URL, or a
  known block page.
- Otherwise look for expected content before weak text markers. A phrase such as
  "something went wrong" can appear inside a good page.
- `UNRECOGNIZED` is not `CHALLENGED`. A site redesign must not burn through every
  exit. A run of unrecognized responses across several channels should be reported
  as a probable profile problem.
- Health is recorded per page kind. eBay has served a homepage normally while
  refusing search on the same exit.

Starting coverage:

| Site | Recognized first | Everything else |
| --- | --- | --- |
| eBay | Static 403 error page, "Pardon Our Interruption", results present | Status, then `UNRECOGNIZED` |
| Facebook | Checkpoint and login URLs, existing response kinds | Status, then `UNRECOGNIZED` |
| Amazon, Reverb | Expected results present | Status, then `UNRECOGNIZED` |

The existing classifiers remain the authority for extraction and retries. Profiles
map their response kinds onto verdicts where those results are available.

### Inline and later assessments

Carl's stages capture a response in an HTTP stage and parse it in a later CPU
stage. Full parsing must not move into the HTTP stage. So assessment happens in up
to two steps, and both use the same `report` operation:

1. The pool runs the profile on a bounded prefix. It may return `UNDETERMINED`.
2. A caller or CPU stage reports a better assessment, using the `ExchangeRef`.

A report replaces the effective verdict for that exchange, so one response is never
counted twice. The original stays in the record, which shows where profiles are
weak. Reports are accepted during the lease, after release, and while another
borrower holds the channel. A report for a forgotten exchange is ignored and
counted.

## Policy interface

```python
class PoolPolicy(Protocol):
    def select(self, request: LeaseRequest, view: PoolView) -> Selection: ...
    def admit(self, request: RequestIntent, view: PoolView) -> Admission: ...
    def settle(self, event: PoolEvent, view: PoolView) -> tuple[Directive, ...]: ...


type Selection = UseChannel | OpenChannel | Wait | Refuse
type Admission = Proceed | NotBefore | Replace
type Directive = Retire | Cool | CloseIdle


class OpenChannel(StrictModel):
    route: NetworkPath
    exit: ExitRef | None = None  # None opens a new exit
    identity: IdentityRef | None = None  # None creates a new identity
    reasons: tuple[str, ...] = ()


class PoolView(StrictModel):
    now: datetime
    random_sample: float
    channels: tuple[ChannelView, ...]
    identities: tuple[IdentityView, ...]
    exits: tuple[ExitView, ...]
    routes: tuple[RouteView, ...]  # can another exit be opened?
    pairings: tuple[PairingView, ...]  # past identity and exit combinations
    observations: tuple[Observation, ...]  # recent and bounded
    cooling: tuple[Cooling, ...]
```

`PoolEvent` covers an exchange being assessed, a lease ending, and a periodic tick.
Every selection carries reasons, which become selection provenance.

`Retire` and `Cool` name a scope, because blame is often narrower than "this
connection":

| Scope | Example |
| --- | --- |
| Channel | The client had a transport failure |
| Identity | Cookies were flagged, but the exit is fine |
| Exit | The peer went away |
| Exit and site | eBay refuses this exit while Facebook accepts it |
| Route | The provider reports its quota is exhausted |

**Cooling steers selection; it does not delay work.** Carl deliberately retired
acquisition-failure cooldowns and request pacing. The default policy must open or
choose something else, and return `Wait` only when real capacity is exhausted or an
operator's configured limit requires it.

### Selection

```mermaid
flowchart TD
    start["LeaseRequest"] --> filter["Keep channels matching site, routes,<br/>transport, avoid list and time remaining"]
    filter --> mode{"Reuse mode"}
    mode -->|require| exact{"Exact channel?"}
    exact -->|idle| use["UseChannel"]
    exact -->|busy| wait["Wait"]
    exact -->|gone| refuse["Refuse"]
    mode -->|fresh| open
    mode -->|prefer| idle{"Any idle channel?"}
    idle -->|yes| rank["Rank by affinity, then page health"]
    rank --> use
    idle -->|no| open{"Can an exit be shared or opened?"}
    open -->|yes| make["OpenChannel"]
    open -->|"no, capacity full"| wait
    open -->|"no, route impossible"| refuse
```

This is the first policy, not part of the interface. The pool checks every
selection against its own invariants and rejects an invalid one, so a policy bug
cannot double-lease a channel.

### Waiting order

When several callers are waiting, interactive leases go before background ones, with
turns shared between fairness groups and background work never starved. This mirrors
the existing stage scheduler. It matters more here: once the pool is the bottleneck,
work queues in the pool, and a large refresh must not hold up a search someone is
waiting for. The ordering rule is internal; callers only state priority and group.

### Usage

Successes are recorded exactly like failures: `TYPICAL` is an observation too. Recent
observations are bounded, though, so they cannot answer "how much has this been used?"
Each channel, identity, exit, and exit and site pair therefore also has a running
summary, available to policy through its view:

```python
class Usage(StrictModel):
    first_used_at: datetime | None
    last_started_at: datetime | None
    last_typical_at: datetime | None
    requests_started: int
    verdicts: tuple[VerdictCount, ...]  # by page kind and verdict
    consecutive_unsuccessful: int
    bytes_received: int
```

This supports limits on age or total use, preferring proven or least-used channels,
and spotting a decline before outright failure. Requests are counted when they start,
so failed and cancelled ones still count. A corrected assessment moves its count from
one verdict to another.

Summaries last as long as their subject. When one ends, the pool emits a final summary
with the reason. Retaining those shows how long good sessions really last and which
routes supply them, which later tuning depends on.

### Limits

Limits keep Carl from sending bursts at a site or wearing out an exit. They are shared by
every process, because each decision is a transaction on the shared state. There are two
gates: borrowing a session, and starting a request.

| Limit | Default | Gate |
| --- | --- | --- |
| Requests in flight, whole pool | 15 | Request |
| Requests in flight, per exit group | 10 mobile, 30 datacenter | Request |
| eBay page sessions in use | Starts at 2, at most 12 | Session |
| Facebook search sessions in use | 10 | Session |
| Gap between requests on one session | 2–5 seconds, homepages exempt | Request |
| Rest for a session | 60–120 seconds after 20 requests | Request |
| Gap on an exit shared by several sessions | 1–2 seconds | Request |
| Rest for an exit a site refused | 10 minutes, for that site only | Session |
| Exit hunts at once, per site | 4 | Session |
| Pause after a hunt that found nothing | 5 minutes, for that site only | Session |

- **The eBay limit adapts.** It rises by one after 20 good pages while in full use, and
  halves when a session that had been working is refused, at most once a minute. Refusals
  during a hunt do not lower it, since most new exits are refused.
- **Resting costs little when sessions are plentiful.** An independent request moves to
  another session. A sequence waits for its own.
- **A hunter takes a working session if one becomes free,** and keeps its place in line.
- **The whole-pool limit protects the computer,** where each request uses a thread and up
  to 20 MB of response. The others protect sites and exits.
- **Callers do not manage limits.** `capture` simply takes longer.

The defaults are estimates, not measurements of what a site tolerates. `[session_pool]` can
change the request and session limits; see
[Session pool limits](setup-and-usage.md#session-pool-limits).

## Provider interfaces

```python
class ExitSource(Protocol):
    route: NetworkPath

    def availability(self) -> RouteAvailability: ...
    def open(self) -> AbstractAsyncContextManager[Exit]: ...


class Exit(Protocol):
    ref: ExitRef  # opaque, never the provider token
    route: NetworkPath
    stability: ExitStability  # sticky, static or rotating
    capacity: int | None  # concurrent channels
    expires_at: datetime | None

    def proxy(self) -> ProxyAccess: ...  # secret, never serialized
    def observation(self) -> dict[str, JsonValue]: ...


class TransportFactory(Protocol):
    capabilities: TransportCapabilities

    def open(
        self, access: ProxyAccess, cookies: CookieSnapshot
    ) -> AbstractAsyncContextManager[Transport]: ...


class IdentitySource(Protocol):
    def create(self, site: str, exit: Exit) -> AbstractAsyncContextManager[IdentitySeed]: ...


class IdentityStore(Protocol):
    async def checkout(self, ref: IdentityRef, owner: str) -> StoredIdentity | None: ...
    async def save(self, identity: StoredIdentity, *, expected_version: int) -> None: ...
    async def discard(self, ref: IdentityRef) -> None: ...
```

How existing pieces fit:

| Existing code | Role |
| --- | --- |
| `select_decodo_session_settings`, sticky credentials | Decodo `ExitSource` |
| `SharedProtonWireproxyManager`, Mullvad manager | VPN `ExitSource`; many channels per tunnel |
| `ProxyWreqAcquirer`, `ClientHttpxAcquirer` | `Transport` implementations |
| `seed_wreq_jar`, `seed_httpx_cookies` | Used by each `TransportFactory` |
| `load_cookie_snapshot` | Imported-file `IdentitySource` |

**`IdentitySource` receives the exit, not a client.** This is what permits a browser
to earn cookies on the exact exit Carl will use, through a loopback relay, before
any Carl client exists. An empty source yields no cookies.

**Exits are separate from channels** so that a VPN tunnel can serve several sites at
once, while a Decodo token normally serves one channel.

## Lifecycles

### Channel

```mermaid
stateDiagram-v2
    [*] --> Opening: reservation made
    Opening --> Leased: ready
    Opening --> Closed: open failed
    Leased --> Idle: released
    Idle --> Leased: selected again
    Leased --> Retiring: retired or wire state unknown
    Idle --> Retiring: retired, expired or idle too long
    Retiring --> Closed: no longer leased, client closed
    Retiring --> Quarantined: closure not confirmed
    Closed --> [*]
    Quarantined --> [*]: process ends
```

A channel can enter `Retiring` while leased. **Retirement never interrupts a request
and never ends a lease.** It stops the channel being lent again. For the current
lease, policy decides at the next request whether to finish on it or replace it. When
replaced, it closes without waiting for the lease to end.

On release:

| How the block ended | Channel |
| --- | --- |
| Normally | Kept, unless retired or `FRESH` |
| Caller's own exception, no request in flight | Kept |
| Cancelled or failed with a request in flight | Retired |

A release without a report is neutral.

### Identity

```mermaid
stateDiagram-v2
    [*] --> Creating: new identity selected
    [*] --> Available: loaded from store
    Creating --> InUse: cookies ready, channel opens
    Creating --> Discarded: creation failed
    InUse --> Available: channel closed, cookies exported
    Available --> InUse: selected for a new channel
    InUse --> Discarded: retired, once its channel closes
    Available --> Discarded: retired or expired
    Discarded --> [*]
```

- **Creation happens on an exit.** `IdentitySource` supplies the first cookies: none,
  an imported file, or a browser using that exit.
- **`InUse` means held by a channel, leased or idle.** An identity has at most one
  channel, so an idle channel still holds its identity.
- **The live client owns the cookies while in use.** They are exported when the
  channel closes. If the export is incomplete, the identity is marked so policy can
  decide whether to use it again.
- **Retiring an identity retires its channel.** Once that channel closes, the cookies
  are dropped rather than exported.
- **An identity may outlive its channel and exit.** Whether it should is policy. The
  first policy discards eBay identities with their exit, and `FRESH` always discards
  its identity on release.

### Exit

```mermaid
stateDiagram-v2
    [*] --> Opening: slot reserved
    Opening --> Open: ready
    Opening --> Closed: open failed
    state Open {
        [*] --> Carrying
        Carrying --> Unused: last channel closed
        Unused --> Carrying: channel opened
    }
    Open --> Draining: retired, expired or failed
    Open --> Closed: unused too long
    Draining --> Closed: channels closed, exit closed
    Draining --> Quarantined: closure not confirmed
    Closed --> [*]
    Quarantined --> [*]: process ends
```

- **An exit always outlives its channels.** It closes only after the last one has.
- **Draining accepts no new channels and retires existing ones.** After plain
  retirement, a current lease may finish on its channel. After expiry or failure, its
  next request needs a replacement, because the network path is gone.
- **An unused exit may stay open briefly.** That suits a VPN tunnel, which is slow to
  start. A Decodo token can close at once. The limit is policy, applied by `CloseIdle`.
- **Closing means different things.** For a VPN it stops a process and releases a
  device lock, which may not be confirmed. For Decodo, Carl just forgets the token.

Cooling is not a state for either one. It is a separate, expiring note that steers
selection, and it can cover only one site on an otherwise healthy exit.

### How the three interact

| Event | Channel | Identity | Exit |
| --- | --- | --- | --- |
| Lease ends normally | Idle | Still in use | Unchanged |
| Lease replaces its channel | Old one closes | Available, or discarded by policy | Slot freed |
| Channel retired alone | Closes | Available again | Slot freed |
| Identity retired | Closes | Discarded | Slot freed |
| Exit retired or expired | Closes | Available, or discarded by policy | Drains, then closes |
| `FRESH` lease ends | Closes | Discarded | Slot freed |

### Health checks

The pool makes a reasonable effort to lend only healthy channels. It cannot promise
one: a site can refuse the next request after any check. Callers still handle bad
responses.

| Check | Cost | Finds | When |
| --- | --- | --- | --- |
| Local | None | Expired, closed, retired or cooling | Always, before every lease |
| Exit | One request to a neutral address | Dead tunnel or proxy, changed exit address | After opening; after long idling |
| Site | One real page request | Challenge or refusal for one page kind | When policy asks for it |

```mermaid
flowchart LR
    opened["Just opened"] --> check["Run check"]
    lend["About to lend"] --> check
    tick["Periodic tick"] --> check
    check --> fact["Record observation"]
    fact --> settle["Policy settles"]
    settle -->|healthy| keep["Keep or lend"]
    settle -->|unhealthy| cull["Retire channel,<br/>identity or exit"]
```

- **A check result is an ordinary observation,** marked as coming from the pool. It
  goes through `settle` like caller traffic, so culling needs no separate path.
- **Recent caller traffic counts as a check.** A channel that just worked is not
  probed again.
- **Site checks are off at first.** They spend traffic and can themselves provoke a
  challenge, so they need a limit on attempts and frequency.
- **A channel being checked is reserved,** so it cannot also be lent.
- **Checks before lending count toward the caller's wait limit.**
- **Blame stays narrow.** A failed exit check implicates the exit. A failed site check
  implicates only that site and page kind until policy decides otherwise.

None of this changes the caller interface.

### Ownership

Carl requires the task that enters a resource context to leave it. A pooled client
outlives its borrower, so the borrower cannot be the one that opened it.

**Each exit and each channel gets an owner task in the pool's task group.** That task
enters the provider and client contexts, signals readiness, waits for retirement,
and closes them. Borrowers call the transport directly, so cancellation still
reaches their own request.

```mermaid
sequenceDiagram
    participant C as Caller
    participant P as SessionPool
    participant D as PoolPolicy
    participant O as Owner tasks
    participant S as Site

    C->>P: lease(request)
    P->>D: select(request, view)
    D-->>P: OpenChannel(route)
    Note over P: Reserve capacity before the next await
    P->>O: start
    O->>O: open exit, create identity, open client
    O-->>P: channel ready
    P-->>C: SessionLease
    C->>P: capture(request)
    P->>D: admit(intent, view)
    D-->>P: Proceed
    P->>S: send, in the caller's task
    S-->>P: response
    P->>P: profile assesses bounded prefix
    P->>D: settle(event, view)
    D-->>P: directives
    P-->>C: Exchange
    Note over C,P: Later captures may replace the channel first
    C->>P: leave block
    Note over P,O: Channel stays open and idle
```

**Selection and reservation are one step with no await between them.** The prototype
omitted this for exits, and two concurrent callers opened two tunnels on a route
limited to one. Reservations must cover the channel, exit slot, identity and memory,
and must be undone if opening fails or is cancelled.

### Shared state

Exits, cookies, leases, verdicts, cooling and the waiting line live in one private
SQLite file under Carl's state directory. It is separate from the evidence database
because it holds cookies and provider session tokens.

- **Each decision and its effect are one immediate transaction,** so two processes
  cannot take the same channel or exit slot.
- **Connections stay local.** Another process continues a session on the same exit with
  the saved cookies, but opens its own connection. Setup values are local too, so setup
  runs again there.
- **Leases are renewed while held.** If a process dies, its lease lapses within a minute
  and the channel is retired, because its last request may have been cut off.
- **Retiring a channel erases its cookies.** Its exit's provider token goes when no
  channel uses that exit. Counts and verdicts are kept for a while.

### Shutdown

The pool stops granting leases, retires every channel, waits for borrowers within a
bound, closes clients, then closes exits. Unconfirmed closure is reported and
quarantined, as resident sessions do now.

## Fitting into the stage runtime

Each stage borrows a session for one request and returns it.

```mermaid
sequenceDiagram
    participant H as HTTP stage
    participant P as SessionPool
    participant E as Evidence database
    participant U as CPU stage

    H->>P: lease, preferring the previous page's session
    alt session available
        P->>P: visit the homepage if the session is new
        P->>E: charge one attempt
        P-->>H: Exchange
        H->>U: checkpoint, channel and exchange number
        U->>P: report(exchange, full classification)
    else nothing suitable in time
        P-->>H: SessionUnavailable, nothing sent
        H-->>H: WaitWork until the retry time
    end
```

- **A waiting job holds no session.** Jobs therefore cannot block each other by holding
  sessions while they parse or wait.
- **Waiting costs no attempt.** The durable charge is made just before the page is sent.
  Homepage visits are part of finding an exit, so they are not charged or kept as
  evidence. The page's record has a summary of the hunt: its count, reasons and time.
- **A blocked page is tried three times in one session, then on another exit,** within the
  attempts the job recorded when it started.
- **Later search pages ask for the same session.** eBay's pagination token stays in that
  session's memory and is never recorded. If another session is granted, the next page is
  opened as an ordinary link, and the record says why.
- **Long waits go back to the scheduler.** A stage waits up to two minutes, then becomes
  `WaitWork`. The job keeps its original place in line. Three hunts that find nothing fail
  the job.
- **Parsing has the last word.** The CPU stage reports what the page turned out to be, so a
  challenge that the quick check missed still counts against the session.
- **eBay work no longer uses resident sessions.** Those are limited to 32 in total, and many
  waiting item pages would keep Facebook searches from starting.
- **Older unfinished jobs continue.** Their recorded progress loads as before, and they
  open a new session.

### Expected load

Figures from the astronomy workspace in December 2026, per refresh:

| Work | Now | With 100 eBay searches |
| --- | --- | --- |
| eBay searches | 6–8 | 100 |
| eBay item pages | 18–131 | About 5,000 at first, then 600–2,000 |
| eBay images | 31–693 | About 50,000 at first, then 8,000–20,000 |
| Facebook price-band requests | About 778 | Unchanged |
| Facebook item pages | 356–698 | Unchanged |
| Facebook images | 3,508–6,664 | Unchanged |

The last column is a projection. An offline test ran 4 processes with 100 callers each and
4,000 requests of 50 ms. Every limit held, and the pool started about 110 requests a
second, far above what the limits allow for real pages.

### Retiring the HTTP slots

Carl limits HTTP stages with a shared `http` resource, 25 by default. Stages that use the
pool no longer take one of those slots. They keep the `http` label, which fair scheduling,
connectivity pauses and request charges rely on, and take one of 16 `session_pool` places
in each worker process. Those places bound how many stages wait in the pool, so that the
scheduler still orders the rest.

Both limits exist until the remaining work moves, so up to 40 requests can be in flight.
After that the HTTP slots stop limiting marketplace work, and `maximum_requests` can rise.

### Runtime placement

The worker opens the pool when the first stage needs it. Each process has its own
connections, and they share sessions, exits and limits. Settings are read again for each
stage, so changes need no restart. Existing device locks continue to
protect VPN identities between processes.

## Evidence and secrets

Records gain the pool's opaque channel and lease identifiers, selection reasons, the
policy name and version, and both assessments. This supplies the selection
provenance that the [network provider design](index.md#network-providers) calls for.

That design also says a route adapter must not select another route. This holds: the
pool chooses only among routes the caller permits, before a request, and never
changes the route of a request or a live channel. Replacing the channel behind a lease
is a new selection, recorded with its reasons and the exchange that prompted it.

Observations need a usage-scoped form, because a channel is normally still open when
a caller's record is written. `SharedManagedProtonSession` already reports `released`
this way.

Cookies, memo values, provider tokens and proxy credentials never enter records,
views, reasons, evidence tags or exception text.

## Use cases

**Ran** means the case passed in the prototype with toy adapters. It shows that the
interface can express the case, not that real providers behave that way.

| Case | How the interface handles it | Checked |
| --- | --- | --- |
| Repeated CLI searches reuse a warm session | `PREFER`, affinity key | Ran |
| Existing one-shot behavior | `FRESH` | Ran |
| eBay challenge retried in the same session | Policy admits the request on the same channel | Ran |
| Challenge, then the next search continues elsewhere | `Replace` between independent requests | Ran |
| Channel lost during pagination | `SequenceInterrupted`, nothing sent | Ran |
| Facebook continues after replacement | `SessionSetup`, request built from the memo | Ran |
| Transport failure, then continue | Dead channel replaced at the next request | Ran |
| Replacement while the pool is full | Takes over the old slot | Ran |
| CPU stage finds a challenge after release | `report` with `ExchangeRef`; current borrower finishes | Ran |
| Homepage works but search does not | Observations keyed by page kind | Ran |
| Retire after two challenges instead of one | Different `settle`, nothing else | Ran |
| One VPN tunnel serves eBay and Facebook | Exit capacity above one | Ran |
| Provider quota exhausted, use next route | `Cool` on route, ordered `routes` | Ran |
| Browser earns cookies on the same exit | `IdentitySource` receives the exit | Ran |
| Cancelled mid-request | Channel retired, wire state unknown | Ran |
| Long pagination needs time remaining | `minimum_remaining_seconds` | Ran |
| Cookies move to a different exit | `OpenChannel` names an identity and new exit | Ran |
| Caller waits for a busy session | Waits by default, woken on release | Ran |
| Facebook tokens reused by the next search | `ChannelMemo` | Ran |
| Site redesign | `UNRECOGNIZED` leaves channels alone | Reasoned |
| Holdoff between requests in one lease | `admit`; `capture` takes longer | Ran |
| Holdoff too long for a stage | `SessionUnavailable` with a time, nothing sent | Ran |
| Interactive search during a large refresh | `priority`, `fairness_group` | Reasoned |
| Retire an identity after enough use | `Usage` read by `settle` | Reasoned |
| Form and JSON requests | `body`, transport capabilities | Reasoned |
| Restart with saved cookies | `IdentityStore` | Reasoned |
| Signed-in account limited to one exit | Identity metadata read by policy | Reasoned |

## Decisions left open

These can be made later. The right column is the test of whether the interfaces are
flexible enough.

| Later decision | What changes |
| --- | --- |
| How strongly cookies stick to an exit, per site | `select` |
| Score, decay, or age and use limits | `select` and `settle` |
| Whether and how to pace each site | `admit` |
| When to stay, wait or replace after trouble | `admit` |
| Cheapest route first, or escalate per site | `select` ordering |
| Random or weighted choice | `select`, using `random_sample` |
| Keep spare warm channels | New `Directive`, issued on the tick |
| When to run exit and site checks | Policy and pool internals; callers unaffected |
| Add a provider | New `ExitSource` |
| Add a browser profile or HTTP library | New `TransportFactory` |
| Move cookies to another exit | New `IdentityStore` |
| Choose among routes inside stages | Stage preparation; the pool interface is unchanged |

Two choices are excluded on purpose: several borrowers sharing one channel at once, and
changing the exit or identity inside a live channel. Both would break the guarantee that
a sequence sees one consistent session.

## Known constraints

- **`wreq` cookie export is lossy.** Checked with 0.13.1: a host-only cookie comes back
  with no domain. The pool finds its host by asking the jar about each host the channel
  visited. A cookie whose host cannot be found is dropped.
- **`wreq` clients take their timeouts from the first plan.** In a shared client, the
  next borrower would inherit them. Timeouts must become part of transport settings,
  or be applied per request.
- **Any `AcquisitionFailure` currently poisons a Decodo session,** including failures
  that are not the connection's fault. Keep this at first.
- **Decodo expiry is an estimate.** A sticky exit can change early if its peer goes
  offline, so `expires_at` is an upper bound.
- **Cookies moved to a different exit are untested.** The recorded eBay handoffs used
  the same sticky token. The first policy retires eBay cookies with their exit.

## Delivery

1. Done: core values, policy and profiles, with value-based tests.
2. Done: pool with Decodo exits and both transports, used by `direct-search`. The two
   seeded-session helpers remain for batch scripts that fix their own exit.
3. Done: limits, and exit groups. Each group is a flat, independent entry with its own
   credentials, limits and cooldowns. Datacenter exits are identified by port, so a refused
   address is not chosen again under a new name. Mobile exits are identified by session
   name and ask Decodo to lock the address. See
   [Decodo ports and sessions](setup-and-usage.md#decodo-ports-and-sessions).
4. Done: eBay searches and item pages, sharing sessions and hunting for working exits.
5. Image downloads, seller descriptions and Facebook item pages.
6. Facebook searches.
7. Proton and Mullvad exits. Then retire the HTTP slots as a limit here, along with
   connection code that nothing uses.

Every step reuses sessions, exits and open connections between jobs. `FRESH` remains for
work that needs isolation, or as a fallback where reuse proves worse. Existing work and
evidence keep their network paths, which are matched to a group when a job starts.

## Idle connections

At most 32 idle connections stay open in each process. In an offline test, 32 connections
that had each fetched a 1.5 MB page added about 32 MiB, and 96 added about 61 MiB. The test
used plain HTTP, so real TLS connections need somewhat more. Beyond the limit, the longest
idle connection closes. Its session remains usable and reconnects on the same exit.
