"""Shared state for pooled network sessions: exits, cookies, leases, and health.

Processes coordinate through one private SQLite file. Every decision and the change it
implies happen in one immediate transaction, so two processes cannot take the same
channel or exit slot. The file holds cookies and provider session tokens. It must stay
out of evidence and must never be logged.
"""

import json
import os
import sqlite3
import stat
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from pathlib import Path
from random import random
from threading import Lock
from time import monotonic, sleep
from typing import Any, Protocol
from uuid import uuid4

from carl.core.models import JsonValue
from carl.core.session_pool import (
    Allowance,
    ChannelView,
    Cool,
    ExchangeAssessed,
    ExchangeRef,
    ExitView,
    GroupView,
    HuntFailed,
    LeasePriority,
    LeaseRequest,
    NotBefore,
    Observation,
    OpenChannel,
    PoolEvent,
    PoolPolicy,
    PoolView,
    Refuse,
    Replace,
    RequestIntent,
    RetireChannel,
    SetAllowance,
    Tick,
    Usage,
    UseChannel,
    Wait,
)
from carl.core.site_profiles import Assessment, PageKind, Verdict
from carl.io.configuration import ConfigurationFailure, _require_private_directory

_SCHEMA_VERSION = 2
_RECENT_OBSERVATIONS = 20
_RETAINED_RETIRED_CHANNELS = 5_000
# Background work is ordered as though it arrived this much later, so it cannot starve.
_BACKGROUND_HANDICAP_SECONDS = 30.0
_WAITER_LIVENESS_SECONDS = 5.0
_MAINTENANCE_SECONDS = 1.0
_BUSY_SECONDS = 10.0
# Waits that end when another borrower finishes, so the order of arrival matters.
_QUEUED_WAITS = frozenset({"pool_capacity", "session_limit", "hunt_limit"})
# `recent` and `verdicts` summarize `exchanges`, so a decision reads one row per channel
# however long its history. Individual exchanges are kept for later corrections.
_SCHEMA = """
CREATE TABLE exits (
    ref TEXT PRIMARY KEY, grp TEXT NOT NULL, state TEXT, capacity INTEGER, expires_at REAL,
    not_before REAL NOT NULL DEFAULT 0
);
CREATE TABLE channels (
    ref TEXT PRIMARY KEY, site TEXT NOT NULL, transport TEXT NOT NULL, identity TEXT NOT NULL,
    exit_ref TEXT NOT NULL REFERENCES exits(ref), work TEXT NOT NULL, screened INTEGER NOT NULL,
    affinities TEXT NOT NULL, cookies TEXT,
    holder TEXT, lease_token TEXT UNIQUE, lease_expires_at REAL, idle_since REAL,
    opened_at REAL NOT NULL, retired_at REAL, retire_reason TEXT,
    requests INTEGER NOT NULL DEFAULT 0, in_flight INTEGER, last_started_at REAL,
    last_typical_at REAL, not_before REAL NOT NULL DEFAULT 0, resting INTEGER NOT NULL DEFAULT 0,
    recent TEXT NOT NULL DEFAULT '[]', verdicts TEXT NOT NULL DEFAULT '{}'
);
CREATE INDEX active_channels ON channels(retired_at) WHERE retired_at IS NULL;
CREATE INDEX channel_exits ON channels(exit_ref);
CREATE TABLE exchanges (
    channel TEXT NOT NULL REFERENCES channels(ref) ON DELETE CASCADE, ordinal INTEGER NOT NULL,
    page TEXT NOT NULL, started_at REAL NOT NULL, verdict TEXT, assessor TEXT,
    PRIMARY KEY (channel, ordinal)
) WITHOUT ROWID;
CREATE TABLE cooling (scope TEXT PRIMARY KEY, until REAL NOT NULL);
CREATE TABLE allowances (
    site TEXT NOT NULL, work TEXT NOT NULL, sessions INTEGER NOT NULL,
    good_run INTEGER NOT NULL, lowered_at REAL, PRIMARY KEY (site, work)
);
CREATE TABLE waiters (
    token TEXT PRIMARY KEY, site TEXT NOT NULL, work TEXT NOT NULL, reason TEXT NOT NULL,
    position REAL NOT NULL, polled_at REAL NOT NULL
);
"""


@dataclass(frozen=True, slots=True)
class MintedExit:
    """A new network exit. Its state may identify a provider session, so hide it."""

    state: dict[str, JsonValue] = field(repr=False)
    capacity: int | None
    expires_at: float | None
    # Names an address that outlives its sessions, so what a site thinks of it is kept.
    address: str | None = None


class ExitSource(Protocol):
    """One flat group of exits, such as `decodo_mobile`."""

    @property
    def network_path(self) -> tuple[str, ...]: ...

    # `unavailable` holds addresses that are in use, or that the site recently refused.
    def can_open(self, unavailable: frozenset[str]) -> bool: ...

    def mint(self, now: float, unavailable: frozenset[str]) -> MintedExit: ...


@dataclass(frozen=True, slots=True)
class ExitRecord:
    ref: str
    group: str
    state: dict[str, JsonValue] = field(repr=False)
    expires_at: float | None


@dataclass(frozen=True, slots=True)
class Grant:
    lease_token: str
    channel: str
    site: str
    transport: str
    identity: str
    exit: ExitRecord
    # None means the channel has never been used by a client.
    cookies: tuple[dict[str, JsonValue], ...] | None = field(repr=False)
    # The previous lease was also held here, so an open client is still current.
    connected_here: bool
    # A page other than the homepage has worked.
    proven: bool
    reasons: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class Admitted:
    ref: ExchangeRef


@dataclass(frozen=True, slots=True)
class LeaseAsk:
    waiter: str
    request: LeaseRequest
    waiting_since: float

    @property
    def position(self) -> tuple[float, str]:
        handicap = (
            0
            if self.request.priority is LeasePriority.INTERACTIVE
            else _BACKGROUND_HANDICAP_SECONDS
        )
        return self.waiting_since + handicap, self.waiter


@dataclass(frozen=True, slots=True)
class RequestAsk:
    lease_token: str
    page: PageKind
    in_sequence: bool


@dataclass(frozen=True, slots=True)
class LostLease:
    """Another process recovered this lease after its owner stopped renewing it."""


type Ask = LeaseAsk | RequestAsk
type Answer = Grant | Refuse | Admitted | Replace | LostLease | Wait | NotBefore


@dataclass(frozen=True, slots=True)
class ChannelSummary:
    ref: str
    site: str
    group: str
    requests: int
    verdicts: dict[str, int]
    open_seconds: float
    retire_reason: str | None

    def as_json(self) -> dict[str, JsonValue]:
        return {
            "channel": self.ref,
            "site": self.site,
            "exits": self.group,
            "requests": self.requests,
            "verdicts": self.verdicts,
            "open_seconds": round(self.open_seconds, 1),
            "retire_reason": self.retire_reason,
        }


def _open_private_file(path: Path) -> sqlite3.Connection:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    _require_private_directory(path.parent, ConfigurationFailure)
    try:
        descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    except FileExistsError:
        info = path.lstat()
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_uid != os.getuid()
            or stat.S_IMODE(info.st_mode) & 0o077
        ):
            raise ConfigurationFailure("session_pool_permissions") from None
    else:
        os.close(descriptor)
    return sqlite3.connect(
        path, timeout=_BUSY_SECONDS, isolation_level=None, check_same_thread=False
    )


def _use_write_ahead_log(connection: sqlite3.Connection) -> None:
    """Switch modes, waiting for other processes. SQLite's busy timeout skips this step."""

    deadline = monotonic() + _BUSY_SECONDS
    while True:
        try:
            connection.execute("PRAGMA journal_mode=WAL")
            return
        except sqlite3.OperationalError:
            if monotonic() >= deadline:
                raise
            sleep(0.01)


class SessionStore:
    """Synchronous transactions; the pool runs them off the event loop.

    A `None` path keeps everything in memory, for tests and one-off scripts.
    """

    def __init__(
        self,
        path: Path | None,
        *,
        now: Callable[[], float],
        policy: PoolPolicy,
        sources: Mapping[str, ExitSource],
        holder: str,
        maximum_leased: int,
        lease_seconds: float,
    ):
        self.now = now
        self.policy = policy
        # Replaced as a whole when the configuration changes.
        self.sources = sources
        self._holder = holder
        self._maximum_leased = maximum_leased
        self._lease_seconds = lease_seconds
        self._maintained_at: float | None = None
        self._views: dict[str, tuple[tuple[Any, ...], ChannelView]] = {}
        self._lock = Lock()
        self._connection = (
            sqlite3.connect(":memory:", isolation_level=None, check_same_thread=False)
            if path is None
            else _open_private_file(path)
        )
        try:
            self._connection.row_factory = sqlite3.Row
            self._connection.execute("PRAGMA foreign_keys=ON")
            # Retired cookies and tokens should not linger in free pages.
            self._connection.execute("PRAGMA secure_delete=ON")
            # Decisions are frequent and small. Losing the last few to a power cut is
            # harmless, because leases and sessions expire on their own.
            _use_write_ahead_log(self._connection)
            self._connection.execute("PRAGMA synchronous=NORMAL")
            with self._transaction() as connection:
                version = connection.execute("PRAGMA user_version").fetchone()[0]
                if version > _SCHEMA_VERSION:
                    raise ConfigurationFailure("unsupported_session_pool_schema")
                if version < _SCHEMA_VERSION:
                    # Sessions are short-lived, so an older layout is simply replaced.
                    for table in ("exchanges", "channels", "exits", "cooling", "waiters"):
                        connection.execute(f"DROP TABLE IF EXISTS {table}")
                    for statement in _SCHEMA.split(";"):
                        if statement.strip():
                            connection.execute(statement)
                    connection.execute(f"PRAGMA user_version={_SCHEMA_VERSION}")
        except BaseException:
            self._connection.close()
            raise

    def close(self) -> None:
        with self._lock:
            self._connection.close()

    @contextmanager
    def _transaction(self) -> Iterator[sqlite3.Connection]:
        with self._lock:
            self._connection.execute("BEGIN IMMEDIATE")
            try:
                yield self._connection
            except BaseException:
                self._connection.execute("ROLLBACK")
                raise
            self._connection.execute("COMMIT")

    # Views

    _CHANNEL_QUERY = """
        SELECT c.*, e.grp, e.expires_at, e.state FROM channels c JOIN exits e ON e.ref=c.exit_ref
    """

    # Everything a decision reads. Cookies and provider state stay out of views.
    _VIEW_QUERY = """
        SELECT c.ref, c.site, c.transport, c.identity, c.exit_ref, c.work, c.screened,
            c.affinities, c.holder, c.lease_token, c.idle_since, c.opened_at, c.retired_at,
            c.requests, c.in_flight, c.last_started_at, c.last_typical_at, c.not_before,
            c.resting, c.recent, c.verdicts, e.grp, e.expires_at
        FROM channels c JOIN exits e ON e.ref=c.exit_ref
        WHERE c.retired_at IS NULL OR c.lease_token IS NOT NULL
    """

    def _channel_views(self, connection: sqlite3.Connection) -> tuple[ChannelView, ...]:
        """Rebuild only the views whose rows changed since the last decision here."""

        current: dict[str, tuple[tuple[Any, ...], ChannelView]] = {}
        # A retired channel still counts while its borrower has not returned it.
        for row in connection.execute(self._VIEW_QUERY):
            values = tuple(row)
            known = self._views.get(row["ref"])
            current[row["ref"]] = (
                known
                if known is not None and known[0] == values
                else (values, self._channel_view(row))
            )
        self._views = current
        return tuple(view for _, view in current.values())

    def _channel_view(self, row: sqlite3.Row) -> ChannelView:
        ref = row["ref"]
        return ChannelView(
            ref=ref,
            site=row["site"],
            transport=row["transport"],
            identity=row["identity"],
            group=row["grp"],
            exit=row["exit_ref"],
            work=row["work"],
            leased=row["lease_token"] is not None,
            screened=bool(row["screened"]),
            retired=row["retired_at"] is not None,
            expires_at=row["expires_at"],
            idle_since=row["idle_since"],
            affinities=frozenset(json.loads(row["affinities"])),
            connected_here=row["holder"] == self._holder,
            recent=tuple(
                Observation(
                    ref=ExchangeRef(ref, ordinal),
                    site=row["site"],
                    page=PageKind(page),
                    verdict=Verdict(verdict),
                    started_at=started_at,
                    group=row["grp"],
                    exit=row["exit_ref"],
                )
                for ordinal, page, verdict, started_at in json.loads(row["recent"])
            ),
            in_flight=row["in_flight"] is not None,
            not_before=row["not_before"],
            resting=bool(row["resting"]),
            usage=Usage(
                opened_at=row["opened_at"],
                requests_started=row["requests"],
                last_started_at=row["last_started_at"],
                last_typical_at=row["last_typical_at"],
                verdicts={
                    (PageKind(page), Verdict(verdict)): count
                    for (page, _, verdict), count in (
                        (key.partition(":"), count)
                        for key, count in json.loads(row["verdicts"]).items()
                    )
                },
            ),
        )

    @staticmethod
    def _unavailable(view: PoolView, site: str) -> frozenset[str]:
        in_use = {item.ref for item in view.exits}
        refused = {
            scope[1] for scope in view.cooling if scope[0] == "exit_site" and scope[2] == site
        }
        return frozenset(in_use | refused)

    def _view(self, connection: sqlite3.Connection, now: float) -> PoolView:
        exits = tuple(
            ExitView(row["ref"], row["grp"], row["users"], row["capacity"], row["not_before"])
            for row in connection.execute(
                """
                SELECT e.*, count(*) AS users FROM exits e JOIN channels c ON c.exit_ref=e.ref
                WHERE (c.retired_at IS NULL OR c.lease_token IS NOT NULL)
                AND (e.expires_at IS NULL OR e.expires_at>?)
                GROUP BY e.ref
                """,
                (now,),
            )
        )
        return PoolView(
            now=now,
            random_sample=random(),
            channels=self._channel_views(connection),
            exits=exits,
            groups=(),
            cooling={
                tuple(json.loads(row["scope"])): row["until"]
                for row in connection.execute("SELECT * FROM cooling WHERE until>?", (now,))
            },
            allowances={
                (row["site"], row["work"]): Allowance(
                    row["sessions"], row["good_run"], row["lowered_at"]
                )
                for row in connection.execute("SELECT * FROM allowances")
            },
        )

    def _with_groups(self, view: PoolView, site: str) -> PoolView:
        unavailable = self._unavailable(view, site)
        return replace(
            view,
            groups=tuple(
                GroupView(name, source.can_open(unavailable))
                for name, source in self.sources.items()
            ),
        )

    # Changes

    @staticmethod
    def _retire(connection: sqlite3.Connection, channel: str, reason: str, now: float) -> None:
        connection.execute(
            """
            UPDATE channels SET retired_at=?, retire_reason=?, cookies=NULL
            WHERE ref=? AND retired_at IS NULL
            """,
            (now, reason, channel),
        )
        # An exit closes with its last channel, and its provider state goes with it.
        connection.execute(
            """
            UPDATE exits SET state=NULL WHERE ref=(SELECT exit_ref FROM channels WHERE ref=?)
            AND NOT EXISTS (
                SELECT 1 FROM channels c WHERE c.exit_ref=exits.ref AND c.retired_at IS NULL
            )
            """,
            (channel,),
        )

    def _settle(
        self,
        connection: sqlite3.Connection,
        event: PoolEvent,
        view: PoolView,
    ) -> bool:
        directives = self.policy.settle(event, view)
        for directive in directives:
            if isinstance(directive, RetireChannel):
                self._retire(connection, directive.channel, directive.reason, view.now)
            elif isinstance(directive, SetAllowance):
                changed = directive.allowance
                connection.execute(
                    "INSERT OR REPLACE INTO allowances VALUES (?,?,?,?,?)",
                    (*directive.scope, changed.sessions, changed.good_run, changed.lowered_at),
                )
            else:
                self._cool(connection, directive)
        return bool(directives)

    @staticmethod
    def _cool(connection: sqlite3.Connection, directive: Cool) -> None:
        connection.execute(
            """
            INSERT INTO cooling VALUES (?,?)
            ON CONFLICT(scope) DO UPDATE SET until=max(until, excluded.until)
            """,
            (json.dumps(directive.scope), directive.until),
        )

    def _maintain(self, connection: sqlite3.Connection, now: float) -> None:
        """Clean up at most once a second, however many decisions are made."""

        since = None if self._maintained_at is None else now - self._maintained_at
        if since is not None and 0 <= since < _MAINTENANCE_SECONDS:
            return
        self._maintained_at = now
        # A holder that stopped renewing may have died mid-request, so its cookies and
        # connection state are unknown.
        for row in connection.execute(
            "SELECT ref FROM channels WHERE lease_token IS NOT NULL AND lease_expires_at<=?", (now,)
        ).fetchall():
            self._retire(connection, row["ref"], "holder_lost", now)
            connection.execute(
                """
                UPDATE channels SET lease_token=NULL, lease_expires_at=NULL, in_flight=NULL
                WHERE ref=?
                """,
                (row["ref"],),
            )
        connection.execute("DELETE FROM cooling WHERE until<=?", (now,))
        connection.execute(
            "DELETE FROM waiters WHERE polled_at<=?", (now - _WAITER_LIVENESS_SECONDS,)
        )
        connection.execute(
            """
            DELETE FROM channels WHERE retired_at IS NOT NULL AND lease_token IS NULL AND ref NOT IN
            (SELECT ref FROM channels WHERE retired_at IS NOT NULL ORDER BY retired_at DESC LIMIT ?)
            """,
            (_RETAINED_RETIRED_CHANNELS,),
        )
        connection.execute(
            """
            DELETE FROM exits WHERE NOT EXISTS (SELECT 1 FROM channels c WHERE c.exit_ref=exits.ref)
            """
        )
        self._settle(connection, Tick(), self._view(connection, now))

    # Decisions

    def decide(self, asks: tuple[Ask, ...]) -> tuple[Answer, ...]:
        """Answer everything one process is waiting for in a single transaction."""

        with self._transaction() as connection:
            now = self.now()
            self._maintain(connection, now)
            view = self._view(connection, now)
            answers: list[Answer] = []
            for ask in asks:
                if isinstance(ask, LeaseAsk):
                    answer = self._acquire(
                        connection, ask, self._with_groups(view, ask.request.site)
                    )
                else:
                    answer = self._admit(connection, ask, view)
                answers.append(answer)
                if isinstance(answer, (Grant, Admitted)):
                    view = self._view(connection, now)
            return tuple(answers)

    def _acquire(
        self, connection: sqlite3.Connection, ask: LeaseAsk, view: PoolView
    ) -> Grant | Wait | Refuse:
        request, now = ask.request, view.now
        choice = self.policy.select(request, view)
        if isinstance(choice, Refuse):
            return choice
        if not isinstance(choice, Wait):
            choice = self._capacity(connection, ask, view) or choice
        if isinstance(choice, Wait):
            if _QUEUED_WAITS & set(choice.reasons):
                connection.execute(
                    "INSERT OR REPLACE INTO waiters VALUES (?,?,?,?,?,?)",
                    (ask.waiter, *request.scope, choice.reasons[0], ask.position[0], now),
                )
            else:
                # Only waiters that could use freed capacity hold a place in line.
                connection.execute("DELETE FROM waiters WHERE token=?", (ask.waiter,))
            return choice
        if isinstance(choice, UseChannel):
            channel = choice.channel
            selected = next((item for item in view.channels if item.ref == channel), None)
            if (
                selected is None
                or selected.leased
                or selected.retired
                or (selected.site, selected.transport, selected.identity)
                != (request.site, request.transport, request.identity)
                or selected.group not in request.exits
            ):
                raise RuntimeError("Pool policy selected a channel that cannot be lent")
        else:
            channel = self._open(connection, request, choice, view)
        row = connection.execute(self._CHANNEL_QUERY + " WHERE c.ref=?", (channel,)).fetchone()
        seen = self._channel_view(row)
        token = str(uuid4())
        connection.execute(
            """
            UPDATE channels SET lease_token=?, lease_expires_at=?, holder=?, idle_since=NULL,
                affinities=?, work=? WHERE ref=?
            """,
            (
                token,
                now + self._lease_seconds,
                self._holder,
                json.dumps(sorted(seen.affinities | set(request.affinity))),
                request.work,
                channel,
            ),
        )
        connection.execute("DELETE FROM waiters WHERE token=?", (ask.waiter,))
        cookies = row["cookies"]
        return Grant(
            lease_token=token,
            channel=channel,
            site=row["site"],
            transport=row["transport"],
            identity=row["identity"],
            exit=ExitRecord(
                row["exit_ref"], seen.group, json.loads(row["state"]), row["expires_at"]
            ),
            cookies=None if cookies is None else tuple(json.loads(cookies)),
            connected_here=seen.connected_here,
            proven=seen.proven,
            reasons=choice.reasons,
        )

    def _capacity(
        self, connection: sqlite3.Connection, ask: LeaseAsk, view: PoolView
    ) -> Wait | None:
        """Count sessions in use, and those owed to callers who asked earlier."""

        position, scope = ask.position, ask.request.scope
        limit = self.policy.session_limit(scope, view)
        if limit is not None:
            ahead = connection.execute(
                """
                SELECT count(*) FROM waiters
                WHERE site=? AND work=? AND token<>? AND (position, token)<(?,?)
                """,
                (*scope, ask.waiter, *position),
            ).fetchone()[0]
            if view.leased(scope) + ahead >= limit:
                return Wait(("session_limit",))
        ahead = connection.execute(
            """
            SELECT count(*) FROM waiters
            WHERE reason='pool_capacity' AND token<>? AND (position, token)<(?,?)
            """,
            (ask.waiter, *position),
        ).fetchone()[0]
        if sum(item.leased for item in view.channels) + ahead >= self._maximum_leased:
            return Wait(("pool_capacity",))
        return None

    def _open(
        self,
        connection: sqlite3.Connection,
        request: LeaseRequest,
        choice: OpenChannel,
        view: PoolView,
    ) -> str:
        if choice.group not in request.exits:
            raise RuntimeError("Pool policy selected an exit group the caller did not permit")
        if choice.exit is None:
            if not any(item.name == choice.group and item.can_open for item in view.groups):
                raise RuntimeError("Pool policy opened an exit in an unavailable group")
            unavailable = self._unavailable(view, request.site)
            minted = self.sources[choice.group].mint(view.now, unavailable)
            if minted.address in unavailable:
                raise RuntimeError("An exit source opened an address that is not available")
            exit_ref = minted.address or str(uuid4())
            connection.execute(
                """
                INSERT INTO exits (ref, grp, state, capacity, expires_at) VALUES (?,?,?,?,?)
                ON CONFLICT(ref) DO UPDATE SET grp=excluded.grp, state=excluded.state,
                    capacity=excluded.capacity, expires_at=excluded.expires_at
                """,
                (
                    exit_ref,
                    choice.group,
                    json.dumps(minted.state),
                    minted.capacity,
                    minted.expires_at,
                ),
            )
        else:
            shared = next((item for item in view.exits if item.ref == choice.exit), None)
            if shared is None or (shared.capacity is not None and shared.users >= shared.capacity):
                raise RuntimeError("Pool policy selected an exit without spare capacity")
            exit_ref = shared.ref
        channel = str(uuid4())
        connection.execute(
            """
            INSERT INTO channels
                (ref, site, transport, identity, exit_ref, work, screened, affinities, opened_at)
            VALUES (?,?,?,?,?,?,?,'[]',?)
            """,
            (
                channel,
                request.site,
                request.transport,
                request.identity,
                exit_ref,
                request.work,
                request.screened,
                view.now,
            ),
        )
        return channel

    def _admit(
        self, connection: sqlite3.Connection, ask: RequestAsk, view: PoolView
    ) -> Admitted | NotBefore | Wait | Replace | LostLease:
        """Ask to send one request, recording its start when permitted."""

        now = view.now
        row = connection.execute(
            "SELECT ref FROM channels WHERE lease_token=? AND lease_expires_at>?",
            (ask.lease_token, now),
        ).fetchone()
        channel = (
            None
            if row is None
            else next((item for item in view.channels if item.ref == row["ref"]), None)
        )
        if channel is None:
            return LostLease()
        answer = self.policy.admit(RequestIntent(channel, ask.page, ask.in_sequence), view)
        if isinstance(answer, (NotBefore, Wait, Replace)):
            return answer
        ordinal = channel.usage.requests_started + 1
        connection.execute(
            "INSERT INTO exchanges (channel, ordinal, page, started_at) VALUES (?,?,?,?)",
            (channel.ref, ordinal, ask.page.value, now),
        )
        connection.execute(
            """
            UPDATE channels SET requests=?, in_flight=?, last_started_at=?, not_before=?, resting=?
            WHERE ref=?
            """,
            (ordinal, ordinal, now, answer.channel_not_before, answer.resting, channel.ref),
        )
        connection.execute(
            "UPDATE exits SET not_before=? WHERE ref=?", (answer.exit_not_before, channel.exit)
        )
        return Admitted(ExchangeRef(channel.ref, ordinal))

    def abandon(self, ref: ExchangeRef) -> None:
        """End an admitted request that was never sent. Its ordinal is not reused."""

        with self._transaction() as connection:
            connection.execute(
                "UPDATE channels SET in_flight=NULL WHERE ref=? AND in_flight=?",
                (ref.channel, ref.ordinal),
            )
            connection.execute(
                "DELETE FROM exchanges WHERE channel=? AND ordinal=?", (ref.channel, ref.ordinal)
            )

    def hunt_failed(self, site: str) -> float | None:
        """Record a failed hunt. Returns when the site may be hunted again, if limited."""

        with self._transaction() as connection:
            view = self._view(connection, self.now())
            self._settle(connection, HuntFailed(site), view)
            row = connection.execute(
                "SELECT until FROM cooling WHERE scope=?", (json.dumps(("hunt", site)),)
            ).fetchone()
            return None if row is None else row["until"]

    def withdraw(self, waiter: str) -> None:
        with self._transaction() as connection:
            connection.execute("DELETE FROM waiters WHERE token=?", (waiter,))

    def renew(self, lease_tokens: tuple[str, ...]) -> frozenset[str]:
        """Extend leases, then name the channels this holder may keep connected."""

        with self._transaction() as connection:
            now = self.now()
            connection.executemany(
                """
                UPDATE channels SET lease_expires_at=? WHERE lease_token=? AND lease_expires_at>?
                """,
                [(now + self._lease_seconds, token, now) for token in lease_tokens],
            )
            self._maintain(connection, now)
            return frozenset(
                row["ref"]
                for row in connection.execute(
                    "SELECT ref FROM channels WHERE holder=? AND retired_at IS NULL",
                    (self._holder,),
                )
            )

    def assess(self, ref: ExchangeRef, assessment: Assessment) -> bool:
        """Set or correct one verdict. Returns False when the exchange is forgotten."""

        with self._transaction() as connection:
            now = self.now()
            row = connection.execute(
                """
                SELECT x.page, x.started_at, x.verdict, c.site, c.exit_ref, c.recent, c.verdicts,
                    e.grp
                FROM exchanges x JOIN channels c ON c.ref=x.channel JOIN exits e ON e.ref=c.exit_ref
                WHERE x.channel=? AND x.ordinal=?
                """,
                (ref.channel, ref.ordinal),
            ).fetchone()
            if row is None:
                return False
            page, verdict, previous = row["page"], assessment.verdict.value, row["verdict"]
            connection.execute(
                "UPDATE exchanges SET verdict=?, assessor=? WHERE channel=? AND ordinal=?",
                (verdict, assessment.assessor, ref.channel, ref.ordinal),
            )
            if verdict == previous:
                return True
            counts: dict[str, int] = json.loads(row["verdicts"])
            if previous is not None:
                counts[f"{page}:{previous}"] -= 1
            counts[f"{page}:{verdict}"] = counts.get(f"{page}:{verdict}", 0) + 1
            recent = [item for item in json.loads(row["recent"]) if item[0] != ref.ordinal]
            recent.append([ref.ordinal, page, verdict, row["started_at"]])
            recent.sort()
            connection.execute(
                """
                UPDATE channels SET verdicts=?, recent=?,
                    in_flight=CASE WHEN in_flight=? THEN NULL ELSE in_flight END,
                    last_typical_at=CASE WHEN ? THEN max(coalesce(last_typical_at, 0), ?)
                        ELSE last_typical_at END
                WHERE ref=?
                """,
                (
                    json.dumps({key: count for key, count in counts.items() if count}),
                    json.dumps(recent[-_RECENT_OBSERVATIONS:]),
                    ref.ordinal,
                    assessment.verdict is Verdict.TYPICAL,
                    row["started_at"],
                    ref.channel,
                ),
            )
            observation = Observation(
                ref=ref,
                site=row["site"],
                page=PageKind(page),
                verdict=assessment.verdict,
                started_at=row["started_at"],
                group=row["grp"],
                exit=row["exit_ref"],
            )
            self._settle(connection, ExchangeAssessed(observation), self._view(connection, now))
            return True

    def release(
        self,
        lease_token: str,
        *,
        cookies: tuple[dict[str, JsonValue], ...] | None,
        retire_reason: str | None = None,
    ) -> bool:
        """Return a channel. Returns whether it may be lent again."""

        with self._transaction() as connection:
            now = self.now()
            row = connection.execute(
                "SELECT ref, retired_at FROM channels WHERE lease_token=?", (lease_token,)
            ).fetchone()
            if row is None:
                return False
            if retire_reason is not None:
                self._retire(connection, row["ref"], retire_reason, now)
            retired = retire_reason is not None or row["retired_at"] is not None
            connection.execute(
                """
                UPDATE channels SET lease_token=NULL, lease_expires_at=NULL, in_flight=NULL,
                    idle_since=?, cookies=? WHERE ref=?
                """,
                (now, None if retired or cookies is None else json.dumps(cookies), row["ref"]),
            )
            return not retired

    def summaries(self, channels: tuple[str, ...]) -> tuple[ChannelSummary, ...]:
        with self._transaction() as connection:
            now = self.now()
            result: list[ChannelSummary] = []
            for ref in channels:
                row: Any = connection.execute(
                    self._CHANNEL_QUERY + " WHERE c.ref=?", (ref,)
                ).fetchone()
                if row is None:
                    continue
                verdicts: dict[str, int] = {}
                requests = 0
                for item in connection.execute(
                    """
                    SELECT page, coalesce(verdict, 'unfinished') AS verdict, count(*) AS total
                    FROM exchanges WHERE channel=? GROUP BY 1, 2 ORDER BY 1, 2
                    """,
                    (ref,),
                ):
                    verdicts[f"{item['page']}_{item['verdict']}"] = item["total"]
                    requests += item["total"]
                result.append(
                    ChannelSummary(
                        ref=ref,
                        site=row["site"],
                        group=row["grp"],
                        requests=requests,
                        verdicts=verdicts,
                        open_seconds=(row["retired_at"] or now) - row["opened_at"],
                        retire_reason=row["retire_reason"],
                    )
                )
            return tuple(result)
