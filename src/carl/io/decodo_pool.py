"""Decodo exits and HTTP clients for the network session pool."""

import http.cookiejar as cookiejar
import secrets
from collections import Counter
from collections.abc import AsyncGenerator, Callable, Iterable, Mapping, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from types import MappingProxyType
from typing import Any, Literal, Protocol, cast
from urllib.parse import urlsplit
from uuid import uuid4

import anyio
import httpx
import wreq
from anyio.abc import TaskGroup, TaskStatus

import carl.io.decodo as decodo_module
import carl.io.wreq as wreq_module
from carl.core.configuration import (
    CarlConfiguration,
    DecodoRouteConfiguration,
    EbayItemConfiguration,
    EbaySearchConfiguration,
    SessionPoolConfiguration,
)
from carl.core.http import FormField, RequestPlan
from carl.core.models import JsonValue
from carl.core.routing import DecodoProduct
from carl.core.session_pool import (
    DEFAULT_GROUP_REQUESTS,
    DEFAULT_WORK_LIMITS,
    DefaultPoolPolicy,
    PoolPolicy,
    WorkLimit,
)
from carl.io.configuration import (
    LoadedCarlConfiguration,
    decodo_settings,
    decodo_wreq_stack_settings,
    load_configuration,
)
from carl.io.decodo import (
    DecodoCredentialSource,
    DecodoProxySettings,
    DecodoSessionManager,
    ManagedDecodoSession,
    ManagedDecodoWreqAcquirer,
    ManagedDecodoWreqSession,
)
from carl.io.httpx import Acquisition, IdentifierFactory, RouteConfigurationFailure
from carl.io.local_resources import detached_local_execution
from carl.io.paths import CarlDirectories
from carl.io.session_pool import ChannelClient, ClientFactory, Cookies, SessionPool
from carl.io.session_store import ExitRecord, ExitSource, Grant, MintedExit
from carl.io.wreq import WreqTransportSettings

HTTPX_TRANSPORT = "httpx"
# Stop using a sticky session shortly before the provider reassigns its address.
_EXPIRY_MARGIN_SECONDS = 30


def _wreq_same_site(c: Mapping[str, JsonValue]) -> wreq.SameSite | None:
    raw = c.get("same_site")
    if raw is None:
        raw = c.get("sameSite")
    if isinstance(raw, str):
        low = raw.strip().lower()
        if low == "lax":
            return wreq.SameSite.Lax
        if low == "strict":
            return wreq.SameSite.Strict
        if low == "none":
            return wreq.SameSite.Empty
    if c.get("same_site_strict") is True:
        return wreq.SameSite.Strict
    if c.get("same_site_lax") is True:
        return wreq.SameSite.Lax
    return None


def seed_wreq_jar(jar: wreq.Jar, cookies: Iterable[dict[str, JsonValue]]) -> None:
    for c in cookies:
        domain = str(c["domain"])
        path = str(c["path"])
        expiration = c.get("expirationDate")
        expires = (
            datetime.fromtimestamp(float(expiration), tz=UTC)
            if expiration is not None and not c.get("session", False)
            else None
        )
        jar.add(
            wreq.Cookie(
                str(c["name"]),
                str(c["value"]),
                # Without a leading dot the cookie belongs to that host alone.
                domain=domain if domain.startswith(".") else None,
                path=path,
                expires=expires,
                http_only=bool(c["http_only"]),
                secure=bool(c["secure"]),
                same_site=_wreq_same_site(c),
            ),
            f"https://{domain.lstrip('.')}{path if path.startswith('/') else '/' + path}",
        )


def export_wreq_jar(jar: wreq.Jar, hosts: Iterable[str]) -> Cookies:
    """Read a jar back. It omits the host of host-only cookies, so ask per visited host."""

    result: dict[tuple[str, str, str], dict[str, JsonValue]] = {}
    for cookie in jar.get_all():
        path = cookie.path or "/"
        if cookie.domain:
            domains = [f".{cookie.domain.lstrip('.')}"]
        else:
            domains = []
            for host in sorted(set(hosts)):
                found = jar.get(cookie.name, f"https://{host}{path}")
                if (
                    found is not None
                    and not found.domain
                    and (found.path or "/") == path
                    and found.value == cookie.value
                ):
                    domains.append(host)
        expires = cookie.expires
        for domain in domains:
            result[cookie.name, domain, path] = {
                "name": cookie.name,
                "value": cookie.value,
                "domain": domain,
                "path": path,
                "secure": cookie.secure,
                "http_only": cookie.http_only,
                "session": expires is None,
                "expirationDate": None if expires is None else expires.timestamp(),
            }
    return tuple(result.values())


def seed_httpx_cookies(client: httpx.AsyncClient, cookies: Iterable[dict[str, JsonValue]]) -> None:
    for c in cookies:
        domain = str(c["domain"])
        path = str(c["path"])
        expiration = c.get("expirationDate")
        expires = (
            int(float(expiration))
            if expiration is not None and not c.get("session", False)
            else None
        )
        client.cookies.jar.set_cookie(
            cookiejar.Cookie(
                version=0,
                name=str(c["name"]),
                value=str(c["value"]),
                port=None,
                port_specified=False,
                domain=domain,
                domain_specified=domain.startswith("."),
                domain_initial_dot=domain.startswith("."),
                path=path,
                path_specified=True,
                secure=bool(c["secure"]),
                expires=expires,
                discard=expires is None,
                comment=None,
                comment_url=None,
                rest={"HttpOnly": ""} if c.get("http_only") else {},
                rfc2109=False,
            )
        )


def export_httpx_cookies(client: httpx.AsyncClient) -> Cookies:
    return tuple(
        {
            "name": cookie.name,
            "value": cookie.value or "",
            "domain": cookie.domain,
            "path": cookie.path,
            "secure": cookie.secure,
            "http_only": cookie.has_nonstandard_attr("HttpOnly"),
            "session": cookie.expires is None,
            "expirationDate": cookie.expires,
        }
        for cookie in client.cookies.jar
    )


@dataclass(frozen=True, slots=True)
class DecodoExitSource:
    """One Decodo product as a flat group of exits.

    A datacenter address belongs to its port. A mobile or residential address belongs to
    its session name, and the port only has to be a valid one.
    """

    name: str
    settings: DecodoProxySettings
    session_factory: Callable[[], str] = decodo_module._provider_session_identifier
    port_choice: Callable[[Sequence[int]], int] = secrets.choice

    @property
    def network_path(self) -> tuple[str, ...]:
        return self.settings.route.network_path

    def _address(self, port: int) -> str | None:
        if self.settings.route.product is not DecodoProduct.DATACENTER_PROXY:
            return None
        return f"{self.name}:{port}"

    def _ports(self) -> Sequence[int]:
        first, last = self.settings.route.endpoint.port, self.settings.endpoint_port_end
        if last is not None:
            return range(first, last + 1)
        return self.settings.endpoint_ports or (first,)

    def _available(self, unavailable: frozenset[str]) -> Sequence[int]:
        taken = {
            int(address.rpartition(":")[2])
            for address in unavailable
            if address.startswith(f"{self.name}:")
        }
        ports = self._ports()
        return [port for port in ports if port not in taken] if taken else ports

    def can_open(self, unavailable: frozenset[str]) -> bool:
        return bool(self._available(unavailable))

    def mint(self, now: float, unavailable: frozenset[str]) -> MintedExit:
        port = self.port_choice(self._available(unavailable))
        address = self._address(port)
        minutes = self.settings.session_duration_minutes
        return MintedExit(
            state={"session": self.session_factory(), "port": port, "minutes": minutes},
            capacity=1,
            expires_at=(
                None if address is not None else now + minutes * 60 - _EXPIRY_MARGIN_SECONDS
            ),
            address=address,
        )


@dataclass(frozen=True, slots=True)
class DecodoRoute:
    settings: DecodoProxySettings
    credential_source: DecodoCredentialSource = field(repr=False)


def _exit_settings(
    routes: Mapping[str, DecodoRoute], exit_record: ExitRecord
) -> tuple[DecodoRoute, DecodoProxySettings]:
    """Rebuild the exact proxy session, even if its configuration changed since."""

    route = routes[exit_record.group]
    identity = route.settings.route
    endpoint = identity.endpoint.model_copy(update={"port": exit_record.state["port"]})
    return route, route.settings.model_copy(
        update={
            "route": identity.model_copy(update={"endpoint": endpoint}),
            "session_duration_minutes": exit_record.state["minutes"],
            "endpoint_ports": (),
            "endpoint_port_end": None,
        }
    )


def _hosts(acquisition: Acquisition) -> set[str]:
    found: set[str] = set()
    hops: Any = acquisition.record.get("hops")
    for hop in hops if isinstance(hops, list) else ():
        for part in ("request", "response"):
            url = hop.get(part, {}).get("url") if isinstance(hop, dict) else None
            host = urlsplit(url).hostname if isinstance(url, str) else None
            if host:
                found.add(host)
    return found


@dataclass(slots=True)
class _WreqChannelClient:
    session: ManagedDecodoWreqSession
    initial_cookies: Cookies = field(repr=False)
    hosts: set[str]

    async def send(
        self,
        plan: RequestPlan,
        form_fields: tuple[FormField, ...] | None,
        new_identifier: IdentifierFactory,
    ) -> Acquisition:
        if form_fields is not None:
            raise ValueError("The wreq transport does not send forms")
        host = urlsplit(plan.url).hostname
        if host:
            self.hosts.add(host)
        acquisition = await self.session.capture(plan, new_identifier)
        self.hosts |= _hosts(acquisition)
        return acquisition

    def cookies(self) -> Cookies:
        jar = self.session.acquirer.cookie_jar
        return self.initial_cookies if jar is None else export_wreq_jar(jar, self.hosts)

    def is_usable(self) -> bool:
        return not self.session.failed and self.session.ended_at_utc is None


@dataclass(slots=True)
class _HttpxChannelClient:
    session: ManagedDecodoSession

    async def send(
        self,
        plan: RequestPlan,
        form_fields: tuple[FormField, ...] | None,
        new_identifier: IdentifierFactory,
    ) -> Acquisition:
        if form_fields is None:
            return await self.session.capture(plan, new_identifier)
        return await self.session.capture_form(plan, form_fields, new_identifier)

    def cookies(self) -> Cookies:
        return export_httpx_cookies(self.session.client)

    def is_usable(self) -> bool:
        return not self.session.failed and not self.session.is_closed()


def _new_identifier() -> str:
    return str(uuid4())


def wreq_transport_name(settings: WreqTransportSettings) -> str:
    return f"wreq_{settings.emulation_profile}_{settings.emulation_platform}".lower()


def wreq_client_factory(
    routes: Mapping[str, DecodoRoute], transport_settings: WreqTransportSettings
) -> ClientFactory:
    @asynccontextmanager
    async def open_client(grant: Grant, cookies: Cookies) -> AsyncGenerator[ChannelClient]:
        route, settings = _exit_settings(routes, grant.exit)

        def client_factory(*, proxy: wreq.Proxy, settings: Any, plan: RequestPlan) -> Any:
            client: Any = wreq_module._default_client_factory(
                proxy=proxy, settings=settings, plan=plan
            )
            if client.cookie_jar is None:
                raise RouteConfigurationFailure("wreq_cookie_jar_unavailable")
            seed_wreq_jar(client.cookie_jar, cookies)
            return client

        acquirer = ManagedDecodoWreqAcquirer(
            settings=settings,
            credential_source=route.credential_source,
            transport_settings=transport_settings,
            client_factory=client_factory,
            provider_session_factory=lambda: str(grant.exit.state["session"]),
            lock_address=True,
        )
        async with acquirer.session(_new_identifier) as session:
            yield _WreqChannelClient(
                session, cookies, {str(c["domain"]).lstrip(".") for c in cookies}
            )

    return open_client


def httpx_client_factory(routes: Mapping[str, DecodoRoute]) -> ClientFactory:
    @asynccontextmanager
    async def open_client(grant: Grant, cookies: Cookies) -> AsyncGenerator[ChannelClient]:
        route, settings = _exit_settings(routes, grant.exit)

        def client_factory(*, proxy: httpx.Proxy, verify: bool) -> httpx.AsyncClient:
            client = decodo_module._default_client_factory(proxy=proxy, verify=verify)
            seed_httpx_cookies(client, cookies)
            return client

        manager = DecodoSessionManager(
            client_factory=client_factory,
            provider_session_factory=lambda: str(grant.exit.state["session"]),
            lock_address=True,
        )
        async with manager.open(
            settings=settings,
            credential_source=route.credential_source,
            new_identifier=_new_identifier,
            target_authentication=(
                "anonymous_cookie_session"
                if grant.identity == "anonymous"
                else "seeded_cookie_session"
            ),
        ) as session:
            yield _HttpxChannelClient(session)

    return open_client


def exit_groups(configuration: CarlConfiguration) -> dict[tuple[str, ...], str]:
    """Name the exit group that each configured Decodo route supplies.

    A product configured once gives a plain name such as `decodo_mobile`. Otherwise the
    route's own name is added, because the groups have separate credentials and limits.
    """

    routes = [item for item in configuration.routes if isinstance(item, DecodoRouteConfiguration)]
    products = Counter(route.product for route in routes)
    names: dict[tuple[str, ...], str] = {}
    for route in routes:
        name = f"decodo_{route.product.value.removesuffix('_proxy')}"
        if products[route.product] > 1:
            name = "_".join((name, *route.network_path[1:]))
        names[route.network_path] = name
    return names


@dataclass(frozen=True, slots=True)
class DecodoPoolSettings:
    """What the pool needs from one version of the configuration."""

    policy: PoolPolicy
    sources: Mapping[str, ExitSource]
    clients: Mapping[str, ClientFactory]


def decodo_pool_settings(
    loaded: LoadedCarlConfiguration,
    directories: CarlDirectories,
    *,
    network_paths: tuple[tuple[str, ...], ...],
    wreq_stacks: tuple[str, ...] = (),
) -> DecodoPoolSettings:
    names = exit_groups(loaded.configuration)
    routes: dict[str, DecodoRoute] = {}
    for path in network_paths:
        route = DecodoRoute(*decodo_settings(loaded, directories, path))
        routes[names[path]] = route
    clients: dict[str, ClientFactory] = {HTTPX_TRANSPORT: httpx_client_factory(routes)}
    for stack in wreq_stacks:
        settings = decodo_wreq_stack_settings(loaded, directories, stack)[2]
        clients[wreq_transport_name(settings)] = wreq_client_factory(routes, settings)
    return DecodoPoolSettings(
        policy=configured_policy(loaded.configuration.session_pool),
        sources=MappingProxyType(
            {name: DecodoExitSource(name, route.settings) for name, route in routes.items()}
        ),
        clients=MappingProxyType(clients),
    )


def configured_policy(configuration: SessionPoolConfiguration) -> DefaultPoolPolicy:
    """Apply configured limits over the defaults."""

    limits = {limit.scope: limit for limit in DEFAULT_WORK_LIMITS}
    for item in configuration.limits:
        limits[item.site, item.work] = WorkLimit(
            site=item.site,
            work=item.work,
            start=item.sessions.start,
            maximum=item.sessions.maximum,
            gap_seconds=item.gap_seconds,
            rest_after=item.rest_after,
            rest_seconds=item.rest_seconds,
            refusals_before_replacing=item.refusals_before_replacing,
        )
    return DefaultPoolPolicy(
        limits=tuple(limits.values()),
        maximum_requests=configuration.maximum_requests,
        group_requests=MappingProxyType(
            {**DEFAULT_GROUP_REQUESTS, **configuration.maximum_exit_group_requests}
        ),
    )


def open_decodo_pool(
    loaded: LoadedCarlConfiguration,
    directories: CarlDirectories,
    *,
    network_paths: tuple[tuple[str, ...], ...],
    wreq_stacks: tuple[str, ...] = (),
    in_memory: bool = False,
) -> AbstractAsyncContextManager[SessionPool]:
    """Open the user's shared pool for configured Decodo routes."""

    settings = decodo_pool_settings(
        loaded, directories, network_paths=network_paths, wreq_stacks=wreq_stacks
    )
    return SessionPool.open(
        None if in_memory else directories.session_pool_file,
        policy=settings.policy,
        sources=settings.sources,
        clients=settings.clients,
    )


@dataclass(frozen=True, slots=True)
class PooledStack:
    """What a stage needs to borrow sessions for one acquisition stack."""

    pool: SessionPool
    exits: tuple[str, ...]
    transport: str
    network_path: tuple[str, ...]
    retry_scope: Literal["stack", "independent_session"] = "independent_session"
    # The transport's browser is known to page through eBay results with scripted requests.
    fetch_pagination: bool = False
    ebay_search: EbaySearchConfiguration = field(default_factory=EbaySearchConfiguration)
    ebay_item: EbayItemConfiguration = field(default_factory=EbayItemConfiguration)


class PooledStacks(Protocol):
    async def stack(self, identifier: str) -> PooledStack: ...


class DecodoStacks:
    """The user's shared pool, opened by the first stage that needs it.

    Settings are read again for every stage, so configuration changes need no restart.
    """

    def __init__(self, directories: CarlDirectories):
        self._directories = directories
        self._task_group: TaskGroup | None = None
        self._lock = anyio.Lock()
        self._stacks: dict[str, None] = {}
        self._pool: SessionPool | None = None
        self._close = anyio.Event()

    async def _own_pool(
        self, settings: DecodoPoolSettings, *, task_status: TaskStatus[SessionPool]
    ) -> None:
        async with SessionPool.open(
            self._directories.session_pool_file,
            policy=settings.policy,
            sources=settings.sources,
            clients=settings.clients,
        ) as pool:
            task_status.started(pool)
            with anyio.CancelScope(shield=True):
                await self._close.wait()

    @asynccontextmanager
    async def managed(self) -> AsyncGenerator[None]:
        """Keep the pool open for the stages that run inside this scope."""

        # Carried past the task group, which would otherwise wrap it in a group.
        body_error: Exception | None = None
        async with anyio.create_task_group() as task_group:
            self._task_group = task_group
            try:
                yield
            except Exception as error:
                body_error = error
            finally:
                self._task_group = None
                self._close.set()
        if body_error is not None:
            raise body_error

    async def stack(self, identifier: str) -> PooledStack:
        loaded = load_configuration(self._directories.configuration_file)
        route, _, transport = decodo_wreq_stack_settings(loaded, self._directories, identifier)
        path = route.route.network_path
        async with self._lock:
            self._stacks[identifier] = None
            known = {item.identifier: item for item in loaded.configuration.acquisition_stacks}
            wanted = tuple(name for name in self._stacks if name in known)
            settings = decodo_pool_settings(
                loaded,
                self._directories,
                network_paths=tuple({known[name].network_path: None for name in wanted}),
                wreq_stacks=wanted,
            )
            pool = self._pool
            if pool is None:
                if self._task_group is None:
                    raise RuntimeError("Pooled sessions are not running")
                # The pool outlives the stage that happens to open it.
                with detached_local_execution():
                    pool = await self._task_group.start(self._own_pool, settings)
                self._pool = pool
            else:
                pool.reconfigure(
                    policy=settings.policy, sources=settings.sources, clients=settings.clients
                )
        return PooledStack(
            pool=pool,
            exits=(exit_groups(loaded.configuration)[path],),
            transport=wreq_transport_name(transport),
            network_path=path,
            retry_scope=cast(Literal["stack", "independent_session"], route.session_retry_scope()),
            fetch_pagination=(
                transport.emulation_profile == "Chrome154"
                and transport.emulation_platform == "Linux"
            ),
            ebay_search=loaded.configuration.ebay_search,
            ebay_item=loaded.configuration.ebay_item,
        )
