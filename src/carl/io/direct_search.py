"""Run one live marketplace search with seeded cookies and no database writes."""

import dataclasses
import json
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from hashlib import sha256
from html.parser import HTMLParser
from pathlib import Path
from time import time
from types import MappingProxyType
from typing import Any
from urllib.parse import quote_plus
from uuid import uuid4

import httpx
import wreq

import carl.io.decodo as decodo_mod
import carl.io.wreq as wreq_mod
from carl.core.ebay import (
    EbaySearchRequest,
    EbaySearchResponseKind,
    ebay_homepage_plan,
    ebay_search_plan,
    extract_ebay_search,
)
from carl.core.facebook import parse_json_blocks
from carl.core.facebook_search_protocol import (
    SearchBootstrapResponseKind,
    SearchSessionBootstrapResponseKind,
    classify_search_route_definition_response,
    classify_search_session_bootstrap_response,
    extract_search_route_definition,
)
from carl.core.facebook_search_requests import (
    search_bootstrap_plan,
    search_route_definition_request,
    search_session_bootstrap_plan,
)
from carl.core.facebook_search_session import (
    ProtectedSearchSessionMaterial,
    extract_search_session_material,
)
from carl.core.facebook_work import (
    FacebookSearchRequest,
    SearchDistanceUnit,
    SearchFacebookLocation,
    SearchRadius,
)
from carl.core.http import RequestPlan
from carl.core.models import Header, JsonValue
from carl.core.session_pool import LeaseRequest
from carl.core.site_profiles import REFUSED_VERDICTS, Assessment, PageKind, Verdict
from carl.io.configuration import decodo_settings, decodo_wreq_stack_settings, load_configuration
from carl.io.decodo import DecodoSessionManager, ManagedDecodoWreqAcquirer
from carl.io.decodo_pool import (
    HTTPX_TRANSPORT,
    exit_groups,
    open_decodo_pool,
    seed_httpx_cookies,
    seed_wreq_jar,
    wreq_transport_name,
)
from carl.io.httpx import Acquisition, AcquisitionFailure, IdentifierFactory
from carl.io.paths import user_directories
from carl.io.session_pool import (
    ChannelMemo,
    Exchange,
    PreparedRequest,
    RequestSource,
    SessionPool,
    SessionSetup,
    SessionUnavailable,
    SetupSession,
    decode_terminal,
)
from carl.io.session_screening import EXIT_SCREENING, homepage_setup, provider_category

DEFAULT_DECODO_MOBILE_NETWORK_PATH = ("decodo", "personal", "carl")
DEFAULT_FACEBOOK_LOCATION_ID = "103966822975104"


def load_cookie_snapshot(path: Path) -> list[dict[str, JsonValue]]:
    document = json.loads(path.read_text(encoding="utf-8"))
    if isinstance(document, dict) and isinstance(document.get("cookies"), list):
        document = document["cookies"]
    if not isinstance(document, list):
        raise ValueError(
            "Cookie input must be a JSON cookie array or a capture with a 'cookies' array"
        )
    cookies: list[dict[str, JsonValue]] = []
    for index, item in enumerate(document):
        if not isinstance(item, dict):
            raise ValueError(f"Cookie {index} is not an object")
        for field in ("name", "value", "domain"):
            if not isinstance(item.get(field), str):
                raise ValueError(
                    f"Cookie {index} is missing string field {field!r} (values required)"
                )
        path_value = item.get("path", "/")
        cookies.append(
            {
                "name": item["name"],
                "value": item["value"],
                "domain": item["domain"],
                "path": path_value if isinstance(path_value, str) and path_value else "/",
                "secure": bool(item.get("secure", False)),
                "http_only": bool(item.get("httpOnly", item.get("http_only", False))),
                "session": bool(item.get("session", False)),
                "expirationDate": item.get("expirationDate"),
            }
        )
    return cookies


def _chrome_navigation_headers() -> tuple[Header, ...]:
    values = (
        (
            "User-Agent",
            "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/159.0.0.0 Safari/537.36",
        ),
        (
            "Accept",
            "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8",
        ),
        ("Accept-Language", "en-US,en;q=0.9"),
        ("Upgrade-Insecure-Requests", "1"),
        ("Sec-Fetch-Dest", "document"),
        ("Sec-Fetch-Mode", "navigate"),
        ("Sec-Fetch-Site", "none"),
        ("Sec-Fetch-User", "?1"),
        ("Sec-CH-UA", '"Chromium";v="159", "Google Chrome";v="159", "Not(A:Brand";v="8"'),
        ("Sec-CH-UA-Mobile", "?0"),
        ("Sec-CH-UA-Platform", '"Linux"'),
    )
    return tuple(
        Header(name=name.encode("ascii"), value=value.encode("ascii")) for name, value in values
    )


@dataclass(frozen=True, slots=True)
class _Outcome:
    """One response read in full by its source adapter."""

    search: dict[str, JsonValue]
    worked: bool
    # Set when full parsing says more about the session than the site profile could.
    verdict: Verdict | None = None


@dataclass(slots=True)
class _DirectSearch:
    marketplace: str
    query: str
    transport: str
    request: RequestSource
    read: Callable[[Exchange], _Outcome]
    setup: SessionSetup
    # Filled by setup: what the page visited before searching returned.
    opening_key: str
    opening: dict[str, JsonValue]
    # Shares its limits with Carl's other work of this kind at the site.
    work: str = "pages"


_RETRYABLE_VERDICTS = REFUSED_VERDICTS | {Verdict.SITE_ERROR}
_MAXIMUM_WAIT_SECONDS = 120


def _new_identifier() -> str:
    return str(uuid4())


def _imported_identity(cookies: list[dict[str, JsonValue]]) -> str:
    """Name a cookie collection so its sessions are reused only with the same import."""

    encoded = json.dumps(cookies, sort_keys=True).encode()
    return f"imported_{sha256(encoded).hexdigest()[:16]}"


async def _run_pooled(
    pool: SessionPool,
    search: _DirectSearch,
    *,
    cookies: list[dict[str, JsonValue]],
    network_path: tuple[str, ...],
    exit_group: str,
    maximum_attempts: int,
) -> dict[str, JsonValue]:
    """Search until it works, moving to another session after each refusal."""

    if maximum_attempts < 1:
        raise ValueError("At least one attempt is required")
    attempts: list[dict[str, JsonValue]] = []
    output: dict[str, JsonValue] = {
        "marketplace": search.marketplace,
        "query": search.query,
        "network_path": list(network_path),
        "seeded_cookie_count": len(cookies),
        "worked": False,
    }
    channels: tuple[str, ...] = ()
    rejected: tuple[str, ...] = ()
    try:
        async with pool.lease(
            LeaseRequest(
                site=search.marketplace,
                page=PageKind.SEARCH,
                exits=(exit_group,),
                transport=search.transport,
                work=search.work,
                identity=_imported_identity(cookies) if cookies else "anonymous",
            ),
            setup=search.setup,
            initial_cookies=tuple(cookies),
            maximum_wait_seconds=_MAXIMUM_WAIT_SECONDS,
        ) as lease:
            try:
                for _ in range(maximum_attempts):
                    try:
                        exchange = await lease.capture(search.request, _new_identifier)
                    except AcquisitionFailure as failure:
                        category = provider_category(failure)
                        attempts.append(
                            {
                                "channel": lease.channels[-1],
                                "worked": False,
                                "classification": "transport_failure",
                                "exception_type": failure.result.get("exception_type"),
                                "network_provider_category": category,
                            }
                        )
                        if category == "proxy_quota_exhausted":
                            break
                        continue
                    outcome = search.read(exchange)
                    verdict = outcome.verdict or exchange.assessment.verdict
                    if verdict is not exchange.assessment.verdict:
                        await lease.report(
                            exchange.ref, Assessment(verdict=verdict, assessor="direct_search")
                        )
                    output["search"] = outcome.search
                    output["worked"] = outcome.worked
                    attempts.append(
                        {
                            "channel": exchange.ref.channel,
                            "worked": outcome.worked,
                            "status_code": outcome.search["status_code"],
                            "classification": outcome.search["classification"],
                            "verdict": verdict.value,
                            "evidence": list(exchange.assessment.evidence),
                        }
                    )
                    if outcome.worked or verdict not in _RETRYABLE_VERDICTS:
                        break
            finally:
                channels, rejected = lease.channels, lease.rejected_channels
    except SessionUnavailable as error:
        output["session_unavailable"] = list(error.reasons)
        if error.retry_at is not None:
            output["retry_in_seconds"] = max(0, round(error.retry_at - time()))
    # None means a session that had already worked was reused without revisiting it.
    output[search.opening_key] = search.opening or None
    output["attempts"] = attempts
    output["exits_rejected"] = len(rejected)
    # A long hunt's rejected exits would bury the sessions that were searched on.
    hidden = () if search.setup.screening is None else rejected
    output["sessions"] = [
        item.as_json()
        for item in await pool.summaries(tuple(ref for ref in channels if ref not in hidden))
    ]
    return output


async def _run_configured(
    search: Callable[[str], _DirectSearch],
    *,
    cookies: list[dict[str, JsonValue]],
    network_path: tuple[str, ...],
    stack_identifier: str | None,
    maximum_attempts: int,
    in_memory: bool,
) -> dict[str, JsonValue]:
    directories = user_directories()
    loaded = load_configuration(directories.configuration_file)
    transport = HTTPX_TRANSPORT
    if stack_identifier is not None:
        transport = wreq_transport_name(
            decodo_wreq_stack_settings(loaded, directories, stack_identifier)[2]
        )
    async with open_decodo_pool(
        loaded,
        directories,
        network_paths=(network_path,),
        wreq_stacks=() if stack_identifier is None else (stack_identifier,),
        in_memory=in_memory,
    ) as pool:
        return await _run_pooled(
            pool,
            search(transport),
            cookies=cookies,
            network_path=network_path,
            exit_group=exit_groups(loaded.configuration)[network_path],
            maximum_attempts=maximum_attempts,
        )


def _ebay_search(query: str, stack_identifier: str, transport: str) -> _DirectSearch:
    def read(exchange: Exchange) -> _Outcome:
        meta, html = decode_terminal(exchange.acquisition)
        status_code = meta.get("status_code")
        result = extract_ebay_search(
            html, status_code=status_code if isinstance(status_code, int) else None
        )
        kind = result.response_classification.kind
        worked = kind in (
            EbaySearchResponseKind.USABLE_RESULTS,
            EbaySearchResponseKind.EMPTY_RESULTS,
        )
        return _Outcome(
            {
                "status_code": status_code,
                "url": meta.get("url"),
                "classification": kind.value,
                "listing_count": len(result.listing_occurrences),
                "next_page_number": result.next_page_number,
                "listings": [
                    {
                        "item_identifier": item.item_identifier,
                        "title": item.title,
                        "displayed_price": item.displayed_price,
                        "url": item.canonical_url,
                    }
                    for item in result.listing_occurrences[:10]
                ],
            },
            worked,
            Verdict.TYPICAL
            if worked
            else Verdict.CHALLENGED
            if kind is EbaySearchResponseKind.CHALLENGE
            else None,
        )

    opening: dict[str, JsonValue] = {}
    # The pool puts the chosen route on each request.
    return _DirectSearch(
        marketplace="ebay",
        query=query,
        transport=transport,
        request=PreparedRequest(
            ebay_search_plan(
                EbaySearchRequest(query=query, stack_identifier=stack_identifier),
                network_path=DEFAULT_DECODO_MOBILE_NETWORK_PATH,
                page_number=1,
            )
        ),
        read=read,
        setup=homepage_setup(
            ebay_homepage_plan(network_path=DEFAULT_DECODO_MOBILE_NETWORK_PATH),
            opening,
            screening=EXIT_SCREENING,
        ),
        opening_key="homepage",
        opening=opening,
    )


async def run_direct_ebay_search(
    *,
    query: str,
    cookies: list[dict[str, JsonValue]],
    network_path: tuple[str, ...] = DEFAULT_DECODO_MOBILE_NETWORK_PATH,
    stack_identifier: str = "ebay_anonymous",
    maximum_attempts: int = 3,
    in_memory: bool = False,
) -> dict[str, JsonValue]:
    return await _run_configured(
        lambda transport: _ebay_search(query, stack_identifier, transport),
        cookies=cookies,
        network_path=network_path,
        stack_identifier=stack_identifier,
        maximum_attempts=maximum_attempts,
        in_memory=in_memory,
    )


_FACEBOOK_SEARCH_VERDICTS = MappingProxyType(
    {
        SearchBootstrapResponseKind.LOGIN_PAGE: Verdict.LOGIN_REQUIRED,
        SearchBootstrapResponseKind.BOT_CHALLENGE: Verdict.CHALLENGED,
        SearchBootstrapResponseKind.GENERIC_ERROR_PAGE: Verdict.SITE_ERROR,
    }
)


@dataclass(slots=True)
class _FacebookMaterial:
    material: ProtectedSearchSessionMaterial = dataclasses.field(repr=False)
    requests: int = 0


def _facebook_search(
    query: str, location_identifier: str, radius_miles: int, transport: str
) -> _DirectSearch:
    headers = _chrome_navigation_headers()
    routing = DEFAULT_DECODO_MOBILE_NETWORK_PATH
    search_request = FacebookSearchRequest(
        query=query,
        location=SearchFacebookLocation(identifier=location_identifier),
        radius=SearchRadius(value=radius_miles, unit=SearchDistanceUnit.MILES),
    )
    opening: dict[str, JsonValue] = {}

    async def negotiate(session: SetupSession, new_identifier: IdentifierFactory) -> None:
        exchange = await session.capture(
            PreparedRequest(
                search_session_bootstrap_plan(routing=routing, navigation_headers=headers)
            ),
            new_identifier,
        )
        meta, html = decode_terminal(exchange.acquisition)
        effective_url = meta.get("url")
        landing = classify_search_session_bootstrap_response(
            html, effective_url=effective_url if isinstance(effective_url, str) else ""
        )
        opening.clear()
        opening.update(
            status_code=meta.get("status_code"),
            url=effective_url,
            classification=landing.kind.value,
        )
        if landing.kind is not SearchSessionBootstrapResponseKind.MARKETPLACE_LANDING:
            return
        extraction = extract_search_session_material(
            parse_json_blocks(html), acquisition_record_identifier=new_identifier()
        )
        if extraction.material is None:
            opening["session_material_issues"] = [str(item) for item in extraction.issues]
            return
        session.memo["facebook_search"] = _FacebookMaterial(extraction.material)

    def build(memo: ChannelMemo) -> PreparedRequest:
        negotiated: _FacebookMaterial = memo["facebook_search"]
        negotiated.requests += 1
        definition = search_route_definition_request(
            bootstrap_plan=search_bootstrap_plan(
                search_request, routing=routing, navigation_headers=headers
            ),
            navigation_headers=headers,
            session_material=negotiated.material,
            request_number=negotiated.requests,
        )
        return PreparedRequest(definition.plan, definition.form_fields, PageKind.SEARCH)

    def read(exchange: Exchange) -> _Outcome:
        meta, body = decode_terminal(exchange.acquisition)
        url = meta.get("url")
        extraction = extract_search_route_definition(
            body,
            acquisition_record_identifier=_new_identifier(),
            requested_search=search_request,
        )
        kind = classify_search_route_definition_response(
            body, effective_url=url if isinstance(url, str) else "", extraction=extraction
        ).kind
        page = extraction.page
        occurrences = page.listing_occurrences if page is not None else ()
        return _Outcome(
            {
                "status_code": meta.get("status_code"),
                "url": url,
                "classification": kind.value,
                "listing_count": len(occurrences),
                "listing_identifiers": [item.listing_identifier for item in occurrences[:10]],
            },
            page is not None,
            Verdict.TYPICAL if page is not None else _FACEBOOK_SEARCH_VERDICTS.get(kind),
        )

    return _DirectSearch(
        marketplace="facebook",
        query=query,
        transport=transport,
        request=build,
        read=read,
        setup=SessionSetup(memo_key="facebook_search", run=negotiate),
        opening_key="session_bootstrap",
        opening=opening,
        work="searches",
    )


async def run_direct_facebook_search(
    *,
    query: str,
    cookies: list[dict[str, JsonValue]],
    network_path: tuple[str, ...] = DEFAULT_DECODO_MOBILE_NETWORK_PATH,
    location_identifier: str = DEFAULT_FACEBOOK_LOCATION_ID,
    radius_miles: int = 40,
    maximum_attempts: int = 3,
    in_memory: bool = False,
) -> dict[str, JsonValue]:
    return await _run_configured(
        lambda transport: _facebook_search(query, location_identifier, radius_miles, transport),
        cookies=cookies,
        network_path=network_path,
        stack_identifier=None,
        maximum_attempts=maximum_attempts,
        in_memory=in_memory,
    )


_VOID_TAGS = frozenset(
    {
        "area",
        "base",
        "br",
        "col",
        "embed",
        "hr",
        "img",
        "input",
        "link",
        "meta",
        "param",
        "source",
        "track",
        "wbr",
    }
)


class _AmazonSearchParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.cards: list[dict[str, str]] = []
        self._card: dict[str, Any] | None = None
        self._depth = 0
        self._card_depth = 0
        self._title_depth = 0
        self._price_depth = 0
        self._title_parts: list[str] = []
        self._price_parts: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        values = dict(attrs)
        if tag not in _VOID_TAGS:
            self._depth += 1
        if (
            self._card is None
            and tag == "div"
            and values.get("data-component-type") == "s-search-result"
        ):
            asin = values.get("data-asin") or ""
            self._card = {"asin": asin}
            self._card_depth = self._depth
            self._title_parts = []
            self._price_parts = []
            self._title_depth = 0
            self._price_depth = 0
        elif self._card is not None:
            if tag == "h2" and not self._title_parts:
                self._title_depth = self._depth
            elif (
                tag == "span"
                and "a-offscreen" in (values.get("class") or "").split()
                and not self._price_parts
            ):
                self._price_depth = self._depth

    def handle_endtag(self, tag: str) -> None:
        if self._card is not None and tag not in _VOID_TAGS:
            if tag == "h2" and self._title_depth == self._depth:
                self._title_depth = 0
            elif tag == "span" and self._price_depth == self._depth:
                self._price_depth = 0
            if tag == "div" and self._card_depth == self._depth:
                title = " ".join("".join(self._title_parts).split())
                if title:
                    self.cards.append(
                        {
                            "asin": self._card["asin"],
                            "title": title,
                            "price": " ".join(self._price_parts).strip(),
                            "url": f"https://www.amazon.com/dp/{self._card['asin']}",
                        }
                    )
                self._card = None
        if tag not in _VOID_TAGS:
            self._depth = max(0, self._depth - 1)

    def handle_data(self, data: str) -> None:
        if self._card is not None:
            if self._title_depth:
                self._title_parts.append(data)
            if self._price_depth:
                self._price_parts.append(data)


_DOCUMENT_HEADERS = (
    Header(
        name=b"Accept",
        value=b"text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    ),
    Header(name=b"Accept-Language", value=b"en-US,en;q=0.9"),
)


def _amazon_search(query: str, transport: str) -> _DirectSearch:
    def read(exchange: Exchange) -> _Outcome:
        meta, html = decode_terminal(exchange.acquisition)
        summary = amazon_search_result_summary(html, meta)
        worked = summary.pop("worked")
        summary["listings"] = summary.pop("sample_listings")
        return _Outcome(summary, worked)

    opening: dict[str, JsonValue] = {}
    return _DirectSearch(
        marketplace="amazon",
        query=query,
        transport=transport,
        request=PreparedRequest(
            RequestPlan(
                url=f"https://www.amazon.com/s?k={quote_plus(query)}", headers=_DOCUMENT_HEADERS
            )
        ),
        read=read,
        setup=homepage_setup(
            RequestPlan(url="https://www.amazon.com/", headers=_DOCUMENT_HEADERS), opening
        ),
        opening_key="homepage",
        opening=opening,
    )


async def run_direct_amazon_search(
    *,
    query: str,
    cookies: list[dict[str, JsonValue]],
    network_path: tuple[str, ...] = DEFAULT_DECODO_MOBILE_NETWORK_PATH,
    stack_identifier: str = "ebay_anonymous",
    maximum_attempts: int = 3,
    in_memory: bool = False,
) -> dict[str, JsonValue]:
    return await _run_configured(
        lambda transport: _amazon_search(query, transport),
        cookies=cookies,
        network_path=network_path,
        stack_identifier=stack_identifier,
        maximum_attempts=maximum_attempts,
        in_memory=in_memory,
    )


def _reverb_search(query: str, transport: str) -> _DirectSearch:
    def read(exchange: Exchange) -> _Outcome:
        summary = reverb_search_result_summary(exchange.acquisition)
        worked = summary.pop("worked")
        summary["listings"] = summary.pop("sample_listings")
        return _Outcome(summary, worked)

    opening: dict[str, JsonValue] = {}
    return _DirectSearch(
        marketplace="reverb",
        query=query,
        transport=transport,
        request=PreparedRequest(
            RequestPlan(
                url=f"https://api.reverb.com/api/listings?query={quote_plus(query)}&per_page=20",
                headers=(
                    Header(name=b"Accept", value=b"application/hal+json"),
                    Header(name=b"Accept-Version", value=b"3.0"),
                    Header(name=b"Referer", value=b"https://reverb.com/"),
                ),
            )
        ),
        read=read,
        setup=homepage_setup(
            RequestPlan(url="https://reverb.com/", headers=_DOCUMENT_HEADERS), opening
        ),
        opening_key="homepage",
        opening=opening,
    )


async def run_direct_reverb_search(
    *,
    query: str,
    cookies: list[dict[str, JsonValue]],
    network_path: tuple[str, ...] = DEFAULT_DECODO_MOBILE_NETWORK_PATH,
    stack_identifier: str = "ebay_anonymous",
    maximum_attempts: int = 3,
    in_memory: bool = False,
) -> dict[str, JsonValue]:
    return await _run_configured(
        lambda transport: _reverb_search(query, transport),
        cookies=cookies,
        network_path=network_path,
        stack_identifier=stack_identifier,
        maximum_attempts=maximum_attempts,
        in_memory=in_memory,
    )


@asynccontextmanager
async def seeded_wreq_session(
    *,
    cookies: list[dict[str, JsonValue]],
    network_path: tuple[str, ...],
    stack_identifier: str,
    provider_session_factory: Callable[[], str],
    port_choice: Callable[[Any], int],
    session_duration_minutes: int,
) -> AsyncIterator[Any]:
    directories = user_directories()
    loaded = load_configuration(directories.configuration_file)
    settings, credential_source = decodo_settings(loaded, directories, network_path)
    settings = settings.model_copy(update={"session_duration_minutes": session_duration_minutes})
    _, _, transport_settings = decodo_wreq_stack_settings(loaded, directories, stack_identifier)

    def client_factory(*, proxy: wreq.Proxy, settings: Any, plan: RequestPlan) -> Any:
        client: Any = wreq_mod._default_client_factory(proxy=proxy, settings=settings, plan=plan)
        if client.cookie_jar is not None:
            seed_wreq_jar(client.cookie_jar, cookies)
        return client

    factory = ManagedDecodoWreqAcquirer(
        settings=settings,
        credential_source=credential_source,
        transport_settings=transport_settings,
        client_factory=client_factory,
        provider_session_factory=provider_session_factory,
        port_choice=port_choice,
    )

    def new_id() -> str:
        return str(uuid4())

    async with factory.session(new_id) as session:
        yield session


@asynccontextmanager
async def seeded_facebook_session(
    *,
    cookies: list[dict[str, JsonValue]],
    network_path: tuple[str, ...],
    provider_session_factory: Callable[[], str],
    port_choice: Callable[[Any], int],
    session_duration_minutes: int,
) -> AsyncIterator[Any]:
    directories = user_directories()
    loaded = load_configuration(directories.configuration_file)
    settings, credential_source = decodo_settings(loaded, directories, network_path)
    settings = settings.model_copy(update={"session_duration_minutes": session_duration_minutes})

    def client_factory(*, proxy: httpx.Proxy, verify: bool) -> httpx.AsyncClient:
        client = decodo_mod._default_client_factory(proxy=proxy, verify=verify)
        seed_httpx_cookies(client, cookies)
        return client

    manager = DecodoSessionManager(
        client_factory=client_factory,
        provider_session_factory=provider_session_factory,
        port_choice=port_choice,
    )

    def new_id() -> str:
        return str(uuid4())

    async with manager.open(
        settings=settings,
        credential_source=credential_source,
        new_identifier=new_id,
        target_authentication="seeded_cookie_session",
    ) as session:
        yield session


def ebay_search_result_summary(acq: Acquisition) -> dict[str, JsonValue]:
    meta, html = decode_terminal(acq)
    status_code = meta.get("status_code")
    result = extract_ebay_search(
        html, status_code=status_code if isinstance(status_code, int) else None
    )
    kind = result.response_classification.kind.value
    return {
        "status_code": status_code,
        "url": meta.get("url"),
        "classification": kind,
        "worked": kind in ("usable_results", "empty_results"),
        "listing_count": len(result.listing_occurrences),
        "sample_listings": [
            {
                "item_identifier": item.item_identifier,
                "title": item.title,
                "displayed_price": item.displayed_price,
            }
            for item in result.listing_occurrences[:5]
        ],
    }


def amazon_search_result_summary(html: str, meta: dict[str, JsonValue]) -> dict[str, JsonValue]:
    parser = _AmazonSearchParser()
    parser.feed(html)
    cards = parser.cards
    lowered = html.lower()
    status_code = meta.get("status_code")
    if "captchacharacters" in lowered or "automated access to amazon" in lowered:
        classification = "robot_check"
    elif isinstance(status_code, int) and status_code != 200:
        classification = "http_error"
    elif cards:
        classification = "usable_results"
    else:
        classification = "unrecognized"
    return {
        "status_code": status_code,
        "url": meta.get("url"),
        "classification": classification,
        "worked": classification == "usable_results",
        "listing_count": len(cards),
        "sample_listings": cards[:5],
    }


async def search_amazon_once(
    session: Any, query: str, routing: tuple[str, ...]
) -> dict[str, JsonValue]:
    def new_id() -> str:
        return str(uuid4())

    headers = (
        Header(
            name=b"Accept",
            value=b"text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        ),
        Header(name=b"Accept-Language", value=b"en-US,en;q=0.9"),
    )
    acq = await session.acquire(
        RequestPlan(
            url=f"https://www.amazon.com/s?k={quote_plus(query)}",
            headers=headers,
            routing=routing,
        ),
        new_id,
    )
    meta, html = decode_terminal(acq)
    return amazon_search_result_summary(html, meta)


async def search_reverb_once(
    session: Any, query: str, routing: tuple[str, ...]
) -> dict[str, JsonValue]:
    def new_id() -> str:
        return str(uuid4())

    headers = (
        Header(name=b"Accept", value=b"application/hal+json"),
        Header(name=b"Accept-Version", value=b"3.0"),
        Header(name=b"Referer", value=b"https://reverb.com/"),
    )
    acq = await session.acquire(
        RequestPlan(
            url=f"https://api.reverb.com/api/listings?query={quote_plus(query)}&per_page=20",
            headers=headers,
            routing=routing,
        ),
        new_id,
    )
    return reverb_search_result_summary(acq)


def reverb_search_result_summary(acq: Acquisition) -> dict[str, JsonValue]:
    meta, text = decode_terminal(acq)
    status_code = meta.get("status_code")
    data = json.loads(text) if status_code == 200 else {}
    listings = data.get("listings") if isinstance(data, dict) else None
    listings = listings if isinstance(listings, list) else []
    items: list[dict[str, JsonValue]] = []
    for entry in listings:
        if not isinstance(entry, dict):
            continue
        price = entry.get("price")
        links = entry.get("_links")
        items.append(
            {
                "id": entry.get("id"),
                "title": entry.get("title"),
                "price": price.get("display") if isinstance(price, dict) else None,
                "url": links.get("web", {}).get("href")
                if isinstance(links, dict) and isinstance(links.get("web"), dict)
                else None,
            }
        )
    classification = (
        "usable_results"
        if status_code == 200 and items
        else ("empty_results" if status_code == 200 else "http_error")
    )
    return {
        "status_code": status_code,
        "url": meta.get("url"),
        "classification": classification,
        "worked": status_code == 200,
        "total_reported": data.get("total") if isinstance(data, dict) else None,
        "listing_count": len(items),
        "sample_listings": items[:5],
    }


async def bootstrap_facebook_material(
    session: Any, routing: tuple[str, ...]
) -> tuple[dict[str, JsonValue], Any]:
    def new_id() -> str:
        return str(uuid4())

    headers = _chrome_navigation_headers()
    acq = await session.acquire(
        search_session_bootstrap_plan(routing=routing, navigation_headers=headers), new_id
    )
    meta, html = decode_terminal(acq)
    effective_url = meta.get("url")
    landing_class = classify_search_session_bootstrap_response(
        html, effective_url=effective_url if isinstance(effective_url, str) else ""
    )
    info: dict[str, JsonValue] = {
        "status_code": meta.get("status_code"),
        "url": meta.get("url"),
        "classification": landing_class.kind.value,
    }
    material = None
    if landing_class.kind is SearchSessionBootstrapResponseKind.MARKETPLACE_LANDING:
        extraction = extract_search_session_material(
            parse_json_blocks(html), acquisition_record_identifier=new_id()
        )
        material = extraction.material
    return info, material


async def search_facebook_once(
    session: Any,
    *,
    query: str,
    routing: tuple[str, ...],
    session_material: Any,
    request_number: int,
    location_identifier: str = DEFAULT_FACEBOOK_LOCATION_ID,
    radius_miles: int = 40,
) -> dict[str, JsonValue]:
    def new_id() -> str:
        return str(uuid4())

    headers = _chrome_navigation_headers()
    search_request = FacebookSearchRequest(
        query=query,
        location=SearchFacebookLocation(identifier=location_identifier),
        radius=SearchRadius(value=radius_miles, unit=SearchDistanceUnit.MILES),
    )
    search_bootstrap = search_bootstrap_plan(
        search_request, routing=routing, navigation_headers=headers
    )
    rd = search_route_definition_request(
        bootstrap_plan=search_bootstrap,
        navigation_headers=headers,
        session_material=session_material,
        request_number=request_number,
    )
    acq = await session.acquire_form(rd.plan, rd.form_fields, new_id)
    meta, body = decode_terminal(acq)
    extraction = extract_search_route_definition(
        body, acquisition_record_identifier=new_id(), requested_search=search_request
    )
    results_url = meta.get("url")
    cls = classify_search_route_definition_response(
        body,
        effective_url=results_url if isinstance(results_url, str) else "",
        extraction=extraction,
    )
    occurrences = extraction.page.listing_occurrences if extraction.page is not None else ()
    return {
        "status_code": meta.get("status_code"),
        "url": meta.get("url"),
        "classification": cls.kind.value,
        "worked": extraction.page is not None,
        "listing_count": len(occurrences),
        "sample_listings": [item.listing_identifier for item in occurrences[:5]],
    }
