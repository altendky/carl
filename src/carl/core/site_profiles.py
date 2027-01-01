"""Site URL forms and cheap response checks used to judge network session health.

These checks ask whether a session still works, not what a page means. Extraction
and its detailed classifiers stay with the source adapters.
"""

import re
from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Protocol
from urllib.parse import urlsplit

from carl.core.facebook_search_protocol import (
    SearchSessionBootstrapResponseKind,
    classify_search_session_bootstrap_response,
)
from carl.core.models import JsonStringEnumeration, StrictModel


class PageKind(JsonStringEnumeration):
    HOME = "home"
    SEARCH = "search"
    ITEM = "item"
    OTHER = "other"


class Verdict(JsonStringEnumeration):
    TYPICAL = "typical"
    CHALLENGED = "challenged"
    LOGIN_REQUIRED = "login_required"
    RATE_LIMITED = "rate_limited"
    SITE_ERROR = "site_error"
    # Examined fully without a match. A redesign must not look like a challenge.
    UNRECOGNIZED = "unrecognized"
    # Not examined far enough to say; a caller may report something better.
    UNDETERMINED = "undetermined"
    TRANSPORT_FAILED = "transport_failed"
    PROVIDER_REFUSED = "provider_refused"


REFUSED_VERDICTS = frozenset({Verdict.CHALLENGED, Verdict.LOGIN_REQUIRED, Verdict.RATE_LIMITED})


class Assessment(StrictModel):
    """What one response says about its session. Evidence is fixed tags, never page text."""

    verdict: Verdict
    evidence: tuple[str, ...] = ()
    assessor: str


@dataclass(frozen=True, slots=True)
class ResponseView:
    status_code: int | None
    effective_url: str
    text: str
    complete: bool = True


class SiteProfile(Protocol):
    @property
    def site(self) -> str: ...

    def page_kind(self, url: str) -> PageKind: ...

    def assess(self, page: PageKind, response: ResponseView) -> Assessment: ...


_TITLE = re.compile(r"<title[^>]*>(.*?)</title>", re.IGNORECASE | re.DOTALL)


def _title(text: str) -> str:
    match = _TITLE.search(text[:65_536])
    return "" if match is None else " ".join(match[1].split()).casefold()


def _path(url: str) -> str:
    try:
        return urlsplit(url).path.casefold()
    except ValueError:
        return ""


def _host(url: str) -> str:
    try:
        return (urlsplit(url).hostname or "").casefold()
    except ValueError:
        return ""


def _by_status(assessor: str, response: ResponseView) -> Assessment | None:
    """Fallback for non-success statuses once site-specific signals have been tried."""

    status = response.status_code
    if status is None or status == 200:
        return None
    if status in {401, 403}:
        verdict = Verdict.CHALLENGED
    elif status == 429:
        verdict = Verdict.RATE_LIMITED
    elif status >= 500:
        verdict = Verdict.SITE_ERROR
    else:
        verdict = Verdict.UNRECOGNIZED
    return Assessment(verdict=verdict, evidence=(f"http_status_{status}",), assessor=assessor)


def _no_match(assessor: str, response: ResponseView) -> Assessment:
    return Assessment(
        verdict=Verdict.UNRECOGNIZED if response.complete else Verdict.UNDETERMINED,
        evidence=("expected_content_absent",),
        assessor=assessor,
    )


@dataclass(frozen=True, slots=True)
class EbayProfile:
    site: str = "ebay"
    assessor: str = "ebay_profile_1"

    def page_kind(self, url: str) -> PageKind:
        path = _path(url)
        if path in {"", "/"}:
            return PageKind.HOME
        if path.startswith("/sch/"):
            return PageKind.SEARCH
        if path.startswith("/itm/"):
            return PageKind.ITEM
        return PageKind.OTHER

    def assess(self, page: PageKind, response: ResponseView) -> Assessment:
        def result(verdict: Verdict, evidence: str) -> Assessment:
            return Assessment(verdict=verdict, evidence=(evidence,), assessor=self.assessor)

        path, title = _path(response.effective_url), _title(response.text)
        if path.startswith("/splashui/"):
            return result(Verdict.CHALLENGED, "challenge_url")
        if _host(response.effective_url) == "signin.ebay.com":
            return result(Verdict.LOGIN_REQUIRED, "login_url")
        if title.startswith("pardon our interruption"):
            return result(Verdict.CHALLENGED, "interruption_page")
        if title.startswith("error page") and response.status_code == 403:
            return result(Verdict.CHALLENGED, "blocked_error_page")
        by_status = _by_status(self.assessor, response)
        if by_status is not None:
            return by_status
        if page is PageKind.HOME:
            if "ebay" in title and not title.startswith("error page"):
                return result(Verdict.TYPICAL, "homepage_title")
        elif page is PageKind.ITEM:
            if path.startswith("/itm/") and "x-item-title" in response.text:
                return result(Verdict.TYPICAL, "item_title")
        elif page is PageKind.SEARCH:
            if "/itm/" in response.text:
                return result(Verdict.TYPICAL, "item_links")
            if "no exact matches found" in response.text.casefold():
                return result(Verdict.TYPICAL, "empty_results")
        else:
            return result(Verdict.UNDETERMINED, "page_kind_not_profiled")
        return _no_match(self.assessor, response)


_FACEBOOK_LANDING_VERDICTS: Mapping[SearchSessionBootstrapResponseKind, Verdict] = MappingProxyType(
    {
        SearchSessionBootstrapResponseKind.MARKETPLACE_LANDING: Verdict.TYPICAL,
        SearchSessionBootstrapResponseKind.BOT_CHALLENGE: Verdict.CHALLENGED,
        SearchSessionBootstrapResponseKind.LOGIN_PAGE: Verdict.LOGIN_REQUIRED,
        SearchSessionBootstrapResponseKind.GENERIC_ERROR_PAGE: Verdict.SITE_ERROR,
        SearchSessionBootstrapResponseKind.UNRECOGNIZED: Verdict.UNRECOGNIZED,
    }
)


@dataclass(frozen=True, slots=True)
class FacebookProfile:
    site: str = "facebook"
    assessor: str = "facebook_profile_1"

    def page_kind(self, url: str) -> PageKind:
        path = _path(url).rstrip("/")
        if path == "/marketplace":
            return PageKind.HOME
        if path.startswith("/marketplace/item/"):
            return PageKind.ITEM
        if path in {"/ajax/route-definition", "/api/graphql"} or (
            path.startswith("/marketplace/") and path.endswith("/search")
        ):
            return PageKind.SEARCH
        return PageKind.OTHER

    def assess(self, page: PageKind, response: ResponseView) -> Assessment:
        def result(verdict: Verdict, *evidence: str) -> Assessment:
            return Assessment(verdict=verdict, evidence=evidence, assessor=self.assessor)

        path = _path(response.effective_url)
        if "/checkpoint/" in path:
            return result(Verdict.CHALLENGED, "checkpoint_url")
        if "/login" in path:
            return result(Verdict.LOGIN_REQUIRED, "login_url")
        by_status = _by_status(self.assessor, response)
        if by_status is not None:
            return by_status
        if page is PageKind.HOME:
            landing = classify_search_session_bootstrap_response(
                response.text, effective_url=response.effective_url
            )
            return result(_FACEBOOK_LANDING_VERDICTS[landing.kind], *landing.evidence)
        if page is PageKind.SEARCH and "marketplace_search" in response.text:
            return result(Verdict.TYPICAL, "search_payload")
        # Protocol responses need the full parser before blaming the session.
        return result(Verdict.UNDETERMINED, "payload_not_parsed")


@dataclass(frozen=True, slots=True)
class AmazonProfile:
    site: str = "amazon"
    assessor: str = "amazon_profile_1"

    def page_kind(self, url: str) -> PageKind:
        path = _path(url)
        if path in {"", "/"}:
            return PageKind.HOME
        if path == "/s":
            return PageKind.SEARCH
        return PageKind.ITEM if "/dp/" in path else PageKind.OTHER

    def assess(self, page: PageKind, response: ResponseView) -> Assessment:
        def result(verdict: Verdict, evidence: str) -> Assessment:
            return Assessment(verdict=verdict, evidence=(evidence,), assessor=self.assessor)

        if page is PageKind.SEARCH and "s-search-result" in response.text:
            return result(Verdict.TYPICAL, "result_cards")
        folded = response.text.casefold()
        if "captchacharacters" in folded or "automated access to amazon" in folded:
            return result(Verdict.CHALLENGED, "robot_check")
        by_status = _by_status(self.assessor, response)
        if by_status is not None:
            return by_status
        if page is PageKind.HOME and "amazon" in _title(response.text):
            return result(Verdict.TYPICAL, "homepage_title")
        return _no_match(self.assessor, response)


@dataclass(frozen=True, slots=True)
class ReverbProfile:
    site: str = "reverb"
    assessor: str = "reverb_profile_1"

    def page_kind(self, url: str) -> PageKind:
        path = _path(url).rstrip("/")
        if path == "":
            return PageKind.HOME
        if path in {"/api/listings", "/marketplace"}:
            return PageKind.SEARCH
        return PageKind.ITEM if path.startswith("/item/") else PageKind.OTHER

    def assess(self, page: PageKind, response: ResponseView) -> Assessment:
        by_status = _by_status(self.assessor, response)
        if by_status is not None:
            return by_status
        expected = '"listings"' if page is PageKind.SEARCH else "reverb"
        if expected in response.text.casefold():
            return Assessment(
                verdict=Verdict.TYPICAL, evidence=("expected_content",), assessor=self.assessor
            )
        return _no_match(self.assessor, response)


SITE_PROFILES: Mapping[str, SiteProfile] = MappingProxyType(
    {
        profile.site: profile
        for profile in (EbayProfile(), FacebookProfile(), AmazonProfile(), ReverbProfile())
    }
)
