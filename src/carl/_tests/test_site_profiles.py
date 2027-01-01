import pytest

from carl.core.site_profiles import SITE_PROFILES, PageKind, ResponseView, Verdict


@pytest.mark.parametrize(
    ("site", "url", "expected"),
    (
        ("ebay", "https://www.ebay.com/", PageKind.HOME),
        ("ebay", "https://www.ebay.com/sch/i.html?_nkw=lens", PageKind.SEARCH),
        ("ebay", "https://www.ebay.com/itm/123", PageKind.ITEM),
        ("ebay", "https://www.ebay.com/help", PageKind.OTHER),
        ("facebook", "https://www.facebook.com/marketplace/", PageKind.HOME),
        ("facebook", "https://www.facebook.com/marketplace/1/search?query=x", PageKind.SEARCH),
        ("facebook", "https://www.facebook.com/ajax/route-definition/", PageKind.SEARCH),
        ("facebook", "https://www.facebook.com/marketplace/item/1/", PageKind.ITEM),
        ("amazon", "https://www.amazon.com/s?k=lens", PageKind.SEARCH),
        ("reverb", "https://api.reverb.com/api/listings?query=x", PageKind.SEARCH),
    ),
)
def test_page_kinds(site: str, url: str, expected: PageKind) -> None:
    assert SITE_PROFILES[site].page_kind(url) is expected


_EBAY = "https://www.ebay.com/sch/i.html"
_FACEBOOK = "https://www.facebook.com"


@pytest.mark.parametrize(
    ("site", "page", "status", "url", "text", "expected"),
    (
        ("ebay", PageKind.SEARCH, 200, _EBAY, '<a href="/itm/1">x</a>', Verdict.TYPICAL),
        ("ebay", PageKind.SEARCH, 200, _EBAY, "No exact matches found", Verdict.TYPICAL),
        (
            "ebay",
            PageKind.SEARCH,
            403,
            _EBAY,
            "<title>Error Page | eBay</title>",
            Verdict.CHALLENGED,
        ),
        (
            "ebay",
            PageKind.SEARCH,
            200,
            _EBAY,
            "<title>Pardon Our Interruption...</title>",
            Verdict.CHALLENGED,
        ),
        (
            "ebay",
            PageKind.SEARCH,
            200,
            "https://www.ebay.com/splashui/challenge?x=1",
            "",
            Verdict.CHALLENGED,
        ),
        ("ebay", PageKind.SEARCH, 429, _EBAY, "", Verdict.RATE_LIMITED),
        ("ebay", PageKind.SEARCH, 503, _EBAY, "", Verdict.SITE_ERROR),
        # A listing may quote the interruption page without being one.
        (
            "ebay",
            PageKind.SEARCH,
            200,
            _EBAY,
            '<title>x | eBay</title><a href="/itm/1">Pardon our interruption mug</a>',
            Verdict.TYPICAL,
        ),
        # A redesign must not look like a refusal.
        ("ebay", PageKind.SEARCH, 200, _EBAY, "<title>x | eBay</title>", Verdict.UNRECOGNIZED),
        (
            "facebook",
            PageKind.SEARCH,
            200,
            f"{_FACEBOOK}/checkpoint/1/",
            "",
            Verdict.CHALLENGED,
        ),
        ("facebook", PageKind.HOME, 200, f"{_FACEBOOK}/login/", "", Verdict.LOGIN_REQUIRED),
        ("facebook", PageKind.SEARCH, 200, f"{_FACEBOOK}/ajax/", "{}", Verdict.UNDETERMINED),
        (
            "amazon",
            PageKind.SEARCH,
            200,
            "https://www.amazon.com/s",
            '<form action="/errors/validateCaptcha"><input id="captchacharacters">',
            Verdict.CHALLENGED,
        ),
        (
            "reverb",
            PageKind.SEARCH,
            200,
            "https://api.reverb.com/api/listings",
            '{"total":0,"listings":[]}',
            Verdict.TYPICAL,
        ),
    ),
)
def test_assessments(
    site: str, page: PageKind, status: int, url: str, text: str, expected: Verdict
) -> None:
    assessment = SITE_PROFILES[site].assess(page, ResponseView(status, url, text))
    assert assessment.verdict is expected


def test_incomplete_response_without_a_match_is_undetermined() -> None:
    view = ResponseView(200, _EBAY, "<title>x | eBay</title>", complete=False)
    assert SITE_PROFILES["ebay"].assess(PageKind.SEARCH, view).verdict is Verdict.UNDETERMINED
