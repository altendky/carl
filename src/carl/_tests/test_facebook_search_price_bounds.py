"""Provider recommendations retain evidence without escaping requested price bounds."""

import json
from decimal import Decimal

import pytest

from carl._tests.test_facebook_search_workers import _feed, _route_definition
from carl._tests.test_facebook_work import _payload
from carl.core.facebook_search_protocol import (
    SearchProtocolIssueKind,
    extract_search_route_definition,
    traversal_page_facts,
)
from carl.core.facebook_work import SearchPriceRange


def _body(
    prices: tuple[dict[str, object] | None, ...], *, parameters: dict[str, object] | None = None
) -> str:
    frames = [
        json.loads(line.removeprefix("for (;;);"))
        for line in _route_definition().decode().splitlines()
    ]
    feed = json.loads(
        json.dumps(
            _feed(
                ids=tuple(str(index) for index in range(1, len(prices) + 1)),
                cursor="next",
                has_next_page=True,
            )
        )
    )
    for edge, price in zip(feed["edges"], prices, strict=True):
        if price is not None:
            edge["node"]["listing"]["listing_price"] = price
    frames[1]["result"]["result"]["data"]["marketplace_search"]["feed_units"] = feed
    if parameters is not None:
        frames[0]["preloaders"][0]["variables"]["params"]["browse_request_params"] = parameters
    return "\n".join("for (;;);" + json.dumps(frame) for frame in frames)


def _request():
    return _payload().request.model_copy(
        update={
            "price": SearchPriceRange(
                currency="USD", minimum=Decimal("100"), maximum=Decimal("400")
            )
        }
    )


def test_price_guard_accepts_inclusive_bounds_and_retains_excluded_original_cards() -> None:
    body = _body(
        (
            {"amount": "100", "currency": "USD"},
            {"amount": "400", "currency": "USD"},
            {"amount": "99.99", "currency": "USD"},
            {"amount": "400.01", "currency": "USD"},
            {"amount": "500"},
            {"amount": "250"},
            {"amount": "200", "currency": "CAD"},
            {"amount": "negotiable", "currency": "USD"},
            None,
        )
    )
    extraction = extract_search_route_definition(
        body, acquisition_record_identifier="paid", requested_search=_request()
    )
    assert extraction.page is not None
    assert tuple(item.listing_identifier for item in extraction.page.listing_occurrences) == (
        "1",
        "2",
        "6",
        "8",
        "9",
    )
    assert [(item.original["id"], item.reason) for item in extraction.page.ignored_edges] == [
        ("3", "listing_price_outside_requested_range"),
        ("4", "listing_price_outside_requested_range"),
        ("5", "listing_price_outside_requested_range"),
        ("7", "listing_currency_mismatch"),
    ]
    assert extraction.page.ignored_edges[2].original["listing_price"] == {"amount": "500"}
    assert extraction.page.listing_occurrences[2].original["listing_price"] == {"amount": "250"}
    issues = {issue.kind: issue.occurrence_count for issue in extraction.issues}
    assert issues[SearchProtocolIssueKind.LISTING_PRICE_OUTSIDE_REQUESTED_RANGE] == 3
    assert issues[SearchProtocolIssueKind.LISTING_CURRENCY_MISMATCH] == 1
    assert issues[SearchProtocolIssueKind.LISTING_PRICE_UNAVAILABLE] == 2
    assert issues[SearchProtocolIssueKind.LISTING_CURRENCY_UNAVAILABLE] == 3
    # The unmodified paid frames still contain every listing, including excluded cards.
    assert (
        len(
            json.loads(json.dumps(extraction.frames[1].value))["result"]["result"]["data"][
                "marketplace_search"
            ]["feed_units"]["edges"]
        )
        == 9
    )
    facts = traversal_page_facts(
        extraction.page,
        interval_elapsed_duration_ns=0,
        transferred_bytes=123,
        decoded_body_bytes=456,
    )
    assert facts.listing_identifiers == ("1", "2", "6", "8", "9")
    assert (
        facts.has_next_page and facts.transferred_bytes == 123 and facts.decoded_body_bytes == 456
    )


@pytest.mark.parametrize("amount", (True, "NaN", "Infinity", "-Infinity", "ask", {}, None))
def test_unknown_price_is_retained_and_marked_unverified(amount: object) -> None:
    extraction = extract_search_route_definition(
        _body(({"amount": amount, "currency": "USD"},)),
        acquisition_record_identifier="paid",
        requested_search=_request(),
    )
    assert extraction.page is not None and len(extraction.page.listing_occurrences) == 1
    assert [issue.kind for issue in extraction.issues] == [
        SearchProtocolIssueKind.LISTING_PRICE_UNAVAILABLE
    ]


@pytest.mark.parametrize(
    ("parameters", "mismatch"),
    (
        ({"filter_price_lower_bound": 10000, "filter_price_upper_bound": 40000}, False),
        ({"filter_price_lower_bound": "10000", "filter_price_upper_bound": "40000"}, False),
        ({"filter_price_upper_bound": 400}, True),
        ({"filter_price_upper_bound": None}, True),
        ({"filter_price_lower_bound": 0, "filter_price_upper_bound": 80000}, True),
        ({"filter_radius_km": 97}, False),
    ),
)
def test_applied_price_metadata_uses_cents_without_claiming_missing_fields_match(
    parameters: dict[str, object], mismatch: bool
) -> None:
    extraction = extract_search_route_definition(
        _body(({"amount": "250", "currency": "USD"},), parameters=parameters),
        acquisition_record_identifier="paid",
        requested_search=_request(),
    )
    assert (
        SearchProtocolIssueKind.APPLIED_PRICE_BOUNDS_MISMATCH
        in {issue.kind for issue in extraction.issues}
    ) is mismatch
    assert extraction.page is not None and len(extraction.page.listing_occurrences) == 1


def test_filter_diagnostics_are_bounded_and_legacy_extraction_remains_available() -> None:
    body = _body(tuple({"amount": "500", "currency": "USD"} for _ in range(1000)))
    guarded = extract_search_route_definition(
        body, acquisition_record_identifier="paid", requested_search=_request()
    )
    assert guarded.page is not None and len(guarded.page.listing_occurrences) == 0
    assert len(guarded.page.ignored_edges) == 1000
    assert len(guarded.issues) == 1 and guarded.issues[0].occurrence_count == 1000
    historical = extract_search_route_definition(body, acquisition_record_identifier="paid")
    assert historical.page is not None and len(historical.page.listing_occurrences) == 1000
