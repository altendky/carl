import json
from pathlib import Path

import httpx
import pytest

from carl.io.direct_search import (
    _AmazonSearchParser,
    load_cookie_snapshot,
    seed_httpx_cookies,
)


def test_load_cookie_snapshot_accepts_capture_and_bare_array(tmp_path: Path) -> None:
    cookie = {
        "name": "sid",
        "value": "abc",
        "domain": ".example.com",
        "path": "/",
        "secure": True,
        "httpOnly": True,
        "session": True,
    }
    capture = tmp_path / "capture.json"
    capture.write_text(json.dumps({"cookies": [cookie]}), encoding="utf-8")
    bare = tmp_path / "bare.json"
    bare.write_text(json.dumps([cookie]), encoding="utf-8")

    assert load_cookie_snapshot(capture) == load_cookie_snapshot(bare)
    loaded = load_cookie_snapshot(capture)
    assert loaded[0]["value"] == "abc"
    assert loaded[0]["http_only"] is True


def test_load_cookie_snapshot_rejects_metadata_only_cookies(tmp_path: Path) -> None:
    path = tmp_path / "metadata.json"
    path.write_text(
        json.dumps([{"name": "sid", "domain": ".example.com", "path": "/"}]),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="values required"):
        load_cookie_snapshot(path)


def test_seed_httpx_cookies_sends_matching_domain_cookies() -> None:
    async def run() -> httpx.AsyncClient:
        client = httpx.AsyncClient()
        seed_httpx_cookies(
            client,
            [
                {
                    "name": "c_user",
                    "value": "123",
                    "domain": ".facebook.com",
                    "path": "/",
                    "secure": True,
                    "http_only": True,
                    "session": True,
                    "expirationDate": None,
                },
                {
                    "name": "other",
                    "value": "x",
                    "domain": ".ebay.com",
                    "path": "/",
                    "secure": True,
                    "http_only": False,
                    "session": True,
                    "expirationDate": None,
                },
            ],
        )
        return client

    import anyio

    async def check() -> None:
        client = await run()
        try:
            request = httpx.Request("GET", "https://www.facebook.com/marketplace/")
            client.cookies.set_cookie_header(request)
            assert request.headers["cookie"] == "c_user=123"
        finally:
            await client.aclose()

    anyio.run(check)


def test_amazon_parser_extracts_cards() -> None:
    html = (
        '<div data-asin="B012345678" data-component-type="s-search-result">'
        '<div><h2 class="a-size-medium"><span>10x42 Binoculars</span></h2>'
        '<span class="a-price"><span class="a-offscreen">$49.99</span></span></div>'
        "</div>"
        '<div data-asin="B087654321" data-component-type="s-search-result">'
        "<h2><span>Nikon Binoculars</span></h2></div>"
    )
    parser = _AmazonSearchParser()
    parser.feed(html)
    assert parser.cards == [
        {
            "asin": "B012345678",
            "title": "10x42 Binoculars",
            "price": "$49.99",
            "url": "https://www.amazon.com/dp/B012345678",
        },
        {
            "asin": "B087654321",
            "title": "Nikon Binoculars",
            "price": "",
            "url": "https://www.amazon.com/dp/B087654321",
        },
    ]
