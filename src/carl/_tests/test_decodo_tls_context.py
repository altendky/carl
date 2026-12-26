"""Verified TLS policy is reusable while Decodo client sessions stay separate."""

# Inspect the actual transport configuration without contacting a proxy.
# pyright: reportPrivateUsage=false

from __future__ import annotations

import ssl
from collections.abc import Iterator
from pathlib import Path
from typing import cast

import httpx
import pytest

from carl.io import decodo

pytestmark = pytest.mark.anyio


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


@pytest.fixture(autouse=True)
def _fresh_verified_context_cache() -> Iterator[None]:
    cached = getattr(decodo, "_verified_ssl_context", None)
    if cached is not None:
        cached.cache_clear()
    try:
        yield
    finally:
        if cached is not None:
            cached.cache_clear()


def _origin_transport(client: httpx.AsyncClient) -> httpx.AsyncHTTPTransport:
    return cast(
        httpx.AsyncHTTPTransport,
        client._transport_for_url(httpx.URL("https://origin.invalid/image")),
    )


def _context(transport: httpx.AsyncHTTPTransport) -> ssl.SSLContext:
    context = transport._pool._ssl_context
    assert isinstance(context, ssl.SSLContext)
    return context


async def test_default_clients_load_one_verified_store_and_keep_sessions_separate(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    loads: list[tuple[str | None, str | None]] = []
    original = ssl.create_default_context

    def counted(
        purpose: ssl.Purpose = ssl.Purpose.SERVER_AUTH,
        *,
        cafile: str | None = None,
        capath: str | None = None,
        cadata: str | bytes | None = None,
    ) -> ssl.SSLContext:
        loads.append((cafile, capath))
        return original(purpose, cafile=cafile, capath=capath, cadata=cadata)

    # The factory's trust_env=False policy must survive context reuse.
    monkeypatch.setenv("SSL_CERT_FILE", str(tmp_path / "missing-env-ca.pem"))
    monkeypatch.setenv("SSL_CERT_DIR", str(tmp_path / "missing-env-ca-directory"))
    monkeypatch.setattr(ssl, "create_default_context", counted)
    async with (
        decodo._default_client_factory(
            proxy=httpx.Proxy("http://proxy-one.invalid:7000", auth=("one", "test-password")),
            verify=True,
        ) as first,
        decodo._default_client_factory(
            proxy=httpx.Proxy("http://proxy-two.invalid:7001", auth=("two", "test-password")),
            verify=True,
        ) as second,
    ):
        assert len(loads) == 1
        assert loads[0][0] is not None and loads[0][1] is None
        assert first is not second
        first_transport, second_transport = _origin_transport(first), _origin_transport(second)
        assert first_transport is not second_transport
        assert first_transport._pool is not second_transport._pool
        context = _context(first_transport)
        assert context is _context(second_transport)
        assert context is _context(cast(httpx.AsyncHTTPTransport, first._transport))
        assert context is _context(cast(httpx.AsyncHTTPTransport, second._transport))
        assert context.verify_mode == ssl.CERT_REQUIRED and context.check_hostname
        first.cookies.set("guest", "first-session")
        second.cookies.set("guest", "second-session")
        assert first.cookies.get("guest") == "first-session"
        assert second.cookies.get("guest") == "second-session"


async def test_explicit_false_keeps_its_original_unverified_configuration(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def unexpected_verified_context() -> ssl.SSLContext:
        raise AssertionError("verify=False must not reuse a verified context")

    monkeypatch.setattr(decodo, "_verified_ssl_context", unexpected_verified_context)
    async with decodo._default_client_factory(
        proxy=httpx.Proxy("http://proxy.invalid:7000"), verify=False
    ) as client:
        context = _context(_origin_transport(client))
        assert context.verify_mode == ssl.CERT_NONE and not context.check_hostname
