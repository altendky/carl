"""Bounded artifact metadata resolves storage without unnecessary native probes."""

# Inspect real pooled readers and deliberately construct ambiguous storage rows.
# pyright: reportPrivateUsage=false

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, cast

import apsw.aio
import pytest

from carl._tests.test_artifact_read_bounds import _publish
from carl._tests.test_fair_discovery_native import _controller as _controller
from carl._tests.test_fair_discovery_native import anyio_backend as anyio_backend
from carl.io.sqlite import Database

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

pytestmark = pytest.mark.anyio
type Send = Callable[[object, Callable[[], object]], Awaitable[object]]


@pytest.mark.parametrize("external", (False, True))
@pytest.mark.parametrize("content", (b"", b"image\x00\xff"))
async def test_bounded_lookup_has_one_metadata_query_and_only_reads_inline_when_selected(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, external: bool, content: bytes
) -> None:
    handoffs = 0
    counting = False

    def wrap(original: Send) -> Send:
        async def send(controller: object, call: Callable[[], object]) -> object:
            nonlocal handoffs
            if counting:
                handoffs += 1
            return await original(controller, call)

        return send

    for controller in (apsw.aio.AnyIO, apsw.aio.Trio, apsw.aio.AsyncIO):
        monkeypatch.setattr(controller, "send", wrap(cast("Send", cast(object, controller.send))))
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        _ = await _publish(database, content=content, external=external)
        expected = await database.get_artifact("body")
        statements: list[str] = []

        def trace(_cursor: object, statement: str, _bindings: object) -> bool:
            if statement.lstrip().startswith("SELECT"):
                statements.append(statement)
            return True

        async with database._connections.reader() as connection:
            connection.set_exec_trace(trace)
            counting = True
            try:
                assert await database.get_artifact("body", maximum_bytes=len(content)) == expected
            finally:
                counting = False
                connection.set_exec_trace(None)
        assert len(statements) == (1 if external else 2)
        # Nested reader ownership adds one in_transaction property lookup.
        # The metadata/content queries themselves use two/four handoffs.
        assert handoffs == 1 + (2 if external else 4)
        assert "length(content.inline_bytes)" in statements[0]
        assert "UNION ALL" in statements[0]
        if not external:
            assert "representation_json, content.inline_bytes" in statements[1]


async def test_bounded_lookup_keeps_inline_precedence_when_external_storage_also_exists(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        _ = await _publish(database, content=b"inline", external=False)
        expected = await database.get_artifact("body")
        async with database._connections.writer() as connection:
            await connection.execute(
                """
                INSERT INTO external_artifacts
                SELECT object_id, sha256, size + 100, media_type,
                       representation_json, 'missing-external-file'
                FROM artifacts WHERE object_id = 'body'
                """
            )
        assert await database.get_artifact("body", maximum_bytes=6) == expected
        with pytest.raises(ValueError, match="maximum_bytes"):
            await database.get_artifact("body", maximum_bytes=5)


@pytest.mark.parametrize("failure_kind", ("missing", "oversized", "corrupt", "unknown"))
async def test_failed_bounded_external_read_releases_snapshot_with_traceback_retained(
    tmp_path: Path, failure_kind: str
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        path = await _publish(database, content=b"image", external=True)
        assert path is not None
        maximum_bytes = 5
        if failure_kind == "missing":
            path.unlink()
        elif failure_kind == "oversized":
            maximum_bytes = 4
        elif failure_kind == "corrupt":
            path.write_bytes(b"wrong")
        identifier = "absent" if failure_kind == "unknown" else "body"
        # Keep the exception and traceback alive while the writer checkpoints.
        with pytest.raises((KeyError, ValueError, OSError)) as failure:
            await database.get_artifact(identifier, maximum_bytes=maximum_bytes)
        async with database._connections.writer() as connection:
            await connection.execute(
                "UPDATE external_artifacts SET media_type='changed' WHERE object_id='body'"
            )
        cursor = await database._connections._writer.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        assert await cursor.fetchall() == [(0, 0, 0)]
        assert failure.value.__traceback__ is not None
