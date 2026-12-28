"""Artifact SQL coalesces without weakening bounds, snapshots, or reader cleanup."""

# Synthetic evidence exercises actual pooled readers and native cancellation.
# pyright: reportPrivateUsage=false

from __future__ import annotations

import threading
from collections.abc import Awaitable, Callable
from contextlib import closing
from pathlib import Path
from typing import TYPE_CHECKING, cast

import anyio
import apsw
import apsw.aio
import pytest

import carl.io.sqlite as sqlite
from carl._tests.test_artifact_read_bounds import _publish
from carl._tests.test_fair_discovery_native import _controller as _controller
from carl._tests.test_fair_discovery_native import anyio_backend as anyio_backend
from carl.io import artifact_reads
from carl.io.sqlite import Database

if TYPE_CHECKING:
    from carl.core.models import JsonValue
    from carl.io.artifact_reads import ArtifactRow

pytestmark = pytest.mark.anyio
type Send = Callable[[object, Callable[[], object]], Awaitable[object]]
type ArtifactRows = tuple[ArtifactRow | None, ArtifactRow | None]


@pytest.mark.parametrize("external", (False, True))
@pytest.mark.parametrize("bounded", (False, True))
async def test_full_artifact_read_uses_one_native_sql_callback_and_one_total_handoff(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, external: bool, bounded: bool
) -> None:
    counting = False
    handoffs = 0
    native_threads: list[int] = []

    def wrap(original: Send) -> Send:
        async def send(controller: object, call: Callable[[], object]) -> object:
            nonlocal handoffs
            if counting:
                handoffs += 1
            return await original(controller, call)

        return send

    for controller in (apsw.aio.AnyIO, apsw.aio.Trio, apsw.aio.AsyncIO):
        monkeypatch.setattr(controller, "send", wrap(cast("Send", cast(object, controller.send))))
    original_read = artifact_reads.read_artifact_rows

    def read(
        connection: apsw.Connection, identifier: str, maximum_bytes: int | None
    ) -> ArtifactRows:
        native_threads.append(threading.get_native_id())
        assert connection.execute("PRAGMA query_only").fetchall() == [(1,)]
        return original_read(connection, identifier, maximum_bytes)

    monkeypatch.setattr(artifact_reads, "read_artifact_rows", read)
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        _ = await _publish(database, content=b"image", external=external)
        counting = True
        try:
            metadata, value = await database.get_artifact(
                "body", maximum_bytes=5 if bounded else None
            )
        finally:
            counting = False
        assert value == b"image" and metadata["size"] == 5
        assert metadata["storage"] == (
            {"backend": "filesystem", "locator": "body.bin"} if external else {"backend": "sqlite"}
        )
        # Snapshot inspection, entry, SQL, and exit share the native callback.
        assert handoffs == 1
        assert len(native_threads) == 1 and native_threads[0] != threading.get_native_id()


async def test_native_bounds_and_blob_reads_keep_one_snapshot_across_concurrent_writer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    metadata_read, release = threading.Event(), threading.Event()
    original_row = artifact_reads._row

    def row(
        connection: apsw.Connection, statement: str, bindings: tuple[str, ...]
    ) -> ArtifactRow | None:
        result = original_row(connection, statement, bindings)
        if "length(content.inline_bytes)" in statement:
            metadata_read.set()
            assert release.wait(3)
        return result

    monkeypatch.setattr(artifact_reads, "_row", row)
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        _ = await _publish(database, content=b"image", external=False)
        values: list[bytes] = []

        async def read() -> None:
            values.append((await database.get_artifact("body", maximum_bytes=5))[1])

        async with anyio.create_task_group() as tasks:
            try:
                tasks.start_soon(read)
                with anyio.fail_after(2):
                    while not metadata_read.is_set():
                        await anyio.sleep(0.001)
                async with database._connections.writer() as connection:
                    # Same length preserves the SQL CHECK; the later snapshot
                    # must reject this deliberately damaged content by its hash.
                    _ = await connection.execute("UPDATE content SET inline_bytes=?", (b"other",))
            finally:
                release.set()
        assert values == [b"image"]
        with pytest.raises(ValueError, match="integrity verification"):
            await database.get_artifact("body")


async def test_native_artifact_read_joins_outer_writer_and_does_not_commit_it(
    tmp_path: Path,
) -> None:
    path = tmp_path / "carl.sqlite3"
    async with Database.managed(path, initialize=True) as database:
        _ = await _publish(database, content=b"image", external=False)
        with pytest.raises(ValueError, match="rollback outer"):
            async with database.transaction():
                async with database._connections.writer_maybe_transaction() as connection:
                    _ = await connection.execute("UPDATE artifacts SET media_type='uncommitted'")
                metadata, value = await database.get_artifact("body", maximum_bytes=5)
                assert metadata["media_type"] == "uncommitted" and value == b"image"
                assert (
                    anyio.get_current_task().id
                    not in database._connections._reader_by_task_identifier
                )
                with closing(
                    apsw.Connection(str(path), flags=apsw.SQLITE_OPEN_READONLY)
                ) as observer:
                    assert observer.execute("SELECT media_type FROM artifacts").fetchall() == [
                        ("image/png",)
                    ]
                raise ValueError("rollback outer")
        assert (await database.get_artifact("body"))[0]["media_type"] == "image/png"


async def test_cancelled_native_read_drains_before_pool_transfer_and_releases_snapshot(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    started, release, finished = threading.Event(), threading.Event(), threading.Event()
    entered = anyio.Event()
    scopes: list[anyio.CancelScope] = []
    calls = 0
    original = artifact_reads.read_artifact_rows

    def read(
        connection: apsw.Connection, identifier: str, maximum_bytes: int | None
    ) -> ArtifactRows:
        nonlocal calls
        result = original(connection, identifier, maximum_bytes)
        calls += 1
        if calls == 1:
            try:
                started.set()
                assert release.wait(3)
            finally:
                finished.set()
        return result

    monkeypatch.setattr(artifact_reads, "read_artifact_rows", read)
    async with Database.managed(
        tmp_path / "carl.sqlite3", initialize=True, reader_count=1
    ) as database:
        _ = await _publish(database, content=b"image", external=False)

        async def owner() -> None:
            with anyio.CancelScope() as scope:
                scopes.append(scope)
                _ = await database.get_artifact("body", maximum_bytes=5)

        async def contender() -> None:
            assert (await database.get_artifact("body"))[1] == b"image"
            assert finished.is_set()
            entered.set()

        async with anyio.create_task_group() as tasks:
            try:
                tasks.start_soon(owner)
                with anyio.fail_after(2):
                    while not started.is_set():
                        await anyio.sleep(0.001)
                scopes[0].cancel()
                tasks.start_soon(contender)
                await anyio.sleep(0.02)
                assert not entered.is_set()
            finally:
                release.set()
            with anyio.fail_after(2):
                await entered.wait()
        cursor = await database._connections._writer.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        assert await cursor.fetchall() == [(0, 0, 0)]


async def test_external_artifact_io_happens_after_own_pooled_reader_is_returned(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    original = sqlite._read_external_artifact
    own_task = anyio.get_current_task().id
    calls = 0
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        _ = await _publish(database, content=b"image", external=True)

        def read(
            path: Path, locator: str, sha256: str, size: int, maximum_bytes: int | None
        ) -> tuple[Path, bytes]:
            nonlocal calls
            calls += 1
            assert own_task not in database._connections._reader_by_task_identifier
            return original(path, locator, sha256, size, maximum_bytes)

        monkeypatch.setattr(sqlite, "_read_external_artifact", read)
        metadata, value = await database.get_artifact("body", maximum_bytes=5)
        assert value == b"image"
        assert cast("dict[str, JsonValue]", metadata["storage"])["backend"] == "filesystem"
        assert calls == 1
