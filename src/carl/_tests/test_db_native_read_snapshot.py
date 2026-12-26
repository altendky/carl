"""Single-callback reads retain snapshot ownership and drain before pool reuse."""

# Native boundary fault injection intentionally checks the actual connection pool.
# pyright: reportPrivateUsage=false

from __future__ import annotations

import threading
from collections.abc import Callable
from pathlib import Path

import anyio
import apsw
import pytest

import carl.io.db as db_module
from carl._tests.test_db_contention import _create
from carl._tests.test_fair_discovery_native import _controller as _controller
from carl._tests.test_fair_discovery_native import anyio_backend as anyio_backend
from carl.io.db import DatabaseConnections, DatabaseWrapperError, ReaderPoolClosedError

pytestmark = pytest.mark.anyio


def _values(connection: apsw.Connection) -> tuple[int, ...]:
    return tuple(row[0] for row in connection.execute("SELECT value FROM counter"))


async def test_native_read_joins_existing_reader_snapshot(tmp_path: Path) -> None:
    async with DatabaseConnections.managed(tmp_path / "database.sqlite3") as database:
        await _create(database)
        async with database.writer() as writer:
            _ = await writer.execute("INSERT INTO counter VALUES (1)")
        async with database.reader() as reader:
            assert await database.run_read(_values) == (1,)

            async def write() -> None:
                async with database.writer() as writer:
                    _ = await writer.execute("INSERT INTO counter VALUES (2)")

            async with anyio.create_task_group() as tasks:
                tasks.start_soon(write)
            assert await database.run_read(_values) == (1,)
            assert await reader.in_transaction
        assert await database.run_read(_values) == (1, 2)


async def test_read_callback_failure_releases_only_its_own_snapshot(tmp_path: Path) -> None:
    async with DatabaseConnections.managed(tmp_path / "database.sqlite3") as database:
        await _create(database)

        def fail(connection: apsw.Connection) -> None:
            assert _values(connection) == ()
            raise ValueError("read failed")

        with pytest.raises(ValueError, match="read failed"):
            await database.run_read(fail)
        assert not database._closed
        assert await database.run_read(_values) == ()
        async with database.writer() as writer:
            with pytest.raises(ValueError, match="read failed"):
                await database.run_read(fail)
            assert await writer.in_transaction
            _ = await writer.execute("INSERT INTO counter VALUES (1)")
        assert await database.run_read(_values) == (1,)


@pytest.mark.parametrize("statement", ("BEGIN", "COMMIT"))
async def test_owned_read_transaction_fault_restores_proven_state(
    tmp_path: Path, statement: str
) -> None:
    async with DatabaseConnections.managed(tmp_path / "database.sqlite3") as database:
        await _create(database)

        def authorize(
            action: int,
            first: str | None,
            _second: str | None,
            _db: str | None,
            _source: str | None,
        ) -> int:
            return (
                apsw.SQLITE_DENY
                if action == apsw.SQLITE_TRANSACTION and first == statement
                else apsw.SQLITE_OK
            )

        # Configure every pooled connection; the pool's return order is immaterial.
        for connection in database._readers:
            await connection.set_authorizer(authorize)
        with pytest.raises(apsw.AuthError):
            await database.run_read(_values)
        assert not database._closed
        for connection in database._readers:
            assert not await connection.in_transaction
            await connection.set_authorizer(None)
        assert await database.run_read(_values) == ()


async def test_query_only_is_preserved_by_native_snapshot(tmp_path: Path) -> None:
    async with DatabaseConnections.managed(tmp_path / "database.sqlite3") as database:
        await _create(database)

        def forbidden(connection: apsw.Connection) -> None:
            _ = connection.execute("INSERT INTO counter VALUES (1)")

        with pytest.raises(apsw.ReadOnlyError):
            await database.run_read(forbidden)
        assert not database._closed
        assert await database.run_read(_values) == ()


async def test_partial_native_read_entry_is_fail_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with DatabaseConnections.managed(tmp_path / "database.sqlite3") as database:
        await _create(database)

        def incomplete_entry(
            connection: apsw.Connection,
            _state: db_module._WriteState,
            _call: Callable[[apsw.Connection], object],
        ) -> None:
            _ = connection.__enter__()
            raise ValueError("entry failed before ownership receipt")

        monkeypatch.setattr(db_module, "_begin_write", incomplete_entry)
        with pytest.raises(DatabaseWrapperError, match="transaction state"):
            await database.run_read(_values)
        assert database._closed
        with pytest.raises(ReaderPoolClosedError):
            await database.run_read(_values)


async def test_transaction_state_change_poisons_joined_writer(tmp_path: Path) -> None:
    async with DatabaseConnections.managed(tmp_path / "database.sqlite3") as database:
        await _create(database)

        def end(connection: apsw.Connection) -> None:
            _ = connection.execute("ROLLBACK")

        # APSW's outer cleanup also reports that the callback ended its transaction.
        with pytest.raises(apsw.SQLError, match="no transaction is active"):
            async with database.writer():
                with pytest.raises(DatabaseWrapperError, match="read changed"):
                    await database.run_read(end)
                assert database._closed
        with pytest.raises(ReaderPoolClosedError):
            await database.run_read(_values)


async def test_uncertain_read_cleanup_rejects_already_queued_readers_and_writers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    started, release = threading.Event(), threading.Event()
    rejected: list[str] = []
    finish = db_module._finish_write

    def broken_finish(
        connection: apsw.Connection, state: db_module._WriteState, error: BaseException | None
    ) -> None:
        if threading.current_thread() is not threading.main_thread() and state.entered:
            raise ValueError("uncertain read exit")
        finish(connection, state, error)

    async with DatabaseConnections.managed(
        tmp_path / "database.sqlite3", reader_count=1
    ) as database:
        await _create(database)
        monkeypatch.setattr(db_module, "_finish_write", broken_finish)

        def block(connection: apsw.Connection) -> tuple[int, ...]:
            result = _values(connection)
            started.set()
            assert release.wait(3)
            return result

        async def owner() -> None:
            with pytest.raises(ValueError, match="uncertain read exit"):
                await database.run_read(block)

        async def reader() -> None:
            with pytest.raises(ReaderPoolClosedError):
                await database.run_read(_values)
            rejected.append("reader")

        async def writer() -> None:
            with pytest.raises(DatabaseWrapperError):
                async with database.writer():
                    pytest.fail("Poisoned queued writer entered")
            rejected.append("writer")

        # Hold the writer so its queued task passes the initial closed check.
        await database._writer_lock.acquire()
        async with anyio.create_task_group() as tasks:
            try:
                tasks.start_soon(owner)
                with anyio.fail_after(2):
                    while not started.is_set():
                        await anyio.sleep(0.001)
                tasks.start_soon(reader)
                tasks.start_soon(writer)
                await anyio.sleep(0.02)
                release.set()
                with anyio.fail_after(2):
                    while not database._closed:
                        await anyio.sleep(0.001)
            finally:
                release.set()
                database._writer_lock.release()
        assert sorted(rejected) == ["reader", "writer"]


async def test_failed_native_rollback_poisons_pool(tmp_path: Path) -> None:
    async with DatabaseConnections.managed(
        tmp_path / "database.sqlite3", reader_count=1
    ) as database:
        await _create(database)

        def authorize(
            action: int,
            first: str | None,
            _second: str | None,
            _db: str | None,
            _source: str | None,
        ) -> int:
            return (
                apsw.SQLITE_DENY
                if action == apsw.SQLITE_TRANSACTION and first == "ROLLBACK"
                else apsw.SQLITE_OK
            )

        def fail(connection: apsw.Connection) -> None:
            _ = _values(connection)
            raise ValueError("body failed")

        await database._readers[0].set_authorizer(authorize)
        with pytest.raises(DatabaseWrapperError, match="transaction state"):
            await database.run_read(fail)
        assert database._closed
        with pytest.raises(ReaderPoolClosedError):
            await database.run_read(_values)


async def test_owned_read_state_change_is_fail_closed(tmp_path: Path) -> None:
    async with DatabaseConnections.managed(tmp_path / "database.sqlite3") as database:
        await _create(database)

        def end(connection: apsw.Connection) -> None:
            _ = connection.execute("ROLLBACK")

        with pytest.raises(apsw.SQLError, match="no transaction is active"):
            await database.run_read(end)
        assert database._closed
        with pytest.raises(ReaderPoolClosedError):
            async with database.reader():
                pytest.fail("Poisoned pool reused")
