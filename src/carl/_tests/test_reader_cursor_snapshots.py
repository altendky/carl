"""Returning a pooled reader disposes every cursor's retained WAL snapshot."""

# Strong cursor references reproduce the stale native snapshot; never weaken execution fences.
# pyright: reportPrivateUsage=false

from __future__ import annotations

from pathlib import Path

import anyio
import apsw
import pytest

import carl.io.db as db_io
from carl._tests.test_fair_discovery_native import _controller as _controller
from carl._tests.test_fair_discovery_native import anyio_backend as anyio_backend
from carl._tests.test_logical_execution_storage import _setup
from carl._tests.test_stage_storage import CAPABILITY, NOW
from carl.io.db import DatabaseConnections, ReaderPoolClosedError
from carl.io.sqlite import Database

pytestmark = pytest.mark.anyio


async def _initialize(pool: DatabaseConnections) -> None:
    async with pool.writer() as writer:
        _ = await writer.execute("CREATE TABLE counter(n INTEGER)")
        _ = await writer.execute("INSERT INTO counter VALUES(1),(2)")


async def _advance_and_read(pool: DatabaseConnections) -> list[tuple[apsw.SQLiteValue, ...]]:
    async with pool.writer() as writer:
        _ = await writer.execute("UPDATE counter SET n=n+10")
    return await pool.run_read(
        lambda connection: connection.execute("SELECT n FROM counter").fetchall()
    )


async def test_retained_async_cursor_does_not_pin_next_borrow_and_tracer_can_change(
    tmp_path: Path,
) -> None:
    seen: list[str] = []
    async with DatabaseConnections.managed(tmp_path / "carl.sqlite3", reader_count=1) as pool:
        await _initialize(pool)
        async with pool.reader() as reader:

            def trace(_cursor: object, sql: str, _bindings: object) -> bool:
                seen.append(sql)
                return True

            reader.set_exec_trace(trace)
            cursor = await reader.execute("SELECT n FROM counter")
            assert await cursor.fetchone() == (1,)
        assert await _advance_and_read(pool) == [(11,), (12,)]
        assert "SELECT n FROM counter" in seen
        with pytest.raises(apsw.CursorClosedError):
            _ = await cursor.fetchone()
        assert (
            await reader.async_run(lambda connection: connection.txn_state(), reader)
            == apsw.SQLITE_TXN_NONE
        )


async def test_native_read_cursor_kept_by_callback_is_closed_before_reuse(tmp_path: Path) -> None:
    retained: list[apsw.Cursor] = []
    async with DatabaseConnections.managed(tmp_path / "carl.sqlite3", reader_count=1) as pool:
        await _initialize(pool)

        def read(connection: apsw.Connection) -> tuple[apsw.SQLiteValue, ...] | None:
            cursor = connection.execute("SELECT n FROM counter")
            retained.append(cursor)
            return cursor.fetchone()

        assert await pool.run_read(read) == (1,)
        assert await _advance_and_read(pool) == [(11,), (12,)]
        with pytest.raises(apsw.CursorClosedError):
            _ = retained[0].fetchone()


async def test_nested_read_preserves_outer_cursor_until_outer_scope_ends(tmp_path: Path) -> None:
    async with DatabaseConnections.managed(tmp_path / "carl.sqlite3", reader_count=1) as pool:
        await _initialize(pool)
        async with pool.reader() as reader:
            cursor = await reader.execute("SELECT n FROM counter")
            assert await cursor.fetchone() == (1,)
            async with pool.reader() as nested:
                assert nested is reader
                assert await pool.run_read(
                    lambda connection: connection.execute("SELECT n FROM counter").fetchall()
                ) == [(1,), (2,)]
            assert await cursor.fetchone() == (2,)
        assert await _advance_and_read(pool) == [(11,), (12,)]


@pytest.mark.parametrize("cancel", (False, True))
async def test_failed_or_cancelled_reader_releases_retained_snapshot(
    tmp_path: Path, cancel: bool
) -> None:
    async with DatabaseConnections.managed(tmp_path / "carl.sqlite3", reader_count=1) as pool:
        await _initialize(pool)
        retained = []
        entered = anyio.Event()
        finished = anyio.Event()
        scope = anyio.CancelScope()

        async def borrow() -> None:
            with scope:
                async with pool.reader() as reader:
                    cursor = await reader.execute("SELECT n FROM counter")
                    retained.append(cursor)
                    assert await cursor.fetchone() == (1,)
                    entered.set()
                    if cancel:
                        await anyio.sleep_forever()
                    raise ValueError("reader failed")
            finished.set()

        if cancel:
            async with anyio.create_task_group() as tasks:
                tasks.start_soon(borrow)
                with anyio.fail_after(5):
                    await entered.wait()
                    scope.cancel()
                    await finished.wait()
        else:
            with pytest.raises(ValueError, match="reader failed"):
                await borrow()
        assert await _advance_and_read(pool) == [(11,), (12,)]
        with pytest.raises(apsw.CursorClosedError):
            _ = await retained[0].fetchone()


@pytest.mark.parametrize("primary", (False, True))
async def test_failed_cursor_cleanup_poisoned_pool_preserves_primary_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, primary: bool
) -> None:
    def fail(_tracking: db_io._BorrowedCursors, _connection: apsw.Connection) -> None:
        raise RuntimeError("cursor cleanup failed")

    async with DatabaseConnections.managed(tmp_path / "carl.sqlite3", reader_count=1) as pool:
        await _initialize(pool)
        reader_tracking = pool._cursors_by_connection[id(pool._readers[0])]
        monkeypatch.setattr(
            reader_tracking, "close", lambda _connection: fail(reader_tracking, _connection)
        )
        failure = ValueError("original reader failure")
        with pytest.raises(ValueError if primary else RuntimeError) as raised:
            async with pool.reader() as reader:
                cursor = await reader.execute("SELECT n FROM counter")
                assert await cursor.fetchone() == (1,)
                if primary:
                    raise failure
        if primary:
            assert raised.value is failure
            assert "reader snapshot disposal" in " ".join(failure.__notes__)
        assert pool._closed
        with pytest.raises(ReaderPoolClosedError):
            _ = await pool.run_read(lambda connection: connection.execute("SELECT 1").fetchall())


async def test_intake_cannot_read_retired_execution_from_previous_reader_snapshot(
    tmp_path: Path,
) -> None:
    async with Database.managed(
        tmp_path / "carl.sqlite3", initialize=True, reader_count=1
    ) as database:
        store, execution = await _setup(database)
        async with database._connections.reader() as reader:
            cursor = await reader.execute("SELECT state,revision FROM logical_executions")
            assert await cursor.fetchone() == ("active", execution.revision)
        updated = await store.checkpoint(
            execution,
            command_identifier="advance",
            result=None,
            resume_descriptor=None,
            now_utc_ns=NOW,
        )
        _ = await store.settle(
            updated, command_identifier="finish", outcome="completed", result=None, now_utc_ns=NOW
        )
        assert (
            await database.logical_work_candidates(capabilities=(CAPABILITY,), now_utc_ns=NOW) == ()
        )
        with pytest.raises(apsw.CursorClosedError):
            _ = await cursor.fetchone()


@pytest.mark.parametrize("native", (False, True))
async def test_writer_cursor_cannot_pin_snapshot_or_block_next_native_write(
    tmp_path: Path, native: bool
) -> None:
    path = tmp_path / "carl.sqlite3"
    async with (
        DatabaseConnections.managed(path, reader_count=1, busy_timeout_ms=500) as first,
        DatabaseConnections.managed(path, reader_count=1, busy_timeout_ms=500) as second,
    ):
        await _initialize(first)
        retained = []
        if native:

            def read(connection: apsw.Connection) -> None:
                cursor = connection.execute("SELECT n FROM counter")
                retained.append(cursor)
                assert cursor.fetchone() == (1,)

            await first.run_write(read)
        else:
            async with first.writer() as writer:
                cursor = await writer.execute("SELECT n FROM counter")
                retained.append(cursor)
                assert await cursor.fetchone() == (1,)
        await second.run_write(
            lambda connection: connection.execute("UPDATE counter SET n=n+10").fetchall()
        )
        assert await first.run_write(
            lambda connection: connection.execute("SELECT n FROM counter").fetchall()
        ) == [(11,), (12,)]
        with pytest.raises(apsw.CursorClosedError):
            _ = retained[0].fetchone()


async def test_nested_writer_and_native_join_leave_outer_cursor_usable(tmp_path: Path) -> None:
    async with DatabaseConnections.managed(tmp_path / "carl.sqlite3") as pool:
        await _initialize(pool)
        async with pool.writer() as writer:
            cursor = await writer.execute("SELECT n FROM counter")
            assert await cursor.fetchone() == (1,)
            async with pool.writer() as nested:
                assert nested is writer
                assert await pool.run_write(
                    lambda connection: connection.execute("SELECT n FROM counter").fetchall()
                ) == [(1,), (2,)]
            assert await cursor.fetchone() == (2,)
        with pytest.raises(apsw.CursorClosedError):
            _ = await cursor.fetchone()


async def test_cursor_tracking_composes_existing_factory_and_preserves_exec_trace() -> None:
    connection = apsw.Connection(":memory:")
    factories: list[str] = []
    traced: list[str] = []

    class CustomCursor(apsw.Cursor):
        pass

    def factory(selected: apsw.Connection) -> apsw.Cursor:
        factories.append("created")
        return CustomCursor(selected)

    def trace(_cursor: object, sql: str, _bindings: object) -> bool:
        traced.append(sql)
        return True

    connection.cursor_factory = factory
    connection.set_exec_trace(trace)
    tracking = db_io._track_borrowed_cursors(connection)
    try:
        cursor = connection.execute("SELECT 1 UNION ALL SELECT 2")
        assert isinstance(cursor, CustomCursor)
        assert cursor.fetchone() == (1,)
        tracking.close(connection)
        assert factories == ["created"]
        assert traced == ["SELECT 1 UNION ALL SELECT 2"]
        assert connection.exec_trace is trace
        with pytest.raises(apsw.CursorClosedError):
            _ = cursor.fetchone()
    finally:
        connection.close()
