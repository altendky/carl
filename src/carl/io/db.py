"""AnyIO/Trio-compatible SQLite connection and transaction management."""

from __future__ import annotations

import sys
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING

import anyio
import apsw

from carl.io.cleanup import shielded_cleanup

if TYPE_CHECKING:
    from apsw import AsyncConnection
else:
    AsyncConnection = apsw.Connection


class DatabaseWrapperError(Exception):
    """Base error for database lifecycle and transaction invariants."""


class ReaderPoolClosedError(DatabaseWrapperError):
    pass


DEFAULT_BUSY_TIMEOUT_MS = 30_000
DEFAULT_WRITER_CACHE_KIB = 65_536
_CLEANUP_TIMEOUT_SECONDS = 35
_BUSY_RETRY_SECONDS = 0.005


@asynccontextmanager
async def _transaction(connection: AsyncConnection) -> AsyncGenerator[None]:
    """Run an APSW savepoint transaction with cancellation-safe cleanup."""

    # APSW may create the savepoint before its completion reaches this task.
    # Receive ownership before exposing outer cancellation to the body.
    with anyio.fail_after(_CLEANUP_TIMEOUT_SECONDS, shield=True):
        await connection.__aenter__()
    try:
        yield
    except BaseException as error:
        suppressed = False
        with anyio.fail_after(_CLEANUP_TIMEOUT_SECONDS, shield=True):
            suppressed = await connection.__aexit__(
                type(error),
                error,
                error.__traceback__,
            )
        if not suppressed:
            raise
    else:
        with anyio.fail_after(_CLEANUP_TIMEOUT_SECONDS, shield=True):
            await connection.__aexit__(None, None, None)


async def _rows(
    connection: AsyncConnection,
    statement: str,
    bindings: apsw.Bindings | None = None,
) -> list[tuple[apsw.SQLiteValue, ...]]:
    cursor = await connection.execute(statement, bindings)
    return [tuple(row) async for row in cursor]


def _cooperative_busy_handler(busy_timeout_ms: int) -> Callable[[int], Awaitable[bool]]:
    """Yield during lock contention without blocking SQLite's current owner."""

    deadline = 0.0

    async def busy(count: int) -> bool:
        nonlocal deadline
        now = anyio.current_time()
        if count == 0:
            deadline = now + max(0, busy_timeout_ms) / 1000
        remaining = deadline - now
        if remaining <= 0:
            return False
        await anyio.sleep(min(_BUSY_RETRY_SECONDS, remaining))
        return anyio.current_time() < deadline

    return busy


async def _configure_connection(
    connection: AsyncConnection,
    *,
    query_only: bool,
    busy_timeout_ms: int,
) -> None:
    await connection.execute("PRAGMA foreign_keys = ON")
    # Preserve APSW's argument validation, including signed integer bounds and
    # nonpositive timeouts. The custom handler supersedes SQLite's timeout;
    # PRAGMA busy_timeout consequently reports zero, not this effective bound.
    await connection.set_busy_timeout(busy_timeout_ms)
    # APSW's context-manager sqlite3_exec retains the GIL during native busy
    # waits. Its supported async callback bridge yields that GIL while waiting,
    # letting another connection's owner make progress and release the lock.
    await connection.set_busy_handler(_cooperative_busy_handler(busy_timeout_ms))
    await connection.execute(f"PRAGMA query_only = {'ON' if query_only else 'OFF'}")

    foreign_keys = await _rows(connection, "PRAGMA foreign_keys")
    actual_query_only = await _rows(connection, "PRAGMA query_only")
    if foreign_keys != [(1,)]:
        raise DatabaseWrapperError("SQLite foreign-key enforcement was not enabled")
    if actual_query_only != [(1 if query_only else 0,)]:
        raise DatabaseWrapperError("SQLite query-only mode did not match the requested state")


@dataclass
class DatabaseConnections:
    """One serialized writer plus a bounded pool of snapshot-capable readers."""

    _writer: AsyncConnection
    _readers: tuple[AsyncConnection, ...]
    _reader_send: anyio.abc.ObjectSendStream[AsyncConnection]
    _reader_receive: anyio.abc.ObjectReceiveStream[AsyncConnection]
    _writer_lock: anyio.Lock = field(default_factory=anyio.Lock)
    _current_writer_task_identifier: int | None = None
    _reader_by_task_identifier: dict[int, AsyncConnection] = field(default_factory=dict)
    _closed: bool = False
    _fully_closed: bool = False
    _closed_resource_identifiers: set[int] = field(default_factory=set)
    _close_lock: anyio.Lock = field(default_factory=anyio.Lock)

    @classmethod
    @asynccontextmanager
    async def managed(
        cls,
        path: Path,
        *,
        create: bool = True,
        reader_count: int = 4,
        busy_timeout_ms: int = DEFAULT_BUSY_TIMEOUT_MS,
        synchronous: str = "FULL",
        writer_cache_kib: int = DEFAULT_WRITER_CACHE_KIB,
    ) -> AsyncGenerator[DatabaseConnections]:
        if reader_count < 1:
            raise ValueError("At least one reader connection is required")
        if type(writer_cache_kib) is not int or not 1 <= writer_cache_kib <= 262_144:
            raise ValueError("Writer page-cache budget must be an integer between 1 and 262144 KiB")
        if create:
            path.parent.mkdir(parents=True, exist_ok=True)

        writer_flags = apsw.SQLITE_OPEN_READWRITE
        if create:
            writer_flags |= apsw.SQLITE_OPEN_CREATE
        writer = await apsw.Connection.as_async(str(path), flags=writer_flags)
        readers: list[AsyncConnection] = []
        send, receive = anyio.create_memory_object_stream[AsyncConnection](reader_count)
        wrapper = cls(
            _writer=writer,
            _readers=(),
            _reader_send=send,
            _reader_receive=receive,
        )
        try:
            writer.transaction_mode = "IMMEDIATE"
            await _configure_connection(
                writer,
                query_only=False,
                busy_timeout_ms=busy_timeout_ms,
            )
            # Negative values express a connection-local target in KiB. Readers
            # retain their SQLite default cache budget, independently of this writer.
            await writer.execute(f"PRAGMA cache_size = {-writer_cache_kib}")
            if await _rows(writer, "PRAGMA cache_size") != [(-writer_cache_kib,)]:
                raise DatabaseWrapperError("SQLite writer page-cache budget did not match")
            journal_mode = await _rows(writer, "PRAGMA journal_mode = WAL")
            if journal_mode != [("wal",)]:
                raise DatabaseWrapperError("SQLite did not enable WAL journal mode")
            await writer.execute(f"PRAGMA synchronous = {synchronous}")

            for _ in range(reader_count):
                reader = await apsw.Connection.as_async(
                    str(path),
                    flags=apsw.SQLITE_OPEN_READONLY,
                )
                readers.append(reader)
                wrapper._readers = tuple(readers)
                reader.transaction_mode = "DEFERRED"
                await _configure_connection(
                    reader,
                    query_only=True,
                    busy_timeout_ms=busy_timeout_ms,
                )
                await send.send(reader)

            yield wrapper
        finally:
            await wrapper.aclose(primary_error=sys.exception())

    async def aclose(self, *, primary_error: BaseException | None = None) -> None:
        if self._fully_closed:
            return
        self._closed = True
        acquired = False
        async with shielded_cleanup(
            "database close lock",
            primary_error=primary_error,
            timeout_seconds=_CLEANUP_TIMEOUT_SECONDS,
        ):
            await self._close_lock.acquire()
            acquired = True
        if not acquired:
            return
        try:
            actions: list[tuple[object, Callable[[], Awaitable[None]]]] = [
                (self._reader_send, self._reader_send.aclose),
                (self._reader_receive, self._reader_receive.aclose),
                *[(reader, partial(reader.aclose, force=True)) for reader in self._readers],
                (self._writer, partial(self._writer.aclose, force=True)),
            ]
            errors: list[Exception] = []
            for resource, close in actions:
                if id(resource) in self._closed_resource_identifiers:
                    continue
                try:
                    # Each resource gets its own budget: one stalled reader must
                    # not consume the writer's opportunity to close.
                    async with shielded_cleanup(
                        "database resource close",
                        primary_error=primary_error,
                        timeout_seconds=_CLEANUP_TIMEOUT_SECONDS,
                    ):
                        await close()
                        self._closed_resource_identifiers.add(id(resource))
                except Exception as error:
                    errors.append(error)
            self._fully_closed = all(
                id(resource) in self._closed_resource_identifiers for resource, _ in actions
            )
            if len(errors) == 1:
                raise errors[0]
            if errors:
                raise ExceptionGroup("Database resource cleanup failed", errors)
        finally:
            self._close_lock.release()

    def _task_identifier(self) -> int:
        return anyio.get_current_task().id

    @asynccontextmanager
    async def writer(self) -> AsyncGenerator[AsyncConnection]:
        """Open a transaction; a nested writer gets an independent savepoint."""

        if self._closed:
            raise DatabaseWrapperError("The database connection pool is closed")
        task_identifier = self._task_identifier()
        if self._current_writer_task_identifier == task_identifier:
            async with _transaction(self._writer):
                yield self._writer
            return

        async with self._writer_lock:
            self._current_writer_task_identifier = task_identifier
            try:
                async with _transaction(self._writer):
                    yield self._writer
            finally:
                self._current_writer_task_identifier = None

    @asynccontextmanager
    async def writer_maybe_transaction(self) -> AsyncGenerator[AsyncConnection]:
        """Join this task's writer transaction or create an outer transaction."""

        if self._current_writer_task_identifier == self._task_identifier():
            yield self._writer
            return
        async with self.writer() as connection:
            yield connection

    @asynccontextmanager
    async def reader(self) -> AsyncGenerator[AsyncConnection]:
        """Provide a stable read snapshot, nesting into the current transaction."""

        async with self.reader_no_transaction() as connection:
            if await connection.in_transaction:
                yield connection
            else:
                async with _transaction(connection):
                    yield connection

    @asynccontextmanager
    async def reader_no_transaction(self) -> AsyncGenerator[AsyncConnection]:
        """Provide a reader connection without starting a snapshot transaction."""

        task_identifier = self._task_identifier()
        if self._current_writer_task_identifier == task_identifier:
            yield self._writer
            return
        existing = self._reader_by_task_identifier.get(task_identifier)
        if existing is not None:
            yield existing
            return
        if self._closed:
            raise ReaderPoolClosedError("The database connection pool is closed")

        connection = await self._reader_receive.receive()
        self._reader_by_task_identifier[task_identifier] = connection
        try:
            yield connection
        finally:
            del self._reader_by_task_identifier[task_identifier]
            with anyio.fail_after(_CLEANUP_TIMEOUT_SECONDS, shield=True):
                await self._reader_send.send(connection)
