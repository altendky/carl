"""AnyIO/Trio-compatible SQLite connection and transaction management."""

from __future__ import annotations

import sys
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager, closing
from dataclasses import dataclass, field
from functools import partial
from pathlib import Path
from time import monotonic
from typing import TYPE_CHECKING, Concatenate, cast
from weakref import WeakSet

import anyio
import apsw
from anyio.streams.memory import MemoryObjectSendStream

from carl.io.cleanup import report_cleanup_failure, shielded_cleanup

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


@dataclass
class _BorrowedCursors:
    """Statements must not keep a WAL snapshot beyond their connection borrow."""

    cursors: WeakSet[apsw.Cursor] = field(default_factory=WeakSet)
    disposed: bool = False

    def close(self, connection: apsw.Connection) -> None:
        for cursor in tuple(self.cursors):
            cursor.close(force=True)
        self.cursors.clear()
        # Autocommit can be true while an unfinished SELECT still holds an old
        # read snapshot. Check the native transaction state after closing it.
        if connection.in_transaction or connection.txn_state() != apsw.SQLITE_TXN_NONE:
            raise DatabaseWrapperError("Connection retained a SQLite snapshot outside its borrow")
        self.disposed = True


def _track_borrowed_cursors(connection: apsw.Connection) -> _BorrowedCursors:
    tracking = _BorrowedCursors()
    previous = connection.cursor_factory

    def factory(selected: apsw.Connection) -> apsw.Cursor:
        cursor = previous(selected)
        tracking.disposed = False
        tracking.cursors.add(cursor)
        return cursor

    # Profiling and callers may replace execution tracers during a borrow.
    # Cursor creation tracks statements independently, preserving those hooks.
    connection.cursor_factory = factory
    return tracking


@dataclass
class _WriteState:
    nested: bool
    cursors: _BorrowedCursors | None = None
    entry_attempted: bool = False
    entered: bool = False
    unusable: bool = False


def _verify_write_state(connection: apsw.Connection, state: _WriteState) -> None:
    try:
        if connection.in_transaction != state.nested:
            raise DatabaseWrapperError("Native write left an unexpected transaction state")
    except BaseException:
        state.unusable = True
        raise


def _begin_write[T](
    connection: apsw.Connection, state: _WriteState, call: Callable[[apsw.Connection], T]
) -> T:
    _verify_write_state(connection, state)
    if state.nested:
        state.entry_attempted = True
        _ = connection.__enter__()
    else:
        mode = connection.transaction_mode
        if mode not in {"DEFERRED", "IMMEDIATE", "EXCLUSIVE"}:
            raise DatabaseWrapperError("Unsupported native transaction mode")
        state.entry_attempted = True
        _transaction_statement(connection, f"BEGIN {mode}")
    state.entered = True
    return call(connection)


def _transaction_statement(connection: apsw.Connection, statement: str) -> None:
    # Cursor execution releases the GIL during SQLite I/O, unlike APSW's
    # connection context manager. Finish and close the cursor before handoff.
    with closing(connection.execute(statement)) as cursor:
        _ = cursor.fetchall()


def _finish_write(
    connection: apsw.Connection, state: _WriteState, error: BaseException | None
) -> None:
    try:
        if state.nested and state.entry_attempted and not state.entered:
            state.unusable = True
        if state.entered:
            try:
                if state.nested:
                    _ = connection.__exit__(
                        None if error is None else type(error),
                        error,
                        None if error is None else error.__traceback__,
                    )
                else:
                    _transaction_statement(connection, "COMMIT" if error is None else "ROLLBACK")
                state.entered = False
            except BaseException:
                if state.nested:
                    # An intact outer transaction cannot prove that this
                    # savepoint rolled back; its connection must not be reused.
                    state.unusable = True
                else:
                    try:
                        if connection.in_transaction:
                            _transaction_statement(connection, "ROLLBACK")
                        state.entered = False
                    except BaseException:
                        state.unusable = True
                        raise
                raise
    finally:
        _verify_write_state(connection, state)
        if state.cursors is not None:
            try:
                state.cursors.close(connection)
            except Exception as cleanup_error:
                state.unusable = True
                if error is None:
                    raise
                report_cleanup_failure(error, cleanup_error, "native snapshot disposal")


def _read_snapshot[T](
    connection: apsw.Connection, state: _WriteState, call: Callable[[apsw.Connection], T]
) -> T:
    """Materialize bounded reads while owning, or joining, one snapshot."""
    try:
        state.nested = connection.in_transaction
    except BaseException:
        state.unusable = True
        raise

    def read(connection: apsw.Connection) -> T:
        try:
            return call(connection)
        finally:
            # A callback must not end its own or its caller's transaction.
            try:
                if not connection.in_transaction:
                    raise DatabaseWrapperError("Native read changed its transaction state")
            except BaseException:
                state.unusable = True
                raise

    if state.nested:
        return read(connection)
    try:
        result = _begin_write(connection, state, read)
    except BaseException as error:
        _finish_write(connection, state, error)
        raise
    _finish_write(connection, state, None)
    return result


def _coordination_snapshot[T](
    connection: apsw.Connection, state: _WriteState, call: Callable[[apsw.Connection], T]
) -> T:
    _verify_write_state(connection, state)
    mode = connection.transaction_mode
    try:
        # A current-state check needs a fresh read, not an IMMEDIATE write lock.
        # Existing writer transactions are joined by _read_snapshot unchanged.
        connection.transaction_mode = "DEFERRED"
        return _read_snapshot(connection, state, call)
    finally:
        try:
            connection.transaction_mode = mode
        except BaseException:
            state.unusable = True
            raise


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
    _reader_send: MemoryObjectSendStream[AsyncConnection]
    _reader_receive: anyio.abc.ObjectReceiveStream[AsyncConnection]
    _writer_lock: anyio.Lock = field(default_factory=anyio.Lock)
    _current_writer_task_identifier: int | None = None
    _reader_by_task_identifier: dict[int, AsyncConnection] = field(default_factory=dict)
    _cursors_by_connection: dict[int, _BorrowedCursors] = field(default_factory=dict)
    _closed: bool = False
    _fully_closed: bool = False
    _closed_resource_identifiers: set[int] = field(default_factory=set)
    _close_lock: anyio.Lock = field(default_factory=anyio.Lock)
    _busy_timeout_ms: int = DEFAULT_BUSY_TIMEOUT_MS
    _reader_deadlines: dict[int, list[float]] = field(default_factory=dict)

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
            _busy_timeout_ms=busy_timeout_ms,
        )
        try:
            wrapper._cursors_by_connection[id(writer)] = await writer.async_run(  # pyright: ignore[reportUnknownMemberType]
                _track_borrowed_cursors, cast("apsw.Connection", cast(object, writer))
            )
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
                tracking = await reader.async_run(  # pyright: ignore[reportUnknownMemberType]
                    _track_borrowed_cursors, cast("apsw.Connection", cast(object, reader))
                )
                wrapper._cursors_by_connection[id(reader)] = tracking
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

    def _poison(self) -> None:
        self._closed = True
        # Wake already queued borrowers as well as rejecting new callers.
        self._reader_send.close()

    @asynccontextmanager
    async def writer(self) -> AsyncGenerator[AsyncConnection]:
        """Open a transaction; a nested writer gets an independent savepoint."""

        if self._closed:
            raise DatabaseWrapperError("The database connection pool is closed")
        task_identifier = self._task_identifier()
        if self._current_writer_task_identifier == task_identifier:
            async with _transaction(self._writer):
                yield self._writer
                if self._closed:
                    raise DatabaseWrapperError("The database connection pool is closed")
            return

        async with self._writer_lock:
            if self._closed:
                raise DatabaseWrapperError("The database connection pool is closed")
            self._current_writer_task_identifier = task_identifier
            try:
                async with _transaction(self._writer):
                    yield self._writer
                    if self._closed:
                        raise DatabaseWrapperError("The database connection pool is closed")
            finally:
                try:
                    await self._dispose_borrowed_cursors(self._writer, "writer snapshot disposal")
                finally:
                    self._current_writer_task_identifier = None

    async def run_write[**P, T](
        self,
        function: Callable[Concatenate[apsw.Connection, P], T],
        /,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> T:
        """Run a bounded SQL callback with two thread handoffs and a durable result.

        BEGIN and the callback drain together. Cancellation is observed before
        a fresh, shielded COMMIT, or rolls back the callback before transferring
        the writer. A nested call retains its caller's outer transaction.
        Callbacks must materialize their results, returning no live cursors or
        generators, and must perform only bounded synchronous SQL work.
        """
        if self._closed:
            raise DatabaseWrapperError("The database connection pool is closed")

        def call(connection: apsw.Connection) -> T:
            return function(connection, *args, **kwargs)

        task_identifier = self._task_identifier()
        if self._current_writer_task_identifier == task_identifier:
            return await self._run_write_locked(call, nested=True)
        async with self._writer_lock:
            if self._closed:
                raise DatabaseWrapperError("The database connection pool is closed")
            self._current_writer_task_identifier = task_identifier
            try:
                return await self._run_write_locked(call, nested=False)
            finally:
                self._current_writer_task_identifier = None

    async def _run_write_locked[T](
        self, call: Callable[[apsw.Connection], T], *, nested: bool
    ) -> T:
        await anyio.lowlevel.checkpoint_if_cancelled()
        state = _WriteState(
            nested,
            cursors=None if nested else self._cursors_by_connection[id(self._writer)],
        )
        connection = cast("apsw.Connection", cast(object, self._writer))
        result: T | None = None
        try:
            try:
                with anyio.CancelScope(shield=True):
                    result = await self._writer.async_run(  # pyright: ignore[reportUnknownMemberType]
                        _begin_write, connection, state, call
                    )
                await anyio.lowlevel.checkpoint_if_cancelled()
            except BaseException as error:
                with anyio.CancelScope(shield=True):
                    await self._writer.async_run(  # pyright: ignore[reportUnknownMemberType]
                        _finish_write, connection, state, error
                    )
                raise
            with anyio.CancelScope(shield=True):
                await self._writer.async_run(  # pyright: ignore[reportUnknownMemberType]
                    _finish_write, connection, state, None
                )
            return cast("T", result)
        finally:
            if state.unusable or state.entered:
                self._poison()

    @asynccontextmanager
    async def writer_maybe_transaction(self) -> AsyncGenerator[AsyncConnection]:
        """Join this task's writer transaction or create an outer transaction."""

        if self._closed:
            raise DatabaseWrapperError("The database connection pool is closed")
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
    async def reader_with_deadline(self, deadline: float) -> AsyncGenerator[AsyncConnection]:
        """Interrupt SQLite VM work and lock waits at an absolute monotonic deadline.

        Nested reads share this borrowed snapshot. Independent progress-handler
        identities preserve an enclosing budget; cleanup restores the pool's
        configured busy policy before handing the connection to another caller.
        """
        async with self.reader() as connection:
            identifier = object()
            deadlines = self._reader_deadlines.setdefault(id(connection), [])
            deadlines.append(deadline)
            busy_deadline = deadline

            async def busy(count: int) -> bool:
                nonlocal busy_deadline
                if count == 0:
                    busy_deadline = monotonic() + max(0, self._busy_timeout_ms) / 1000
                expires = min(min(deadlines), busy_deadline)
                if monotonic() >= expires:
                    return False
                await anyio.sleep(min(_BUSY_RETRY_SECONDS, max(0, expires - monotonic())))
                return monotonic() < expires

            try:
                with anyio.CancelScope(shield=True):
                    await connection.set_progress_handler(
                        lambda: monotonic() >= deadline, nsteps=1000, id=identifier
                    )
                    await connection.set_busy_handler(busy)
                await anyio.lowlevel.checkpoint_if_cancelled()
                yield connection
            finally:
                with anyio.CancelScope(shield=True):
                    await connection.set_progress_handler(None, id=identifier)
                    deadlines.remove(deadline)
                    if deadlines:
                        await connection.set_busy_handler(busy)
                    else:
                        del self._reader_deadlines[id(connection)]
                        await connection.set_busy_handler(
                            _cooperative_busy_handler(self._busy_timeout_ms)
                        )

    async def run_read[**P, T](
        self,
        function: Callable[Concatenate[apsw.Connection, P], T],
        /,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> T:
        """Materialize bounded SQL reads and their snapshot in one thread handoff.

        Join the current task's transaction without committing or rolling it
        back. Callbacks must perform only synchronous reads and return fully
        materialized results, with no escaped cursors or generators. Native
        work and snapshot cleanup drain before cancellation or pool transfer.
        """
        task = self._task_identifier()
        own_borrow = (
            self._current_writer_task_identifier != task
            and task not in self._reader_by_task_identifier
        )
        async with self.reader_no_transaction() as connection:
            await anyio.lowlevel.checkpoint_if_cancelled()
            state = _WriteState(
                False,
                cursors=self._cursors_by_connection[id(connection)] if own_borrow else None,
            )

            def call(connection: apsw.Connection) -> T:
                return function(connection, *args, **kwargs)

            result: T | None = None
            try:
                with anyio.CancelScope(shield=True):
                    result = await connection.async_run(  # pyright: ignore[reportUnknownMemberType]
                        _read_snapshot,
                        cast("apsw.Connection", cast(object, connection)),
                        state,
                        call,
                    )
            finally:
                if state.unusable or state.entered:
                    self._poison()
            await anyio.lowlevel.checkpoint_if_cancelled()
            return cast("T", result)

    async def run_coordination_read[**P, T](
        self,
        function: Callable[Concatenate[apsw.Connection, P], T],
        /,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> T:
        """Read current coordination state independently of evidence snapshots.

        Serialize bounded, materialized reads on the writer connection. Join a
        writer transaction owned by this task so publication fences also see
        its uncommitted changes. No additional pooled reader or write lock is
        required, even when every evidence reader is borrowed.
        """
        if self._closed:
            raise DatabaseWrapperError("The database connection pool is closed")

        def call(connection: apsw.Connection) -> T:
            return function(connection, *args, **kwargs)

        async def read(*, owned: bool) -> T:
            await anyio.lowlevel.checkpoint_if_cancelled()
            state = _WriteState(
                not owned,
                cursors=self._cursors_by_connection[id(self._writer)] if owned else None,
            )
            result: T | None = None
            try:
                with anyio.CancelScope(shield=True):
                    result = await self._writer.async_run(  # pyright: ignore[reportUnknownMemberType]
                        _coordination_snapshot,
                        cast("apsw.Connection", cast(object, self._writer)),
                        state,
                        call,
                    )
            finally:
                if state.unusable or state.entered:
                    self._poison()
            await anyio.lowlevel.checkpoint_if_cancelled()
            return cast("T", result)

        if self._current_writer_task_identifier == self._task_identifier():
            return await read(owned=False)
        async with self._writer_lock:
            if self._closed:
                raise DatabaseWrapperError("The database connection pool is closed")
            return await read(owned=True)

    @asynccontextmanager
    async def reader_no_transaction(self) -> AsyncGenerator[AsyncConnection]:
        """Provide a reader connection without starting a snapshot transaction."""

        if self._closed:
            raise ReaderPoolClosedError("The database connection pool is closed")
        task_identifier = self._task_identifier()
        if self._current_writer_task_identifier == task_identifier:
            yield self._writer
            return
        existing = self._reader_by_task_identifier.get(task_identifier)
        if existing is not None:
            yield existing
            return
        try:
            connection = await self._reader_receive.receive()
        except (anyio.EndOfStream, anyio.ClosedResourceError):
            if self._closed:
                raise ReaderPoolClosedError("The database connection pool is closed") from None
            raise
        try:
            if self._closed:
                raise ReaderPoolClosedError("The database connection pool is closed")
            self._reader_by_task_identifier[task_identifier] = connection
            self._cursors_by_connection[id(connection)].disposed = False
            try:
                yield connection
            finally:
                del self._reader_by_task_identifier[task_identifier]
        finally:
            async with shielded_cleanup(
                "reader snapshot disposal",
                primary_error=sys.exception(),
                timeout_seconds=_CLEANUP_TIMEOUT_SECONDS,
            ):
                try:
                    tracking = self._cursors_by_connection[id(connection)]
                    if not tracking.disposed:
                        await connection.async_run(  # pyright: ignore[reportUnknownMemberType]
                            tracking.close,
                            cast("apsw.Connection", cast(object, connection)),
                        )
                    await self._reader_send.send(connection)
                except BaseException:
                    self._poison()
                    raise

    async def _dispose_borrowed_cursors(self, connection: AsyncConnection, phase: str) -> None:
        tracking = self._cursors_by_connection[id(connection)]
        if tracking.disposed:
            return
        async with shielded_cleanup(
            phase,
            primary_error=sys.exception(),
            timeout_seconds=_CLEANUP_TIMEOUT_SECONDS,
        ):
            try:
                await connection.async_run(  # pyright: ignore[reportUnknownMemberType]
                    tracking.close,
                    cast("apsw.Connection", cast(object, connection)),
                )
            except BaseException:
                self._poison()
                raise
