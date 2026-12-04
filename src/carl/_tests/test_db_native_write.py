"""Native writes drain, commit, and roll back before handing over the writer."""

# Fault injection inspects actual connection and savepoint ownership boundaries.
# pyright: reportPrivateUsage=false

import threading
from pathlib import Path

import anyio
import apsw
import pytest

import carl.io.db as db_module
from carl._tests.test_db_contention import _create, _observe_busy, _values
from carl._tests.test_fair_discovery_native import _controller as _controller
from carl._tests.test_fair_discovery_native import anyio_backend as anyio_backend
from carl.io.db import DatabaseConnections, DatabaseWrapperError, ReaderPoolClosedError

pytestmark = pytest.mark.anyio


def _insert(connection: apsw.Connection, value: int) -> int:
    _ = connection.execute("INSERT INTO counter VALUES (?)", (value,))
    return value


async def test_native_write_acknowledges_only_after_commit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "database.sqlite3"
    began, release = threading.Event(), threading.Event()
    acknowledged = anyio.Event()
    finish = db_module._finish_write

    def delayed_finish(
        connection: apsw.Connection, state: db_module._WriteState, error: BaseException | None
    ) -> None:
        began.set()
        assert release.wait(3)
        finish(connection, state, error)

    async with DatabaseConnections.managed(path) as database:
        await _create(database)
        monkeypatch.setattr(db_module, "_finish_write", delayed_finish)

        async def write() -> None:
            assert await database.run_write(_insert, 1) == 1
            acknowledged.set()

        async with anyio.create_task_group() as tasks:
            try:
                tasks.start_soon(write)
                with anyio.fail_after(2):
                    while not began.is_set():
                        await anyio.sleep(0.001)
                with apsw.Connection(str(path), flags=apsw.SQLITE_OPEN_READONLY) as observer:
                    assert list(observer.execute("SELECT value FROM counter")) == []
                assert not acknowledged.is_set()
            finally:
                release.set()
            with anyio.fail_after(2):
                await acknowledged.wait()
        assert await _values(database) == [1]
        assert not await database._writer.in_transaction


async def test_native_nested_failure_rolls_back_only_its_savepoint(tmp_path: Path) -> None:
    async with DatabaseConnections.managed(tmp_path / "database.sqlite3") as database:
        await _create(database)

        def fail(connection: apsw.Connection) -> None:
            _insert(connection, 2)
            raise ValueError("nested callback failed")

        async with database.writer() as writer:
            _ = await writer.execute("INSERT INTO counter VALUES (1)")
            with pytest.raises(ValueError, match="nested callback failed"):
                await database.run_write(fail)
            assert await writer.in_transaction
            assert await database.run_write(_insert, 3) == 3
            assert await _values(database) == [1, 3]
        assert await _values(database) == [1, 3]


async def test_cancelled_native_body_drains_then_rolls_back_before_contender(
    tmp_path: Path,
) -> None:
    started, release, finished = threading.Event(), threading.Event(), threading.Event()
    scopes: list[anyio.CancelScope] = []
    entered = anyio.Event()
    async with DatabaseConnections.managed(tmp_path / "database.sqlite3") as database:
        await _create(database)

        def block(connection: apsw.Connection) -> None:
            try:
                _insert(connection, 1)
                started.set()
                assert release.wait(3)
            finally:
                finished.set()

        async def owner() -> None:
            with anyio.CancelScope() as scope:
                scopes.append(scope)
                await database.run_write(block)
                pytest.fail("Cancelled native write acknowledged a result")

        async def contender() -> None:
            async with database.writer() as writer:
                assert finished.is_set()
                assert await _values(database) == []
                _ = await writer.execute("INSERT INTO counter VALUES (2)")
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
                assert not entered.is_set() and not finished.is_set()
            finally:
                release.set()
            with anyio.fail_after(2):
                await entered.wait()
        assert await _values(database) == [2]


@pytest.mark.parametrize("statement", ("BEGIN", "COMMIT"))
async def test_native_transaction_fault_rolls_back_without_poisoning_known_state(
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

        await database._writer.set_authorizer(authorize)
        with pytest.raises(apsw.AuthError):
            await database.run_write(_insert, 1)
        assert not await database._writer.in_transaction
        assert not database._closed
        await database._writer.set_authorizer(None)
        assert await database.run_write(_insert, 2) == 2
        assert await _values(database) == [2]


async def test_uncertain_rollback_poisons_already_queued_writer_paths(tmp_path: Path) -> None:
    started, release = threading.Event(), threading.Event()
    rejected: list[str] = []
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
                if action == apsw.SQLITE_TRANSACTION and first == "ROLLBACK"
                else apsw.SQLITE_OK
            )

        def fail(connection: apsw.Connection) -> None:
            _insert(connection, 1)
            started.set()
            assert release.wait(3)
            raise ValueError("body failed")

        async def owner() -> None:
            with pytest.raises(DatabaseWrapperError, match="transaction state"):
                await database.run_write(fail)

        async def legacy_contender() -> None:
            with pytest.raises(DatabaseWrapperError, match="closed"):
                async with database.writer():
                    pytest.fail("Poisoned writer transferred to a queued legacy caller")
            rejected.append("legacy")

        async def native_contender() -> None:
            with pytest.raises(DatabaseWrapperError, match="closed"):
                await database.run_write(_insert, 2)
            rejected.append("native")

        await database._writer.set_authorizer(authorize)
        try:
            async with anyio.create_task_group() as tasks:
                try:
                    tasks.start_soon(owner)
                    with anyio.fail_after(2):
                        while not started.is_set():
                            await anyio.sleep(0.001)
                    tasks.start_soon(legacy_contender)
                    tasks.start_soon(native_contender)
                    with anyio.fail_after(2):
                        while database._writer_lock.statistics().tasks_waiting != 2:
                            await anyio.sleep(0.001)
                finally:
                    release.set()
            assert sorted(rejected) == ["legacy", "native"]
            assert database._closed and await database._writer.in_transaction
        finally:
            await database._writer.set_authorizer(None)


async def test_nested_entry_handoff_failure_poisons_same_owner_fast_paths(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with DatabaseConnections.managed(tmp_path / "database.sqlite3") as database:
        await _create(database)

        def fail_after_enter(
            connection: apsw.Connection,
            state: db_module._WriteState,
            _call: object,
        ) -> None:
            state.entry_attempted = True
            _ = connection.__enter__()
            raise ValueError("entry handoff failed")

        with pytest.raises(DatabaseWrapperError, match="closed"):
            async with database.writer() as writer:
                _ = await writer.execute("INSERT INTO counter VALUES (0)")
                monkeypatch.setattr(db_module, "_begin_write", fail_after_enter)
                with pytest.raises(ValueError, match="entry handoff failed"):
                    await database.run_write(_insert, 1)
                assert database._closed
                with pytest.raises(DatabaseWrapperError, match="closed"):
                    async with database.writer_maybe_transaction():
                        pytest.fail("Same owner reused a poisoned writer")
                with pytest.raises(ReaderPoolClosedError, match="closed"):
                    async with database.reader_no_transaction():
                        pytest.fail("Same owner borrowed its poisoned writer as a reader")
        with apsw.Connection(str(tmp_path / "database.sqlite3")) as observer:
            assert list(observer.execute("SELECT value FROM counter")) == []


async def test_native_begin_busy_wait_keeps_same_process_owner_responsive(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    events: list[str] = []
    busy = _observe_busy(monkeypatch, events)
    path = tmp_path / "database.sqlite3"
    async with (
        DatabaseConnections.managed(path, reader_count=1, busy_timeout_ms=2000) as first,
        DatabaseConnections.managed(path, reader_count=1, busy_timeout_ms=2000) as second,
    ):
        await _create(first)
        completed = anyio.Event()

        async def contender() -> None:
            assert await second.run_write(_insert, 2) == 2
            events.append("contender_committed")
            completed.set()

        with anyio.fail_after(5):
            async with anyio.create_task_group() as tasks:
                async with first.writer() as writer:
                    tasks.start_soon(contender)
                    await busy.wait()
                    assert not completed.is_set()
                    _ = await writer.execute("INSERT INTO counter VALUES (1)")
                    events.append("owner_mutated")
                await completed.wait()
        assert events.index("sqlite_busy") < events.index("owner_mutated")
        assert events.index("owner_mutated") < events.index("contender_committed")
        assert await _values(first) == [1, 2]
