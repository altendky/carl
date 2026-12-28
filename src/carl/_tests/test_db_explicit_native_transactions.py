"""Explicit outer transactions preserve APSW nested-context bookkeeping."""

# Observe actual native statements, cursor completion, and ownership flags.
# pyright: reportPrivateUsage=false

from __future__ import annotations

from contextlib import closing
from pathlib import Path

import apsw
import pytest

from carl._tests.test_db_contention import _create
from carl._tests.test_fair_discovery_native import _controller as _controller
from carl._tests.test_fair_discovery_native import anyio_backend as anyio_backend
from carl.io import db

pytestmark = pytest.mark.anyio


def _values(connection: apsw.Connection) -> tuple[int, ...]:
    return tuple(row[0] for row in connection.execute("SELECT value FROM counter ORDER BY value"))


@pytest.mark.parametrize("mode", ("DEFERRED", "IMMEDIATE", "EXCLUSIVE"))
async def test_native_outer_transaction_uses_configured_mode(tmp_path: Path, mode: str) -> None:
    statements: list[str] = []

    def trace(_cursor: object, statement: str, _bindings: object) -> bool:
        statements.append(statement)
        return True

    async with db.DatabaseConnections.managed(tmp_path / "carl.sqlite3") as connections:
        await _create(connections)
        connections._writer.transaction_mode = mode
        connections._writer.set_exec_trace(trace)
        try:
            assert await connections.run_write(_values) == ()
        finally:
            connections._writer.set_exec_trace(None)
        assert statements == [f"BEGIN {mode}", "SELECT value FROM counter ORDER BY value", "COMMIT"]
        assert not await connections._writer.in_transaction


async def test_native_reader_owns_deferred_snapshot_with_explicit_sql(tmp_path: Path) -> None:
    statements: list[str] = []

    def trace(_cursor: object, statement: str, _bindings: object) -> bool:
        statements.append(statement)
        return True

    async with db.DatabaseConnections.managed(
        tmp_path / "carl.sqlite3", reader_count=1
    ) as connections:
        await _create(connections)
        connections._readers[0].set_exec_trace(trace)
        try:
            assert await connections.run_read(_values) == ()
        finally:
            connections._readers[0].set_exec_trace(None)
        assert statements == [
            "BEGIN DEFERRED",
            "SELECT value FROM counter ORDER BY value",
            "COMMIT",
        ]
        assert not await connections._readers[0].in_transaction


async def test_raw_nested_contexts_and_legacy_contexts_keep_independent_savepoints(
    tmp_path: Path,
) -> None:
    async with db.DatabaseConnections.managed(tmp_path / "carl.sqlite3") as connections:
        await _create(connections)

        def nested(connection: apsw.Connection) -> tuple[int, ...]:
            _ = connection.execute("INSERT INTO counter VALUES (1)")
            with connection:
                _ = connection.execute("INSERT INTO counter VALUES (2)")
                with pytest.raises(ValueError, match="inner rollback"), connection:
                    _ = connection.execute("INSERT INTO counter VALUES (3)")
                    raise ValueError("inner rollback")
                assert connection.in_transaction
            _ = connection.execute("INSERT INTO counter VALUES (4)")
            return _values(connection)

        assert await connections.run_write(nested) == (1, 2, 4)
        assert not await connections._writer.in_transaction
        with pytest.raises(ValueError, match="legacy rollback"):
            async with connections.writer() as writer:
                _ = await writer.execute("INSERT INTO counter VALUES (5)")
                assert await connections.run_write(_values) == (1, 2, 4, 5)
                raise ValueError("legacy rollback")
        assert await connections.run_write(_values) == (1, 2, 4)
        assert not await connections._writer.in_transaction


async def test_outer_native_rollback_removes_released_nested_savepoint(tmp_path: Path) -> None:
    async with db.DatabaseConnections.managed(tmp_path / "carl.sqlite3") as connections:
        await _create(connections)

        def fail(connection: apsw.Connection) -> None:
            with connection:
                _ = connection.execute("INSERT INTO counter VALUES (1)")
            raise ValueError("outer rollback")

        with pytest.raises(ValueError, match="outer rollback"):
            await connections.run_write(fail)
        assert await connections.run_read(_values) == ()
        assert not connections._closed


async def test_invalid_mode_cannot_inject_a_transaction_statement() -> None:
    class InvalidModeConnection(apsw.Connection):
        transaction_mode: str = "IMMEDIATE; SELECT 1"

    with closing(InvalidModeConnection(":memory:")) as connection:
        state = db._WriteState(False)
        with pytest.raises(db.DatabaseWrapperError, match="transaction mode"):
            db._begin_write(connection, state, lambda _connection: None)
        assert not state.entry_attempted and not state.entered and not state.unusable
        assert not connection.in_transaction
