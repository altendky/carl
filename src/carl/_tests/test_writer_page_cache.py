"""Writer page-cache targets remain bounded, connection-local, and reader-independent."""

# Inspect real pool settings and cleanup after injected startup failures.
# pyright: reportPrivateUsage=false

from __future__ import annotations

from contextlib import closing
from pathlib import Path
from typing import TYPE_CHECKING, cast

import apsw
import pytest

from carl._tests.test_fair_discovery_native import _controller as _controller
from carl._tests.test_fair_discovery_native import anyio_backend as anyio_backend
from carl.io import db as db_io
from carl.io.db import DEFAULT_WRITER_CACHE_KIB, DatabaseConnections, DatabaseWrapperError
from carl.io.sqlite import Database

if TYPE_CHECKING:
    from apsw import AsyncConnection, SQLiteValue

pytestmark = pytest.mark.anyio


async def _pragma(connection: AsyncConnection, name: str) -> SQLiteValue:
    assert name in {
        "cache_size",
        "cache_spill",
        "foreign_keys",
        "query_only",
        "synchronous",
        "journal_mode",
    }
    row = await (await connection.execute(f"PRAGMA {name}")).fetchone()
    assert row is not None
    return row[0]


@pytest.mark.parametrize("budget", (None, 1, 4096, 262_144))
async def test_writer_target_does_not_change_reader_or_durability_configuration(
    tmp_path: Path, budget: int | None
) -> None:
    path = tmp_path / "carl.sqlite3"
    default: tuple[SQLiteValue, ...] | None = None
    with closing(apsw.Connection(str(path))) as raw:
        default = raw.execute("PRAGMA cache_size").fetchone()
    assert default is not None
    managed = (
        DatabaseConnections.managed(path)
        if budget is None
        else DatabaseConnections.managed(path, writer_cache_kib=budget)
    )
    async with managed as pool:
        assert await _pragma(pool._writer, "cache_size") == -(
            DEFAULT_WRITER_CACHE_KIB if budget is None else budget
        )
        assert await _pragma(pool._writer, "query_only") == 0
        assert await _pragma(pool._writer, "foreign_keys") == 1
        assert await _pragma(pool._writer, "synchronous") == 2
        assert await _pragma(pool._writer, "journal_mode") == "wal"
        spill = await _pragma(pool._writer, "cache_spill")
        assert isinstance(spill, int) and spill > 0
        assert pool._writer.transaction_mode == "IMMEDIATE"
        assert len(pool._readers) == 4
        for reader in pool._readers:
            assert await _pragma(reader, "cache_size") == default[0]
            assert await _pragma(reader, "query_only") == 1
            assert await _pragma(reader, "foreign_keys") == 1
            assert reader.transaction_mode == "DEFERRED"


@pytest.mark.parametrize("budget", (None, 1024))
async def test_database_boundary_forwards_writer_target(tmp_path: Path, budget: int | None) -> None:
    path = tmp_path / "carl.sqlite3"
    managed = (
        Database.managed(path, initialize=True)
        if budget is None
        else Database.managed(path, initialize=True, writer_cache_kib=budget)
    )
    async with managed as database, database._connections.writer() as connection:
        assert await _pragma(connection, "cache_size") == -(
            DEFAULT_WRITER_CACHE_KIB if budget is None else budget
        )


async def test_writer_cache_override_does_not_persist_across_raw_reopen(tmp_path: Path) -> None:
    path = tmp_path / "carl.sqlite3"
    cache_before: tuple[SQLiteValue, ...] | None = None
    with closing(apsw.Connection(str(path))) as raw:
        cache_before = raw.execute("PRAGMA cache_size").fetchone()
    assert cache_before is not None
    async with DatabaseConnections.managed(path, writer_cache_kib=1024) as pool:
        assert await _pragma(pool._writer, "cache_size") == -1024
    with closing(apsw.Connection(str(path))) as raw:
        assert raw.execute("PRAGMA cache_size").fetchone() == cache_before


@pytest.mark.parametrize("entry", ("pool", "database"))
@pytest.mark.parametrize("budget", (True, False, None, "65536", 1.5, 0, -1, 262_145))
async def test_invalid_writer_budget_is_rejected_before_creating_files(
    tmp_path: Path, entry: str, budget: object
) -> None:
    path = tmp_path / "not-created" / "carl.sqlite3"
    with pytest.raises(ValueError, match="Writer page-cache budget"):
        if entry == "pool":
            async with DatabaseConnections.managed(path, writer_cache_kib=cast(int, budget)):
                pytest.fail("Invalid cache budget unexpectedly opened a pool")
        else:
            async with Database.managed(path, initialize=True, writer_cache_kib=cast(int, budget)):
                pytest.fail("Invalid cache budget unexpectedly opened a database")
    assert not path.parent.exists()


@pytest.mark.parametrize("failure", ("readback_mismatch", "readback_error", "reader_setup"))
async def test_cache_startup_failure_closes_owned_connections_and_allows_reopen(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    path = tmp_path / "carl.sqlite3"
    closed: list[DatabaseConnections] = []
    rows = db_io._rows
    configure = db_io._configure_connection
    close = DatabaseConnections.aclose

    async def injected_rows(
        connection: AsyncConnection, statement: str, bindings: apsw.Bindings | None = None
    ) -> list[tuple[SQLiteValue, ...]]:
        if statement == "PRAGMA cache_size":
            if failure == "readback_mismatch":
                return [(0,)]
            if failure == "readback_error":
                raise OSError("injected cache readback failure")
        return await rows(connection, statement, bindings)

    async def injected_configure(
        connection: AsyncConnection, *, query_only: bool, busy_timeout_ms: int
    ) -> None:
        await configure(connection, query_only=query_only, busy_timeout_ms=busy_timeout_ms)
        if failure == "reader_setup" and query_only:
            raise OSError("injected reader setup failure")

    async def recorded_close(
        pool: DatabaseConnections, *, primary_error: BaseException | None = None
    ) -> None:
        closed.append(pool)
        await close(pool, primary_error=primary_error)

    with monkeypatch.context() as patch:
        patch.setattr(db_io, "_rows", injected_rows)
        patch.setattr(db_io, "_configure_connection", injected_configure)
        patch.setattr(DatabaseConnections, "aclose", recorded_close)
        error = DatabaseWrapperError if failure == "readback_mismatch" else OSError
        message = (
            "page-cache budget did not match" if failure == "readback_mismatch" else "injected"
        )
        with pytest.raises(error, match=message):
            async with DatabaseConnections.managed(path):
                pytest.fail("Injected startup failure unexpectedly yielded a pool")
    assert len(closed) == 1
    pool = closed[0]
    assert pool._fully_closed
    assert id(pool._writer) in pool._closed_resource_identifiers
    assert all(id(reader) in pool._closed_resource_identifiers for reader in pool._readers)
    assert len(pool._readers) == (1 if failure == "reader_setup" else 0)
    async with DatabaseConnections.managed(path, create=False, writer_cache_kib=2048) as reopened:
        assert await _pragma(reopened._writer, "cache_size") == -2048
