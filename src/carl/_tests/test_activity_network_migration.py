"""Schema28 adds network read coverage without changing retained history."""

# Preserve exact schema27 identity and prove transactional index/metadata rollback.
# pyright: reportPrivateUsage=false

import hashlib
import sqlite3
from contextlib import closing
from pathlib import Path

import pytest

from carl._tests.test_progress_migration import _assert_old_rows
from carl._tests.test_refresh_context_migration import _schema26, _snapshot
from carl.io.db import DatabaseConnections
from carl.io.sqlite import (
    _ACTIVITY_NETWORK_INDEXES,
    _REFRESH_CONTEXT_INDEXES,
    _REVIEW_CLAIM_RECEIPT_INDEXES,
    _REVIEW_RETRACTION_SCHEMA,
    _SCHEMA,
    Database,
)

pytestmark = pytest.mark.anyio
_V27_SHA256 = "162522aaf26c60124e8be3784cde104b3569f5d2f792516a146dad21f239d77d"


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


async def _schema27(path: Path) -> None:
    assert hashlib.sha256(
        _SCHEMA.replace(_ACTIVITY_NETWORK_INDEXES, "")
        .replace(_REVIEW_CLAIM_RECEIPT_INDEXES, "")
        .replace(_REVIEW_RETRACTION_SCHEMA, "")
        .encode()
    ).hexdigest() == (_V27_SHA256)
    await _schema26(path)
    with closing(sqlite3.connect(path)) as connection:
        connection.executescript(_REFRESH_CONTEXT_INDEXES)
        connection.executemany(
            "UPDATE schema_metadata SET value=? WHERE key=?",
            ((value, key) for key, value in Database._v27_metadata().items()),
        )
        connection.commit()


async def test_schema27_upgrade_preserves_all_rows(tmp_path: Path) -> None:
    path = tmp_path / "carl.sqlite3"
    await _schema27(path)
    before = _snapshot(path)
    with pytest.raises(RuntimeError, match="upgrade"):
        async with Database.managed(path, allow_migration=False):
            pass
    async with Database.managed(path) as database:
        _assert_old_rows(path, before)
        async with database._connections.reader() as connection:
            columns = await (
                await connection.execute("PRAGMA index_info(network_activities_status)")
            ).fetchall()
            assert [row[2] for row in columns] == ["id", "state", "ended_at_utc_ns"]
            assert await (await connection.execute("PRAGMA foreign_key_check")).fetchall() == []
    async with Database.managed(path, allow_migration=False):
        _assert_old_rows(path, before)


async def test_schema27_metadata_failure_rolls_back_index_creation(tmp_path: Path) -> None:
    path = tmp_path / "carl.sqlite3"
    await _schema27(path)
    before = _snapshot(path)

    def fail_metadata(_cursor: object, sql: str, bindings: object) -> bool:
        if (
            sql.startswith("UPDATE schema_metadata")
            and isinstance(bindings, tuple)
            and bindings[1] == "schema_version"
        ):
            raise RuntimeError("injected metadata failure")
        return True

    async with DatabaseConnections.managed(path, create=False) as connections:
        database = Database(path, connections)
        async with connections.writer() as connection:
            connection.set_exec_trace(fail_metadata)
            try:
                with pytest.raises(RuntimeError, match="injected metadata failure"):
                    await database.migrate()
            finally:
                connection.set_exec_trace(None)
    assert _snapshot(path) == before
    with closing(sqlite3.connect(path)) as connection:
        assert (
            dict(connection.execute("SELECT key,value FROM schema_metadata"))
            == Database._v27_metadata()
        )
        assert (
            connection.execute(
                "SELECT name FROM sqlite_schema WHERE name='network_activities_status'"
            ).fetchall()
            == []
        )


async def test_unknown_schema27_hash_is_rejected_without_changes(tmp_path: Path) -> None:
    path = tmp_path / "carl.sqlite3"
    await _schema27(path)
    with closing(sqlite3.connect(path)) as connection:
        connection.execute(
            "UPDATE schema_metadata SET value=? WHERE key='schema_definition_sha256'", ("0" * 64,)
        )
        connection.commit()
        ddl = connection.execute("SELECT * FROM sqlite_schema ORDER BY name").fetchall()
    before = _snapshot(path)
    with pytest.raises(RuntimeError, match="schema"):
        async with Database.managed(path):
            pass
    assert _snapshot(path) == before
    with closing(sqlite3.connect(path)) as connection:
        assert connection.execute("SELECT * FROM sqlite_schema ORDER BY name").fetchall() == ddl
