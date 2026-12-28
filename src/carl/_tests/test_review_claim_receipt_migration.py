"""Schema29 indexes owned claim receipts without changing retained work or reviews."""

# Exercise exact schema28 identity and transactional index/metadata rollback.
# pyright: reportPrivateUsage=false

import hashlib
import sqlite3
from contextlib import closing
from pathlib import Path

import pytest

from carl._tests.test_activity_network_migration import _schema27
from carl._tests.test_progress_migration import _assert_old_rows
from carl._tests.test_refresh_context_migration import _snapshot
from carl.io.db import DatabaseConnections
from carl.io.sqlite import (
    _ACTIVITY_NETWORK_INDEXES,
    _REVIEW_CLAIM_RECEIPT_INDEXES,
    _REVIEW_RETRACTION_SCHEMA,
    _SCHEMA,
    Database,
)

pytestmark = pytest.mark.anyio
_V28_SHA256 = "34d36d27c427c45af56408f5d5e860befceb69dbc6a0ec9619a0c62fb6132f10"


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


async def _schema28(path: Path) -> None:
    assert hashlib.sha256(
        _SCHEMA.replace(_REVIEW_CLAIM_RECEIPT_INDEXES, "")
        .replace(_REVIEW_RETRACTION_SCHEMA, "")
        .encode()
    ).hexdigest() == (_V28_SHA256)
    await _schema27(path)
    with closing(sqlite3.connect(path)) as connection:
        connection.executescript(_ACTIVITY_NETWORK_INDEXES)
        connection.executemany(
            "UPDATE schema_metadata SET value=? WHERE key=?",
            ((value, key) for key, value in Database._v28_metadata().items()),
        )
        connection.commit()


async def test_schema28_upgrade_preserves_all_retained_rows(tmp_path: Path) -> None:
    path = tmp_path / "carl.sqlite3"
    await _schema28(path)
    before = _snapshot(path)
    with pytest.raises(RuntimeError, match="upgrade"):
        async with Database.managed(path, allow_migration=False):
            pass
    async with Database.managed(path) as database:
        _assert_old_rows(path, before)
        async with database._connections.reader() as connection:
            index = await (
                await connection.execute(
                    "SELECT sql FROM sqlite_schema WHERE name='review_mutation_requests_acquired_claim'"
                )
            ).fetchone()
            assert index is not None
            assert "'$.lease.claim_token'" in str(index[0])
            assert "'$.lease.owner_identifier'" in str(index[0])
            assert await (await connection.execute("PRAGMA foreign_key_check")).fetchall() == []
    async with Database.managed(path, allow_migration=False):
        _assert_old_rows(path, before)


async def test_schema28_metadata_failure_rolls_back_index_creation(tmp_path: Path) -> None:
    path = tmp_path / "carl.sqlite3"
    await _schema28(path)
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
        assert dict(connection.execute("SELECT key,value FROM schema_metadata")) == (
            Database._v28_metadata()
        )
        assert not connection.execute(
            "SELECT name FROM sqlite_schema WHERE name='review_mutation_requests_acquired_claim'"
        ).fetchall()


async def test_unknown_schema28_hash_is_rejected_without_changes(tmp_path: Path) -> None:
    path = tmp_path / "carl.sqlite3"
    await _schema28(path)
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
