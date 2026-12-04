"""Schema27 indexes preserve execution and evidence while bounding refresh status."""

# Exercise exact historical schema identity and transactional DDL rollback.
# pyright: reportPrivateUsage=false

import hashlib
import sqlite3
from contextlib import closing
from pathlib import Path

import pytest

from carl._tests.test_logical_execution_storage import _setup
from carl._tests.test_progress_migration import _assert_old_rows
from carl._tests.test_stage_storage import NOW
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
_V26_SHA256 = "b4d07d46059bedc4c8df0b5adf8eeb838b68a3bd2dd90447eca3d990f55d76b4"


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


def _snapshot(path: Path) -> dict[str, tuple[tuple[str, ...], tuple[tuple[object, ...], ...]]]:
    # Unlike older migration fixtures, include every logical checkpoint, owner,
    # request budget and authorization as well as immutable evidence.
    with closing(sqlite3.connect(path)) as connection:
        return {
            name: (
                tuple(row[1] for row in connection.execute(f'PRAGMA table_info("{name}")')),
                tuple(sorted(connection.execute(f'SELECT * FROM "{name}"'), key=repr)),
            )
            for (name,) in connection.execute(
                "SELECT name FROM sqlite_schema WHERE type='table' AND name!='schema_metadata'"
            )
        }


async def _schema26(path: Path) -> None:
    assert hashlib.sha256(
        _SCHEMA.replace(_REFRESH_CONTEXT_INDEXES, "")
        .replace(_ACTIVITY_NETWORK_INDEXES, "")
        .replace(_REVIEW_CLAIM_RECEIPT_INDEXES, "")
        .replace(_REVIEW_RETRACTION_SCHEMA, "")
        .encode()
    ).hexdigest() == (_V26_SHA256)
    async with Database.managed(path, initialize=True) as database:
        storage, execution = await _setup(database)
        authorization = await storage.authorize_request(
            execution,
            command_identifier="authorize",
            request_identifier="paid-page",
            budget_identifier="page",
            now_utc_ns=NOW,
        )
        _ = await storage.checkpoint(
            authorization.execution,
            command_identifier="paid-checkpoint",
            result={"paid": "retained"},
            resume_descriptor={"stage": "publish"},
            now_utc_ns=NOW,
        )
    with closing(sqlite3.connect(path)) as connection:
        connection.execute("DROP INDEX work_requests_refresh_work")
        connection.execute("DROP INDEX work_requests_refresh_run")
        connection.execute("DROP INDEX work_items_completed_facebook_image_extraction")
        connection.execute("DROP INDEX network_activities_status")
        connection.execute("DROP INDEX review_mutation_requests_acquired_claim")
        connection.execute("DROP TABLE review_listing_retractions")
        connection.executemany(
            "UPDATE schema_metadata SET value=? WHERE key=?",
            ((value, key) for key, value in Database._v26_metadata().items()),
        )
        connection.commit()


async def test_schema26_context_indexes_preserve_all_existing_rows(tmp_path: Path) -> None:
    path = tmp_path / "carl.sqlite3"
    await _schema26(path)
    before = _snapshot(path)
    # Request clients must not perform an unexpected index build during a tool call.
    with pytest.raises(RuntimeError, match=r"schema|upgrade"):
        async with Database.managed(path, allow_migration=False):
            pass
    async with Database.managed(path) as database:
        _assert_old_rows(path, before)
        async with database._connections.reader() as connection:
            names = {
                str(row[1])
                for row in await (
                    await connection.execute("PRAGMA index_list(work_requests)")
                ).fetchall()
            }
            assert {"work_requests_refresh_work", "work_requests_refresh_run"} <= names
            assert (
                await (
                    await connection.execute(
                        "SELECT 1 FROM sqlite_schema WHERE name='work_items_completed_facebook_image_extraction'"
                    )
                ).fetchone()
            ) is not None
            assert await (await connection.execute("PRAGMA foreign_key_check")).fetchall() == []
    async with Database.managed(path, allow_migration=False):
        _assert_old_rows(path, before)


async def test_schema26_index_failure_rolls_back_index_and_metadata(tmp_path: Path) -> None:
    path = tmp_path / "carl.sqlite3"
    await _schema26(path)
    before = _snapshot(path)

    def fail_second(_cursor: object, statement: str, _bindings: object) -> bool:
        if statement.lstrip().startswith("CREATE INDEX IF NOT EXISTS work_requests_refresh_run"):
            raise RuntimeError("injected second index failure")
        return True

    async with DatabaseConnections.managed(path, create=False) as connections:
        database = Database(path, connections)
        async with connections.writer() as connection:
            connection.set_exec_trace(fail_second)
            try:
                with pytest.raises(RuntimeError, match="injected second index failure"):
                    await database.migrate()
            finally:
                connection.set_exec_trace(None)
    assert _snapshot(path) == before
    with closing(sqlite3.connect(path)) as connection:
        assert dict(connection.execute("SELECT key,value FROM schema_metadata")) == (
            Database._v26_metadata()
        )
        assert (
            connection.execute(
                "SELECT name FROM sqlite_schema WHERE name IN "
                "('work_requests_refresh_work','work_requests_refresh_run',"
                "'work_items_completed_facebook_image_extraction')"
            ).fetchall()
            == []
        )


async def test_schema26_unknown_hash_is_rejected_without_changes(tmp_path: Path) -> None:
    path = tmp_path / "carl.sqlite3"
    await _schema26(path)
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
