"""Checkpoint SQL batches preserve publication fences and cancellation rollback."""

# Observe genuine transaction/controller boundaries and immutable evidence rows.
# pyright: reportPrivateUsage=false

from __future__ import annotations

import threading
from pathlib import Path
from typing import TYPE_CHECKING, cast

import anyio
import apsw.aio
import pytest

from carl._tests.test_checkpoint_publication_preparation import _bytes, _lease, _publish
from carl._tests.test_fair_discovery_native import _controller as _controller
from carl._tests.test_fair_discovery_native import anyio_backend as anyio_backend
from carl._tests.test_stage_storage import _scalar
from carl.core.models import NamedOutput, RecordDraft
from carl.io import checkpoint_publication
from carl.io.sqlite import Database, LeaseLostError

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from apsw import Connection, SQLiteValue

pytestmark = pytest.mark.anyio
type Send = Callable[[object, Callable[[], object]], Awaitable[object]]


def _image() -> RecordDraft:
    return RecordDraft(
        identifier="saved-image",
        kind=("carl", "facebook", "image_result"),
        schema_version=1,
        value={"state": "saved", "source_photo_id": "photo-1"},
    )


async def _snapshot(database: Database) -> dict[str, list[tuple[SQLiteValue, ...]]]:
    tables = (
        "work_items",
        "operations",
        "objects",
        "records",
        "artifacts",
        "external_artifacts",
        "content",
        "operation_inputs",
        "operation_outputs",
        "saved_image_lookup",
        "work_progress_clock",
        "work_progress_revisions",
        "progress_notification_clock",
        "progress_notifications",
    )
    async with database._connections.reader() as connection:
        result: dict[str, list[tuple[SQLiteValue, ...]]] = {}
        for table in tables:
            cursor = await connection.execute(f"SELECT * FROM {table}")
            result[table] = [tuple(row) for row in await cursor.fetchall()]
        return result


async def test_checkpoint_mutations_use_one_handoff_after_public_fences(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    handoffs = 0
    counting = False
    threads: list[int] = []

    def wrap(original: Send) -> Send:
        async def send(controller: object, call: Callable[[], object]) -> object:
            nonlocal handoffs
            if counting:
                handoffs += 1
            return await original(controller, call)

        return send

    for controller in (apsw.aio.AnyIO, apsw.aio.Trio, apsw.aio.AsyncIO):
        monkeypatch.setattr(controller, "send", wrap(cast("Send", cast(object, controller.send))))
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        lease = await _lease(database)
        bound = database._require_bound_operation
        publish = checkpoint_publication.publish
        before = await database.work_progress_watermark()

        async def fenced(*args: object, **kwargs: object) -> None:
            nonlocal counting
            await cast("Callable[..., Awaitable[None]]", bound)(*args, **kwargs)
            counting = True

        def callback(connection: Connection, **kwargs: object) -> bool:
            nonlocal counting
            threads.append(threading.get_native_id())
            try:
                return cast("Callable[..., bool]", publish)(connection, **kwargs)
            finally:
                counting = False

        monkeypatch.setattr(database, "_require_bound_operation", fenced)
        monkeypatch.setattr(checkpoint_publication, "publish", callback)
        result = {"page": 1}
        await _publish(
            database,
            lease,
            records=(_image(),),
            artifacts=(_bytes("body-1"), _bytes("body-2")),
            outputs=(NamedOutput(name=("image",), object_identifier="saved-image"),),
            result=result,
        )
        assert handoffs == 1
        assert len(threads) == 1 and threads[0] != threading.get_native_id()
        assert (await database.work("work"))["result"] == result
        assert (await database.operation(lease.definition.operation_identifier))["result"] == result
        assert await _scalar(database, "SELECT count(*) FROM content") == 1
        assert await _scalar(database, "SELECT count(*) FROM artifacts") == 2
        assert await _scalar(database, "SELECT count(*) FROM saved_image_lookup") == 1
        assert await database.work_progress_watermark() > before


async def test_late_native_publication_failure_rolls_back_all_evidence_and_progress(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        lease = await _lease(database)
        before = await _snapshot(database)
        publish = checkpoint_publication.publish

        def fail(connection: Connection, **kwargs: object) -> bool:
            assert cast("Callable[..., bool]", publish)(connection, **kwargs)
            raise OSError("injected after checkpoint publication")

        monkeypatch.setattr(checkpoint_publication, "publish", fail)
        with pytest.raises(OSError, match="injected after checkpoint publication"):
            await _publish(
                database,
                lease,
                records=(_image(),),
                artifacts=(_bytes("body"),),
                outputs=(NamedOutput(name=("image",), object_identifier="saved-image"),),
                result={"page": 1},
            )
        assert await _snapshot(database) == before


@pytest.mark.parametrize("target", ("operation", "work"))
async def test_final_native_update_failures_preserve_errors_and_rollback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, target: str
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        lease = await _lease(database)
        before = await _snapshot(database)
        publish = checkpoint_publication.publish

        def change_fence(connection: Connection, **kwargs: object) -> bool:
            if target == "operation":
                connection.execute("UPDATE operations SET state='completed'")
            else:
                connection.execute("UPDATE work_items SET lease_token='changed' WHERE id='work'")
            return cast("Callable[..., bool]", publish)(connection, **kwargs)

        monkeypatch.setattr(checkpoint_publication, "publish", change_fence)
        expected_error = RuntimeError if target == "operation" else LeaseLostError
        message = "Operation was not in started state" if target == "operation" else "lease changed"
        with pytest.raises(expected_error, match=message):
            await _publish(database, lease, records=(_image(),), result={"page": 1})
        assert await _snapshot(database) == before


async def test_cancelled_native_publication_drains_before_rollback_and_writer_transfer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        lease = await _lease(database)
        before = await _snapshot(database)
        started, release, finished = threading.Event(), threading.Event(), threading.Event()
        contender_started, contender_entered = anyio.Event(), anyio.Event()
        scopes: list[anyio.CancelScope] = []
        publish = checkpoint_publication.publish

        def block(connection: Connection, **kwargs: object) -> bool:
            try:
                published = cast("Callable[..., bool]", publish)(connection, **kwargs)
                started.set()
                assert release.wait(2), "Test must release its bounded native callback"
                return published
            finally:
                finished.set()

        monkeypatch.setattr(checkpoint_publication, "publish", block)

        async def owner() -> None:
            with anyio.CancelScope() as scope:
                scopes.append(scope)
                await _publish(
                    database,
                    lease,
                    records=(_image(),),
                    artifacts=(_bytes("body"),),
                    result={"page": 1},
                )

        async def contender() -> None:
            contender_started.set()
            async with database.transaction():
                assert finished.is_set()
                assert await _snapshot(database) == before
                contender_entered.set()

        async with anyio.create_task_group() as tasks:
            try:
                tasks.start_soon(owner)
                with anyio.fail_after(2):
                    while not started.is_set():
                        await anyio.sleep(0.001)
                scopes[0].cancel()
                tasks.start_soon(contender)
                await contender_started.wait()
                await anyio.sleep(0.02)
                assert not contender_entered.is_set()
            finally:
                release.set()
            with anyio.fail_after(2):
                await contender_entered.wait()
