"""Native intake retains every edge atomically with one controller handoff."""

# Private SQLite fixtures inspect physical callback and transaction boundaries.
# pyright: reportPrivateUsage=false

from __future__ import annotations

import threading
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import TYPE_CHECKING, cast

import anyio
import apsw.aio
import pytest

from carl._tests.test_fair_discovery_native import _controller as _controller
from carl._tests.test_fair_discovery_native import anyio_backend as anyio_backend
from carl._tests.test_fair_storage import _seed
from carl._tests.test_logical_execution_storage import _rows, _setup
from carl._tests.test_stage_storage import KIND, NOW
from carl._tests.test_worker import _definition
from carl.core.work import (
    HoldoffDecision,
    SchedulingScope,
    SchedulingScopeKind,
    UniformHoldoffConstraint,
    WorkCancellationRequestedError,
    WorkRequester,
)
from carl.io import work_intake_native
from carl.io.sqlite import Database

if TYPE_CHECKING:
    from apsw import Connection

    from carl.core.work import EnqueueResult

pytestmark = pytest.mark.anyio
type Send = Callable[[object, Callable[[], object]], Awaitable[object]]


def _request(identifier: str, parent: str | None = "parent") -> WorkRequester:
    return WorkRequester(
        request_identifier=identifier,
        kind=("carl", "ebay", "search_refresh", "image"),
        identifier=parent or "root",
        parent_work_identifier=parent,
        context={},
    )


async def test_atomic_bundle_uses_actual_dedup_child_and_preserves_every_request_audit(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        _ = await _seed(database, "parent", root="root", workspace="workspace", register=False)
        first = await database.enqueue_work_with_requests(
            _definition(identifier="first", kind=KIND),
            _request("one"),
            event_identifier="one",
            enqueued_at_utc_ns=NOW,
            additional_requests=((_request("two"), "two"),),
        )
        alias = _definition(identifier="alias", kind=KIND).model_copy(
            update={"deduplication_identity": ("first",)}
        )
        shared = await database.enqueue_work_with_requests(
            alias,
            _request("three"),
            event_identifier="three",
            enqueued_at_utc_ns=NOW,
            additional_requests=((_request("four"), "four"),),
        )
        assert first.created and not shared.created and shared.work_item_identifier == "first"
        assert await _rows(database, "SELECT id FROM work_items ORDER BY id") == [
            ("first",),
            ("parent",),
        ]
        assert await _rows(
            database,
            "SELECT id,work_item_id FROM work_requests WHERE work_item_id='first' ORDER BY id",
        ) == [("four", "first"), ("one", "first"), ("three", "first"), ("two", "first")]
        assert await _rows(
            database,
            "SELECT event_kind,count(*) FROM work_events WHERE work_item_id='first' GROUP BY event_kind",
        ) == [("enqueued", 1), ("requester_attached", 3)]
        assert await _rows(
            database, "SELECT parent_work_id,child_work_id FROM work_consumer_edges"
        ) == [("parent", "first")]
        assert (await database.work_scheduling("first")) == (
            await database.work_scheduling("parent")
        )
        async with database._connections.writer() as connection:
            _ = await connection.execute("UPDATE work_items SET state='completed' WHERE id='first'")
        await database.attach_work_request(
            "first", _request("terminal"), event_identifier="terminal", requested_at_utc_ns=NOW
        )
        assert await _rows(
            database, "SELECT count(*) FROM work_requests WHERE work_item_id='first'"
        ) == [(5,)]


async def test_late_attachment_failure_rolls_back_entire_bundle(tmp_path: Path) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        _ = await _seed(database, "parent", root="root", register=False)
        before = await database.work_progress_watermark()
        with pytest.raises(apsw.ConstraintError):
            _ = await database.enqueue_work_with_requests(
                _definition(identifier="child", kind=KIND),
                _request("one"),
                event_identifier="same-event",
                enqueued_at_utc_ns=NOW,
                additional_requests=((_request("two"), "same-event"),),
            )
        assert await _rows(database, "SELECT id FROM work_items") == [("parent",)]
        for table in ("work_consumer_edges", "work_dependencies"):
            assert await _rows(database, f"SELECT count(*) FROM {table}") == [(0,)]
        assert await database.work_progress_watermark() == before
        assert await _rows(
            database, "SELECT count(*) FROM work_requests WHERE id IN ('one','two')"
        ) == [(0,)]


async def test_explicit_parent_remains_cancellation_ancestry_without_context_hints(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        _ = await _seed(database, "parent", root="root", register=False)
        request = _request("opaque-child").model_copy(
            update={"identifier": "opaque", "context": {}}
        )
        _ = await database.enqueue_work(
            _definition(identifier="child", kind=KIND),
            request,
            event_identifier="child",
            enqueued_at_utc_ns=NOW,
        )
        _ = await database.cancel_work(
            "parent", reason="stop", caller="test", requested_at_utc_ns=NOW
        )
        assert (await database.work("child"))["state"] == "cancelled"


async def test_logical_cancelled_explicit_parent_rejects_new_work_and_terminal_attachment(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        _ = await _setup(database)
        _ = await database.enqueue_work(
            _definition(identifier="terminal", kind=KIND),
            _request("terminal-start", None),
            event_identifier="terminal-start",
            enqueued_at_utc_ns=NOW,
        )
        async with database._connections.writer() as connection:
            _ = await connection.execute(
                "UPDATE work_items SET state='completed' WHERE id='terminal'"
            )
        _ = await database.cancel_work(
            "work", reason="stop", caller="test", requested_at_utc_ns=NOW
        )
        assert await _rows(database, "SELECT state FROM work_items WHERE id='work'") == [
            ("pending",)
        ]
        # The requester identifier/context deliberately contain no ancestry hint.
        request = _request("forbidden", "work").model_copy(
            update={"identifier": "opaque", "context": {}}
        )
        with pytest.raises(WorkCancellationRequestedError):
            _ = await database.enqueue_work(
                _definition(identifier="child", kind=KIND),
                request,
                event_identifier="forbidden",
                enqueued_at_utc_ns=NOW,
            )
        with pytest.raises(WorkCancellationRequestedError):
            await database.attach_work_request(
                "terminal", request, event_identifier="forbidden", requested_at_utc_ns=NOW
            )
        assert await _rows(database, "SELECT count(*) FROM work_requests WHERE id='forbidden'") == [
            (0,)
        ]


async def test_exact_holdoff_is_sampled_once_and_bundle_bounds_precede_mutation(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        constraint = UniformHoldoffConstraint(
            identifier=("test", "holdoff"),
            scope=SchedulingScope(kind=SchedulingScopeKind.WORK_KIND, identity=KIND),
            minimum_ns=10,
            maximum_ns=20,
        )
        await database.register_constraint(constraint, registered_at_utc_ns=NOW)
        definition = _definition(identifier="child", kind=KIND)
        with pytest.raises(ValueError, match="exactly match"):
            _ = await database.enqueue_work(
                definition,
                _request("invalid", None),
                event_identifier="invalid",
                enqueued_at_utc_ns=NOW,
            )
        result = await database.enqueue_work_with_requests(
            definition,
            _request("one", None),
            event_identifier="one",
            enqueued_at_utc_ns=NOW,
            holdoff_decisions=(
                HoldoffDecision(constraint_identifier=constraint.identifier, sampled_delay_ns=15),
            ),
            additional_requests=((_request("two", None), "two"),),
        )
        assert result.eligible_at_utc_ns == NOW + 15
        with pytest.raises(ValueError, match="not resampled"):
            _ = await database.enqueue_work(
                definition,
                _request("repeat", None),
                event_identifier="repeat",
                enqueued_at_utc_ns=NOW,
                holdoff_decisions=(
                    HoldoffDecision(
                        constraint_identifier=constraint.identifier, sampled_delay_ns=15
                    ),
                ),
            )
        with pytest.raises(ValueError, match="requester edges"):
            _ = await database.enqueue_work_with_requests(
                _definition(identifier="oversize", kind=KIND),
                _request("primary", None),
                event_identifier="primary",
                enqueued_at_utc_ns=NOW,
                additional_requests=tuple(
                    (_request(f"edge-{index}", None), f"event-{index}") for index in range(32)
                ),
            )
        with pytest.raises(ValueError, match="prepared-input"):
            _ = await database.enqueue_work_with_requests(
                _definition(identifier="bytes", kind=KIND),
                _request("bytes", None).model_copy(update={"context": {"large": "x" * 1_048_576}}),
                event_identifier="bytes",
                enqueued_at_utc_ns=NOW,
            )
        assert await _rows(database, "SELECT id FROM work_items") == [("child",)]


async def test_bundle_is_one_native_callback_and_one_full_transaction(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = 0
    counting = False
    threads: list[int] = []

    def wrap(original: Send) -> Send:
        async def send(controller: object, callback: Callable[[], object]) -> object:
            nonlocal calls
            if counting:
                calls += 1
            return await original(controller, callback)

        return send

    for controller in (apsw.aio.AnyIO, apsw.aio.Trio, apsw.aio.AsyncIO):
        monkeypatch.setattr(controller, "send", wrap(cast("Send", cast(object, controller.send))))
    original = work_intake_native.enqueue_with_requests

    def native(
        connection: Connection,
        prepared: work_intake_native.PreparedEnqueue,
        requests: tuple[work_intake_native.PreparedRequest, ...],
    ) -> EnqueueResult:
        threads.append(threading.get_native_id())
        return original(connection, prepared, requests)

    monkeypatch.setattr(work_intake_native, "enqueue_with_requests", native)
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        counting = True
        try:
            _ = await database.enqueue_work_with_requests(
                _definition(identifier="child", kind=KIND),
                _request("one", None),
                event_identifier="one",
                enqueued_at_utc_ns=NOW,
                additional_requests=((_request("two", None), "two"),),
            )
        finally:
            counting = False
        # Begin, one native intake callback, commit, and cursor/snapshot disposal.
        assert calls == 4
        assert len(threads) == 1 and threads[0] != threading.get_native_id()
        assert await _rows(database, "PRAGMA synchronous") == [(2,)]


async def test_cancelled_native_intake_drains_before_rollback_and_writer_transfer(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    started, release, finished = threading.Event(), threading.Event(), threading.Event()
    original = work_intake_native.enqueue_with_requests

    def native(
        connection: Connection,
        prepared: work_intake_native.PreparedEnqueue,
        requests: tuple[work_intake_native.PreparedRequest, ...],
    ) -> EnqueueResult:
        result = original(connection, prepared, requests)
        started.set()
        assert release.wait(3)
        finished.set()
        return result

    monkeypatch.setattr(work_intake_native, "enqueue_with_requests", native)
    scopes: list[anyio.CancelScope] = []
    entered = anyio.Event()
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:

        async def owner() -> None:
            with anyio.CancelScope() as scope:
                scopes.append(scope)
                _ = await database.enqueue_work_with_requests(
                    _definition(identifier="child", kind=KIND),
                    _request("one", None),
                    event_identifier="one",
                    enqueued_at_utc_ns=NOW,
                )

        async def contender() -> None:
            async with database._connections.writer():
                assert finished.is_set()
                assert await _rows(database, "SELECT id FROM work_items") == []
                entered.set()

        async with anyio.create_task_group() as tasks:
            try:
                _ = tasks.start_soon(owner)
                with anyio.fail_after(2):
                    while not started.is_set():
                        await anyio.sleep(0.001)
                scopes[0].cancel()
                _ = tasks.start_soon(contender)
                await anyio.sleep(0.02)
                assert not entered.is_set()
            finally:
                release.set()
            with anyio.fail_after(2):
                await entered.wait()
