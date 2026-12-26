"""Owner reads preserve canonical keys and guards with fewer native handoffs."""

# Inspect real native query/handoff boundaries and durable ownership mutations.
# pyright: reportPrivateUsage=false

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, cast

import apsw.aio
import pytest

from carl._tests.test_fair_discovery_native import _controller as _controller
from carl._tests.test_fair_discovery_native import anyio_backend as anyio_backend
from carl._tests.test_fair_storage import _seed
from carl._tests.test_stage_storage import KIND, NOW, _enqueue
from carl.core.fair_scheduling import FairLane, SchedulingContext, SchedulingServiceClass
from carl.core.work import SchedulingScope, SchedulingScopeKind, WorkDefinition, WorkRequester
from carl.io import fair_scheduling as fair
from carl.io.sqlite import Database

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

pytestmark = pytest.mark.anyio
type Send = Callable[[object, Callable[[], object]], Awaitable[object]]


def _definition(identifier: str) -> WorkDefinition:
    return WorkDefinition(
        identifier=identifier,
        kind=KIND,
        payload_schema_version=1,
        payload={},
        deduplication_identity=("shared-child",),
        not_before_utc_ns=0,
        scopes=(
            SchedulingScope(kind=SchedulingScopeKind.OVERALL, identity=()),
            SchedulingScope(kind=SchedulingScopeKind.WORK_KIND, identity=KIND),
        ),
    )


async def _parent(database: Database, mode: str) -> tuple[SchedulingContext, str, str]:
    if mode == "canonical":
        await _seed(
            database,
            "parent",
            root="parent-root",
            workspace="workspace",
            service=SchedulingServiceClass.INTERACTIVE,
            register=False,
        )
        return (
            SchedulingContext(
                root_request_identifier="parent-root",
                workspace_identifier="workspace",
                service_class=SchedulingServiceClass.INTERACTIVE,
            ),
            '["root","parent-root"]',
            '["workspace","workspace"]',
        )
    await _enqueue(database, "parent")
    if mode == "unowned":
        async with database._connections.writer() as connection:
            await connection.execute("DELETE FROM work_scheduling WHERE work_item_id='parent'")
    return fair.LEGACY_CONTEXT, '["legacy"]', '["legacy"]'


def _request(
    identifier: str,
    *,
    parent: str | None = "parent",
    context: SchedulingContext | None = None,
) -> WorkRequester:
    return WorkRequester(
        request_identifier=identifier,
        kind=("carl", "facebook", "search_refresh", "item"),
        identifier="parent",
        parent_work_identifier=parent,
        scheduling=context,
        context={},
    )


@pytest.mark.parametrize("mode", ("canonical", "legacy", "unowned"))
@pytest.mark.parametrize("explicit", (False, True))
async def test_child_inherits_stored_keys_with_one_parent_lookup(
    tmp_path: Path, mode: str, explicit: bool
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        expected, root, workspace = await _parent(database, mode)
        lookups: list[str] = []

        def trace(_cursor: object, statement: str, bindings: object) -> bool:
            if "FROM work_scheduling WHERE work_item_id=?" in statement and bindings == ("parent",):
                lookups.append(statement)
            return True

        async with database._connections.writer() as connection:
            connection.set_exec_trace(trace)
            try:
                result = await database.enqueue_work(
                    _definition("child"),
                    _request("child-request", parent="parent" if explicit else None),
                    event_identifier="child-enqueued",
                    enqueued_at_utc_ns=NOW,
                )
            finally:
                connection.set_exec_trace(None)
            assert result.created
            assert len(lookups) == 1
            row = await (
                await connection.execute(
                    "SELECT root_request_identifier,workspace_key FROM work_scheduling WHERE work_item_id='child'"
                )
            ).fetchone()
            assert row == (root, workspace)
        assert await database.work_scheduling("child") == expected
        assert await database.work_scheduling("parent") == expected


async def test_existing_child_still_checks_parent_with_one_native_handoff(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls = 0
    counting = False

    def wrap(original: Send) -> Send:
        async def send(controller: object, call: Callable[[], object]) -> object:
            nonlocal calls
            if counting:
                calls += 1
            return await original(controller, call)

        return send

    for controller in (apsw.aio.AnyIO, apsw.aio.Trio, apsw.aio.AsyncIO):
        monkeypatch.setattr(controller, "send", wrap(cast("Send", cast(object, controller.send))))
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        _ = await _parent(database, "canonical")
        await _seed(database, "child", root="child-root", register=False)
        before = await database.work_scheduling("child")
        async with database._connections.writer() as connection:
            counting = True
            try:
                await fair.assign_owner(connection, "child", _request("another-request"))
            finally:
                counting = False
        assert calls == 1  # Both parent and existing-child checks share one callback.
        assert await database.work_scheduling("child") == before


@pytest.mark.parametrize("invalid", ("missing-parent", "mismatched-context"))
async def test_parent_guard_precedes_existing_child_short_circuit(
    tmp_path: Path, invalid: str
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        _ = await _parent(database, "canonical")
        await _seed(database, "child", root="child-root", register=False)
        lookups: list[object] = []

        def trace(_cursor: object, statement: str, bindings: object) -> bool:
            if "FROM work_scheduling WHERE work_item_id=?" in statement:
                lookups.append(bindings)
            return True

        request = _request(
            "invalid-request",
            parent="absent" if invalid == "missing-parent" else "parent",
            context=None
            if invalid == "missing-parent"
            else SchedulingContext(root_request_identifier="different"),
        )
        async with database._connections.writer() as connection:
            connection.set_exec_trace(trace)
            try:
                with pytest.raises(KeyError if invalid == "missing-parent" else ValueError):
                    await fair.assign_owner(connection, "child", request)
            finally:
                connection.set_exec_trace(None)
        assert ("child",) not in lookups
        with pytest.raises(KeyError, match="absent"):
            await database.work_scheduling("absent")
        assert (await database.work_scheduling("child")).root_request_identifier == "child-root"


class _Abort(Exception):
    pass


@pytest.mark.parametrize("mode", ("canonical", "legacy", "unowned"))
async def test_charge_preserves_stored_sequences_and_rollback_with_one_owner_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    calls = 0
    counting = False

    def wrap(original: Send) -> Send:
        async def send(controller: object, call: Callable[[], object]) -> object:
            nonlocal calls
            if counting:
                calls += 1
            return await original(controller, call)

        return send

    for controller in (apsw.aio.AnyIO, apsw.aio.Trio, apsw.aio.AsyncIO):
        monkeypatch.setattr(controller, "send", wrap(cast("Send", cast(object, controller.send))))
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        expected, root, workspace = await _parent(database, mode)
        await database.enable_fair_scheduling("test-host", NOW)
        if mode == "unowned":
            async with database._connections.writer() as connection:
                await connection.execute("DELETE FROM work_scheduling WHERE work_item_id='parent'")
        with pytest.raises(_Abort):
            async with database._connections.writer() as connection:
                counting = True
                try:
                    admission = await fair.charge(
                        connection,
                        scope="test-host",
                        lane=FairLane.CPU,
                        work_identifier="parent",
                        token="rolled-back",
                        now=NOW,
                    )
                finally:
                    counting = False
                assert admission.sequence == 1 and admission.scheduling == expected
                assert (
                    calls == 10
                )  # Native owner lookup and service projection each use one callback.
                raise _Abort
        assert await database.fair_admissions("test-host") == ()
        async with database._connections.writer() as connection:
            admission = await fair.charge(
                connection,
                scope="test-host",
                lane=FairLane.CPU,
                work_identifier="parent",
                token="committed",
                now=NOW + 1,
            )
            assert admission.sequence == 1 and admission.scheduling == expected
            assert await (
                await connection.execute(
                    "SELECT sequence FROM fair_root_service WHERE scope=? AND lane=? AND root_request_identifier=?",
                    ("test-host", "cpu", root),
                )
            ).fetchone() == (1,)
            assert await (
                await connection.execute(
                    "SELECT sequence FROM fair_workspace_service WHERE scope=? AND lane=? AND service_class=? AND workspace_key=?",
                    ("test-host", "cpu", expected.service_class.value, workspace),
                )
            ).fetchone() == (1,)
        assert len(await database.fair_admissions("test-host")) == 1


async def test_deduplicated_child_keeps_owner_and_failed_context_attachment_rolls_back(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        expected, _, _ = await _parent(database, "canonical")
        await _seed(database, "other-parent", root="other-root", register=False)
        first = await database.enqueue_work(
            _definition("child"),
            _request("first-request"),
            event_identifier="first-enqueued",
            enqueued_at_utc_ns=NOW,
        )
        second = await database.enqueue_work(
            _definition("ignored-child"),
            _request("second-request", parent="other-parent"),
            event_identifier="second-enqueued",
            enqueued_at_utc_ns=NOW + 1,
        )
        assert first.created and not second.created
        assert first.work_item_identifier == second.work_item_identifier == "child"
        assert await database.work_scheduling("child") == expected
        with pytest.raises(ValueError, match="canonical owner"):
            await database.enqueue_work(
                _definition("failed-child"),
                _request("failed-request", parent="other-parent", context=expected),
                event_identifier="failed-enqueued",
                enqueued_at_utc_ns=NOW + 2,
            )
        async with database._connections.reader() as connection:
            assert await (
                await connection.execute(
                    "SELECT count(*) FROM work_requests WHERE work_item_id='child'"
                )
            ).fetchone() == (2,)
            assert (
                await (
                    await connection.execute(
                        "SELECT 1 FROM work_requests WHERE id='failed-request'"
                    )
                ).fetchone()
                is None
            )
            assert (
                await (
                    await connection.execute("SELECT 1 FROM work_events WHERE id='failed-enqueued'")
                ).fetchone()
                is None
            )
        assert await database.work_scheduling("child") == expected
