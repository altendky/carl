"""Advisory winners keep scope, fresh readiness and ordinary scan progress."""

# Real point queries validate metadata; synthetic receivers isolate idle-lane races.
# pyright: reportPrivateUsage=false

from pathlib import Path

import anyio
import pytest

from carl._tests.test_fair_storage import _seed
from carl._tests.test_stage_handoff_reservations import (
    CAPABILITY as HANDOFF_CAPABILITY,
)
from carl._tests.test_stage_handoff_reservations import (
    _candidate,
    _Harness,
    _without_recovery,
)
from carl._tests.test_stage_handoff_reservations import (
    anyio_backend as anyio_backend,
)
from carl._tests.test_stage_storage import CAPABILITY, NOW, _definition, _enqueue
from carl.core.resources import ResourceRequest
from carl.core.work_dispatch import DispatchPage
from carl.io.sqlite import Database

pytestmark = pytest.mark.anyio


async def test_hint_point_reads_enforce_scope_readiness_and_keep_the_scan_cursor(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = [NOW + 1]
    harness = _Harness(((),))
    dispatcher = harness.dispatcher
    monkeypatch.setattr(harness, "utc_now_ns", lambda: clock[0])
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        for identifier in ("ready", "future", "terminal", "outside", "queued", "resident"):
            await _seed(database, identifier, root=identifier)
        await _enqueue(database, "unsupported", kind=("test", "unsupported"))
        await database.register_stage(
            _definition("unsupported", identifier="stage-unsupported"), created_at_utc_ns=NOW
        )
        await database.enable_fair_scheduling("test-host", NOW)
        async with database._connections.writer() as connection:
            await connection.execute(
                "UPDATE work_stages SET eligible_at_utc_ns=? WHERE id='stage-future'",
                (NOW + 10,),
            )
            await connection.execute("UPDATE work_items SET state='completed' WHERE id='terminal'")
        ordinary = await database.fair_dispatch_candidates(
            scope="test-host", supported_capabilities=(CAPABILITY,), now_utc_ns=clock[0], limit=1
        )
        assert ordinary.next_cursor is not None
        dispatcher._after = ordinary.next_cursor
        dispatcher._pass_time = clock[0]
        monkeypatch.setattr(harness, "database", database)
        for identifier in (
            "ready",
            "future",
            "terminal",
            "unsupported",
            "outside",
            "queued",
            "resident",
        ):
            dispatcher._prefer(identifier)
        # Scope/ownership can narrow after the hint was first captured.
        dispatcher.eligible_identifiers = (
            "ready",
            "future",
            "terminal",
            "unsupported",
            "queued",
            "resident",
        )
        dispatcher._queued.add("queued")
        harness.owned_work_identifiers = ("resident",)
        selected = await dispatcher._preferred_candidates((CAPABILITY,))
        assert tuple(item.work_item_identifier for item in selected) == ("ready",)
        assert not {"outside", "queued", "resident"}.intersection(dispatcher._preferred)
        assert "future" in dispatcher._preferred
        assert dispatcher._after is ordinary.next_cursor and dispatcher._pass_time == NOW + 1
        clock[0] = NOW + 10
        selected = await dispatcher._preferred_candidates((CAPABILITY,))
        assert {item.work_item_identifier for item in selected} == {"ready", "future"}
        assert dispatcher._after is ordinary.next_cursor and dispatcher._pass_time == NOW + 1
        # A returned hint remains advisory until a receiver actually takes it.
        assert "ready" in dispatcher._preferred
        clock[0] = max(dispatcher._preferred.values())
        assert await dispatcher._preferred_candidates((CAPABILITY,)) == ()
        assert dispatcher._preferred == {}


async def test_hint_queue_is_bounded_and_repeated_winners_do_not_evict_peers() -> None:
    harness = _Harness(((),))
    dispatcher = harness.dispatcher
    dispatcher._prefer(None)
    assert dispatcher._preferred == {}
    for index in range(40):
        dispatcher._prefer(f"hint-{index:02}")
    assert len(dispatcher._preferred) == 32
    assert "hint-00" not in dispatcher._preferred and "hint-39" in dispatcher._preferred
    before = set(dispatcher._preferred)
    dispatcher._prefer("hint-20")
    assert set(dispatcher._preferred) == before


async def test_cpu_hint_survives_metadata_only_idle_receivers_until_handoff(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    busy = _candidate("busy", ResourceRequest(name="cpu"))
    preferred = _candidate("preferred", ResourceRequest(name="cpu"))
    metadata = _candidate("metadata")
    harness = _Harness(((busy, preferred), (metadata,), ()))
    harness.dispatcher.execution_count = 1
    _without_recovery(monkeypatch)

    async def point(**arguments: object) -> DispatchPage:
        assert arguments["supported_capabilities"] == (HANDOFF_CAPABILITY,)
        assert arguments["eligible_identifiers"] == ("preferred",)
        return DispatchPage(items=(preferred,), next_cursor=preferred.cursor, has_more=False)

    monkeypatch.setattr(harness, "dispatch_candidates", point, raising=False)
    with anyio.fail_after(5):
        async with anyio.create_task_group() as tasks:
            tasks.start_soon(harness.dispatcher.run)
            await harness.event("entered-busy").wait()
            harness.offered.clear()
            harness.dispatcher._prefer("preferred")
            await harness.event("executed-metadata").wait()
            assert "preferred" in harness.dispatcher._preferred
            assert "preferred" not in harness.offered
            harness.allow_cpu.set()
            harness.finish_execution.set()
            await harness.event("executed-preferred").wait()
            assert "preferred" not in harness.dispatcher._preferred
            tasks.cancel_scope.cancel()
