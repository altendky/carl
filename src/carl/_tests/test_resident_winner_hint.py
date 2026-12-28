"""Resident fair declines route ordinary winners through advisory point discovery."""

# Real fair admission and resident ownership verify the feedback routing boundary.
# pyright: reportPrivateUsage=false

from __future__ import annotations

from contextlib import asynccontextmanager
from dataclasses import replace
from pathlib import Path
from time import time_ns
from typing import TYPE_CHECKING

import anyio
import pytest

from carl._tests.test_resident_sessions import _COMPONENT, _PROVENANCE, _Payload, _Session
from carl._tests.test_stage_storage import NOW
from carl.core.fair_scheduling import SchedulingContext
from carl.core.resources import ResourceRequest
from carl.core.stages import StageAttemptContext, StageDefinition, StageWaitKind, WaitWork
from carl.core.work import (
    SchedulingScope,
    SchedulingScopeKind,
    WorkCapability,
    WorkDefinition,
    WorkRequester,
)
from carl.core.worker import CompletedWork
from carl.io.resident_sessions import ResidentSessionPool
from carl.io.sqlite import Database
from carl.io.stage_dispatcher import StageDispatcher
from carl.io.stage_workers import StageHandlerRegistry, TypedStageHandler
from carl.io.stages import stage_manager

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

pytestmark = pytest.mark.anyio
KIND = ("test", "resident_hint")
STAGE_KIND = (*KIND, "phase")
CAPABILITY = WorkCapability(kind=KIND, payload_schema_version=1)


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


async def _work(
    database: Database, identifier: str, *, created: int, resource: str, step: int
) -> StageDefinition:
    await database.enqueue_work(
        WorkDefinition(
            identifier=identifier,
            kind=KIND,
            payload_schema_version=1,
            payload={},
            deduplication_identity=(identifier,),
            not_before_utc_ns=0,
            scopes=(
                SchedulingScope(kind=SchedulingScopeKind.OVERALL, identity=()),
                SchedulingScope(kind=SchedulingScopeKind.WORK_KIND, identity=KIND),
            ),
        ),
        WorkRequester(
            request_identifier="request-" + identifier,
            kind=("test",),
            identifier=identifier,
            context={},
            scheduling=SchedulingContext(root_request_identifier=identifier),
        ),
        event_identifier="enqueue-" + identifier,
        enqueued_at_utc_ns=created,
    )
    return StageDefinition(
        identifier="stage-" + identifier,
        work_item_identifier=identifier,
        operation_identifier="operation-" + identifier,
        kind=STAGE_KIND,
        payload={"step": step},
        resources=(ResourceRequest(name=resource),),
    )


async def test_resident_decline_routes_earlier_page_winner_without_bypassing_admission(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(
        tmp_path / "carl.sqlite3",
        initialize=True,
        resource_capacities={
            "cpu": 1,
            "http": 1,
            "resident_sessions": 1,
            "resident_state_bytes": 8,
        },
    ) as database:
        started = time_ns()
        manager = replace(
            stage_manager(database), utc_now_ns=lambda: NOW + time_ns() - started + 1_000_000_000
        )
        ordinary = await _work(database, "ordinary", created=NOW, resource="cpu", step=2)
        tail = await _work(database, "tail", created=NOW + 1, resource="cpu", step=2)
        resident = await _work(database, "resident", created=NOW + 2, resource="http", step=0)
        for stage in (ordinary, tail):
            await database.register_stage(stage, created_at_utc_ns=NOW)
        await database.enable_fair_scheduling(manager.resources.scope, NOW)
        page = await database.fair_dispatch_candidates(
            scope=manager.resources.scope,
            supported_capabilities=(CAPABILITY,),
            now_utc_ns=manager.utc_now_ns(),
            limit=1,
        )
        assert [item.work_item_identifier for item in page.items] == ["ordinary"]
        assert page.next_cursor is not None
        await database.cancel_work(
            "tail",
            reason="remove remaining scan candidate",
            caller="test",
            requested_at_utc_ns=manager.utc_now_ns(),
        )
        await database.offer_fair_dispatch_candidates(
            scope=manager.resources.scope,
            work_identifiers=("ordinary",),
            now_utc_ns=manager.utc_now_ns(),
        )
        pool = ResidentSessionPool(
            manager, StageHandlerRegistry((), ()), _PROVENANCE, {}, state_bytes=8, poll_seconds=0.01
        )
        session = _Session()
        identities: list[tuple[str | None, int, str]] = []
        opens = 0

        @asynccontextmanager
        async def factory(_identifier: str) -> AsyncIterator[_Session]:
            nonlocal opens
            opens += 1
            try:
                yield session
            finally:
                session.closed = True

        async def phase(
            payload: _Payload, context: StageAttemptContext
        ) -> WaitWork | CompletedWork:
            if context.work_item_identifier == "ordinary":
                return CompletedWork(result={"ordinary": True})
            identities.append(
                (context.resident_session_identifier, context.attempt, context.operation_identifier)
            )
            assert context.resident_session_identifier is not None
            if payload.step == 0:
                await pool.get_or_open(context.resident_session_identifier, factory)
                return WaitWork(
                    continuation=resident.model_copy(
                        update={
                            "identifier": "resident-parse",
                            "payload": {"step": 1},
                            "resources": (ResourceRequest(name="cpu"),),
                            "resident_session_identifier": context.resident_session_identifier,
                        }
                    ),
                    wait_kind=StageWaitKind.RESOURCE,
                    result={"captured": True},
                )
            assert pool.peek(context.resident_session_identifier) is not None
            return CompletedWork(result={"resident": True})

        registry = StageHandlerRegistry((), (TypedStageHandler(STAGE_KIND, 1, _Payload, phase),))
        pool.registry = registry

        async def unused_owned(_identifier: str) -> bool:
            raise AssertionError("This fixture has no external owner")

        dispatcher = StageDispatcher(
            manager,
            registry,
            pool,
            _PROVENANCE,
            {},
            unused_owned,
            lambda _kind: False,
            eligible_identifiers=("ordinary", "resident"),
        )
        dispatcher._after = page.next_cursor
        dispatcher._pass_time = manager.utc_now_ns()
        original_prefer = dispatcher._prefer
        hinted = anyio.Event()
        hints: list[str | None] = []

        def prefer(identifier: str | None) -> None:
            hints.append(identifier)
            original_prefer(identifier)
            if identifier == "ordinary":
                hinted.set()

        pool.on_preferred_work = dispatcher.prefer_work
        monkeypatch.setattr(dispatcher, "_prefer", prefer)
        dispatcher.prefer_work("outside")
        assert not dispatcher._preferred
        async with pool.managed():
            assert await pool.submit(resident, component=_COMPONENT)
            with anyio.fail_after(3):
                await hinted.wait()
            assert "ordinary" in dispatcher._preferred
            assert (await database.work("ordinary"))["attempt"] == 0
            assert await database.resource_occupancy(manager.resources.scope) == {
                "resident_sessions": 1,
                "resident_state_bytes": 8,
            }
            dispatcher.prefer_work("resident")
            assert "resident" not in dispatcher._preferred
            selected = await dispatcher._preferred_candidates((CAPABILITY,))
            assert [candidate.work_item_identifier for candidate in selected] == ["ordinary"]
            assert dispatcher._after is page.next_cursor
            async with manager.admit(
                ordinary.identifier, component=_COMPONENT, provenance=_PROVENANCE, invocation={}
            ) as admission:
                assert admission.execution is not None
                await registry.execute(admission.execution)
            assert await dispatcher._preferred_candidates((CAPABILITY,)) == ()
            with anyio.fail_after(3):
                await pool.wait_idle()
            assert not pool.errors
        assert hints.count("ordinary") >= 1
        assert opens == 1 and session.closed
        assert len(identities) == 2 and identities[0] == identities[1]
        assert (await database.work("resident"))["attempt"] == 1
        assert (await database.work("resident"))["state"] == "completed"
        assert (await database.work("ordinary"))["state"] == "completed"
