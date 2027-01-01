"""Real production discovery and pooled sessions drive eBay's phased collectors."""

# Reuse offline transport fixtures while inspecting persisted ownership fences.
# pyright: reportPrivateUsage=false

import json
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field, replace
from pathlib import Path
from time import time_ns
from uuid import uuid4

import anyio
import pytest

import carl.ebay_session_stages as ebay_stages
from carl import work_runtime
from carl._tests.test_ebay_item_workers import ITEM, _item_html
from carl._tests.test_ebay_session_stages import _html, _Sessions
from carl._tests.test_ebay_workers import _directories
from carl.core.configuration import EbayItemConfiguration, EbaySearchConfiguration
from carl.core.ebay import CollectEbaySearchPayload, EbaySearchRequest, collect_ebay_search_work
from carl.core.ebay_items import CollectEbayItemPayload, EbayItemRequest, collect_ebay_item_work
from carl.core.models import JsonValue
from carl.core.stages import StageDefinition
from carl.core.work import WorkDefinition, WorkRequester
from carl.io.http_checkpoints import HttpCheckpoint
from carl.io.httpx import Acquisition, AcquisitionFailure, IdentifierFactory
from carl.io.logical_phase import LogicalPhaseHooks, PhaseRunner
from carl.io.logical_residents import LogicalResidentPool
from carl.io.logical_runtime import LogicalRuntime
from carl.io.sqlite import Database
from carl.io.stage_workers import StageHandlerRegistry

pytestmark = pytest.mark.anyio


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


@dataclass
class _Observed:
    runtimes: list[LogicalRuntime] = field(default_factory=list)
    opened: list[tuple[str, str, str]] = field(default_factory=list)
    retired: list[tuple[str, str, str]] = field(default_factory=list)
    phases: list[StageDefinition] = field(default_factory=list)


def _install(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, sessions: _Sessions) -> _Observed:
    original = work_runtime.build_session_stage_registry

    def build(
        *,
        facebook: work_runtime.FacebookSessionStageDependencies,
        ebay: work_runtime.EbaySessionStageDependencies,
    ) -> StageHandlerRegistry:
        return original(
            facebook=facebook,
            ebay=replace(
                ebay,
                stacks=sessions,
                search_policy=EbaySearchConfiguration(maximum_page_attempts=2),
                item_policy=EbayItemConfiguration(maximum_page_attempts=2),
                fetch_pagination=True,
            ),
        )

    monkeypatch.setattr(work_runtime, "build_session_stage_registry", build)
    monkeypatch.setattr(work_runtime, "user_directories", lambda: _directories(tmp_path))
    observed = _Observed()
    reconcile = LogicalRuntime._reconcile
    register = LogicalResidentPool.register
    unregister = LogicalResidentPool.unregister
    scope = LogicalPhaseHooks.scope

    async def observe(runtime: LogicalRuntime) -> None:
        if not observed.runtimes or observed.runtimes[-1] is not runtime:
            observed.runtimes.append(runtime)
        await reconcile(runtime)

    def opened(pool: LogicalResidentPool, work: str, operation: str, session: str) -> bool:
        existed = pool.owns(session)
        admitted = register(pool, work, operation, session)
        if admitted and not existed:
            observed.opened.append((work, operation, session))
        return admitted

    async def retired(pool: LogicalResidentPool, work: str, operation: str, session: str) -> None:
        await unregister(pool, work, operation, session)
        observed.retired.append((work, operation, session))

    @asynccontextmanager
    async def phase(
        hooks: LogicalPhaseHooks, runner: PhaseRunner, definition: StageDefinition
    ) -> AsyncGenerator[None]:
        async with scope(hooks, runner, definition):
            observed.phases.append(definition)
            yield

    monkeypatch.setattr(LogicalRuntime, "_reconcile", observe)
    monkeypatch.setattr(LogicalResidentPool, "register", opened)
    monkeypatch.setattr(LogicalResidentPool, "unregister", retired)
    monkeypatch.setattr(LogicalPhaseHooks, "scope", phase)
    return observed


async def _enqueue(database: Database, *, item: bool) -> WorkDefinition:
    work = (
        collect_ebay_item_work(
            identifier=str(uuid4()),
            payload=CollectEbayItemPayload(request=EbayItemRequest(item_identifier=ITEM)),
        )
        if item
        else collect_ebay_search_work(
            identifier=str(uuid4()),
            payload=CollectEbaySearchPayload(
                request=EbaySearchRequest(query="scope", maximum_pages=2)
            ),
            not_before_utc_ns=0,
        )
    )
    await database.enqueue_work(
        work,
        WorkRequester(
            request_identifier=str(uuid4()),
            kind=("fixture",),
            identifier=work.identifier,
            context={},
        ),
        event_identifier=str(uuid4()),
        enqueued_at_utc_ns=time_ns(),
    )
    return work


async def _completed(database: Database, identifier: str) -> dict[str, JsonValue]:
    with anyio.fail_after(20):
        while True:
            row = (await database.work_progress((identifier,)))[0]
            if row["state"] not in {"pending", "leased", "cancelling"}:
                assert row["state"] == "completed", row
                return await database.work(identifier)
            await anyio.sleep(0.02)


@pytest.mark.parametrize("item", (False, True))
async def test_production_dispatch_reuses_sessions_and_preserves_request_budgets(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, item: bool
) -> None:
    responses: list[tuple[bytes, int] | AcquisitionFailure] = (
        [
            (b"home", 200),
            (b"<title>Pardon Our Interruption</title>", 403),
            (b"home", 200),
            (_item_html(), 200),
        ]
        if item
        else [
            (b"home", 200),
            (b"blocked", 403),
            (b"home", 200),
            (_html(next_page=True), 200),
            (_html(2), 200),
        ]
    )
    sessions = _Sessions(responses)
    observed = _install(monkeypatch, tmp_path, sessions)
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        definition = await _enqueue(database, item=item)
        async with (
            sessions.managed(),
            work_runtime.managed_worker_pool(
                database, tmp_path, eligible_identifiers=(definition.identifier,)
            ),
        ):
            work = await _completed(database, definition.identifier)
        assert work["attempt"] == 1
        # The refused page moves to another session, and the second page stays on it.
        assert [len(client.plans) for client in sessions.clients] == [2, 2 if item else 3]
        assert all(client.closed for client in sessions.clients)
        assert not sessions.responses
        plans = sessions.page_plans
        assert len(plans) == (2 if item else 3)
        if not item:
            assert any(
                header.name == b"x-pl-config" and header.value == b"resident-pagination-token"
                for header in plans[-1].headers
            )
        runtime = observed.runtimes[-1]
        snapshot = await runtime.storage.load(definition.identifier)
        assert snapshot is not None and snapshot.state == "completed"
        operation = snapshot.execution.operation_identifier
        assert observed.opened == observed.retired == []
        assert runtime.residents.active_count == 0 and runtime.scheduler.occupied == {}
        assert len(observed.phases) == 1 + 2 * len(plans)
        assert all(phase.resident_session_identifier is None for phase in observed.phases)
        async with database._connections.reader() as connection:
            for table in (
                "resident_sessions",
                "work_stages",
                "resident_request_charges",
                "resource_permits",
            ):
                assert await (
                    await connection.execute(f"SELECT count(*) FROM {table}")
                ).fetchone() == (0,)
            charges = await (
                await connection.execute(
                    "SELECT charge.budget_identifier,charge.ordinal,budget.maximum_attempts "
                    "FROM logical_request_authorizations AS charge JOIN logical_request_budgets AS budget "
                    "USING(work_item_id,budget_identifier) WHERE charge.work_item_id=? "
                    "ORDER BY charge.budget_identifier,charge.ordinal",
                    (definition.identifier,),
                )
            ).fetchall()
            assert len(charges) == len(plans)
            assert all(
                charge[2] == 2 and json.loads(str(charge[0]))[0] == operation for charge in charges
            )
            assert [charge[1] for charge in charges] == ([1, 2] if item else [1, 2, 1])
            activities = await (
                await connection.execute(
                    "SELECT network_session_identifier,state FROM network_activities WHERE operation_id=?",
                    (operation,),
                )
            ).fetchall()
            assert activities == []
        assert (await database.operation(str(operation)))["state"] == "completed"
        acquisitions = await database.records_by_kind(("carl", "http", "acquisition"))
        assert len(acquisitions) == len(plans)
        admitted_activities = {
            f"{phase.network_activity.identifier}:stage:{phase.identifier}"
            for phase in observed.phases
            if phase.network_activity is not None
        }
        assert len(admitted_activities) == len(plans)
        for identifier, acquisition in acquisitions:
            assert isinstance(acquisition, dict)
            assert acquisition["network_activity_identifier"] in admitted_activities
            assert isinstance(acquisition["network_activity_admitted_at_utc_ns"], int)
            producer, _, outputs = await database.object_operation_relations(identifier)
            assert (producer == operation) is item
            assert any(output.object_identifier == identifier for output in outputs)
            child = await database.operation(producer)
            assert child["state"] == "completed"
            assert isinstance(child["code_provenance"], dict)
            assert child["code_provenance"]["python_version"]
        if item:
            result = work["result"]
            assert isinstance(result, dict)
            extraction = result["extraction_work_identifier"]
            assert isinstance(extraction, str)
            assert (await database.work(extraction))["state"] == "pending"
        # Reopening the real dispatcher cannot rerun completed work or its excluded followups.
        async with (
            sessions.managed(),
            work_runtime.managed_worker_pool(
                database, tmp_path, eligible_identifiers=(definition.identifier,)
            ),
        ):
            await anyio.sleep(0.1)
        assert len(sessions.clients) == 2


@pytest.mark.parametrize("item", (False, True))
async def test_production_runtime_reentry_opens_a_session_without_resetting_dispatch_charge(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, item: bool
) -> None:
    sessions = _Sessions([(b"home", 200), (_item_html() if item else _html(), 200)] * 2)
    observed = _install(monkeypatch, tmp_path, sessions)
    original = ebay_stages.checkpoint_acquisition
    captured = anyio.Event()

    async def pause_after_capture(
        acquisition: Acquisition, *, data_directory: Path, new_identifier: IdentifierFactory
    ) -> HttpCheckpoint:
        if not captured.is_set():
            captured.set()
            await anyio.sleep_forever()
        return await original(
            acquisition, data_directory=data_directory, new_identifier=new_identifier
        )

    monkeypatch.setattr(ebay_stages, "checkpoint_acquisition", pause_after_capture)
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        definition = await _enqueue(database, item=item)
        async with (
            sessions.managed(),
            work_runtime.managed_worker_pool(
                database, tmp_path, eligible_identifiers=(definition.identifier,)
            ),
        ):
            with anyio.fail_after(20):
                await captured.wait()
        assert len(sessions.clients) == 1 and sessions.clients[0].closed
        async with (
            sessions.managed(),
            work_runtime.managed_worker_pool(
                database, tmp_path, eligible_identifiers=(definition.identifier,)
            ),
        ):
            work = await _completed(database, definition.identifier)
        assert work["attempt"] == 1
        assert len(sessions.clients) == 2 and all(client.closed for client in sessions.clients)
        assert not sessions.responses
        assert observed.opened == observed.retired == []
        snapshot = await observed.runtimes[-1].storage.load(definition.identifier)
        assert snapshot is not None
        assert all(
            runtime.residents.active_count == 0 and runtime.scheduler.occupied == {}
            for runtime in observed.runtimes
        )
        async with database._connections.reader() as connection:
            charges = await (
                await connection.execute(
                    "SELECT budget_identifier,ordinal FROM logical_request_authorizations "
                    "WHERE work_item_id=? ORDER BY ordinal",
                    (definition.identifier,),
                )
            ).fetchall()
            dispatches = [
                row
                for row in charges
                if json.loads(str(row[0]))[1]
                == (["ebay", "item"] if item else ["ebay", "page", "1"])
            ]
            assert [row[1] for row in dispatches] == [1, 2]
            assert all(
                json.loads(str(row[0]))[0] == snapshot.execution.operation_identifier
                for row in dispatches
            )
            assert await (
                await connection.execute("SELECT count(*) FROM resident_request_charges")
            ).fetchone() == (0,)
