"""Fair offers describe handoffs with actual receiver and capacity budgets."""

# Synthetic receivers isolate dispatch; the phantom-offer test retains real
# SQLite eligibility, acquisition ownership and atomic stage admission.
# pyright: reportPrivateUsage=false

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import cast

import anyio
import pytest

from carl._tests.test_fair_storage import _seed
from carl._tests.test_stage_handoff_reservations import _candidate, _Harness, _without_recovery
from carl._tests.test_stage_storage import CAPABILITY, COMPONENT, DURATION, NOW
from carl._tests.test_worker import _provenance
from carl.core.fair_scheduling import FairDispatchPage
from carl.core.resources import ResourceRequest
from carl.core.stages import StageDefinition
from carl.core.work import WorkCapability, WorkDefinition
from carl.core.work_dispatch import DispatchCandidate, DispatchPage, WorkDispatchSnapshot
from carl.io.sqlite import Database
from carl.io.stages import StageManager

pytestmark = pytest.mark.anyio


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


async def test_page_alternatives_do_not_oversubscribe_execution_and_metadata_receivers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cpu = tuple(_candidate(f"cpu-{index}", ResourceRequest(name="cpu")) for index in range(16))
    metadata = tuple(_candidate(f"metadata-{index}") for index in range(16))
    harness = _Harness(((cpu + metadata), ()))
    harness.dispatcher.execution_count = 2
    harness.dispatcher.metadata_count = 2
    _without_recovery(monkeypatch)
    with anyio.fail_after(5):
        async with anyio.create_task_group() as tasks:
            tasks.start_soon(harness.dispatcher.run)
            await harness.third_page.wait()
            assert set(harness.offered) == {
                candidate.work_item_identifier for candidate in (*cpu, *metadata)
            }
            assert set(harness.entered) == {"cpu-0", "cpu-1", "metadata-0", "metadata-1"}
            assert harness.physical.get("cpu", 0) == 0
            assert set(harness.dispatcher._pending_admissions) == {"cpu-0", "cpu-1"}
            tasks.cancel_scope.cancel()


async def test_page_alternatives_keep_one_probe_without_reserving_other_budgets(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    heavy = tuple(
        _candidate(f"heavy-{index}", ResourceRequest(name="cpu", units=4)) for index in range(8)
    )
    small = _candidate("small", ResourceRequest(name="cpu"))
    http = _candidate("http", ResourceRequest(name="http"))
    harness = _Harness(((*heavy, small, http), ()))
    harness.physical["cpu"] = 3
    harness.block_heavy_only = True
    harness.dispatcher.execution_count = 3
    _without_recovery(monkeypatch)
    with anyio.fail_after(5):
        async with anyio.create_task_group() as tasks:
            tasks.start_soon(harness.dispatcher.run)
            await harness.event("executed-http").wait()
            await harness.event("executed-small").wait()
            assert set(harness.entered) == {"heavy-0", "small", "http"}
            assert harness.dispatcher._pending_admissions["heavy-0"].reservations == ()
            assert harness.physical == {"cpu": 4, "http": 1}
            tasks.cancel_scope.cancel()


class _GateHarness(_Harness):
    def __init__(self, database: Database, page: tuple[DispatchCandidate, ...]) -> None:
        super().__init__((page,))
        self.ledger = database
        self.offer_batches: list[tuple[str, ...]] = []
        self.claim_number = 0
        self.inflight_claims = 0
        self.adapter.capability = CAPABILITY

        def initial(work: WorkDefinition, identifier: str, operation: str) -> StageDefinition:
            return StageDefinition(
                identifier=identifier,
                work_item_identifier=work.identifier,
                operation_identifier=operation,
                kind=("test", "stage"),
                payload={},
                resources=(ResourceRequest(name="cpu"),),
            )

        self.adapter.initial_stage = initial
        self.dispatcher.manager = cast(
            StageManager,
            cast(
                object,
                SimpleNamespace(
                    resources=self.resources,
                    database=self,
                    utc_now_ns=self.clock,
                    new_identifier=self.new_identifier,
                    admit=self.admit,
                ),
            ),
        )

    async def fair_dispatch_candidates(
        self, **arguments: object
    ) -> FairDispatchPage[DispatchCandidate]:
        await anyio.wait_all_tasks_blocked()
        while self.inflight_claims:
            await anyio.sleep(0.001)
        return await super().fair_dispatch_candidates(**arguments)

    def clock(self) -> int:
        # Make ordinary retry hints eligible on each subsequent page. The test
        # models the slow live pass without depending on wall-clock sleeps.
        return NOW + self.page_reads * 1_000_000_000

    async def resource_occupancy(self, scope: str) -> dict[str, int]:
        return await self.ledger.resource_occupancy(scope)

    async def dispatch_candidates(self, **arguments: object) -> DispatchPage:
        return await self.ledger.dispatch_candidates(
            supported_capabilities=cast(
                tuple[WorkCapability, ...], arguments["supported_capabilities"]
            ),
            now_utc_ns=cast(int, arguments["now_utc_ns"]),
            limit=cast(int, arguments["limit"]),
            eligible_identifiers=cast(tuple[str, ...], arguments["eligible_identifiers"]),
        )

    async def work_dispatch_snapshot(self, identifier: str) -> SimpleNamespace:
        snapshot = await self.ledger.work_dispatch_snapshot(identifier)
        return SimpleNamespace(definition=snapshot.definition, snapshot=snapshot)

    async def try_register_initial_stage(
        self, *arguments: object, **keywords: object
    ) -> SimpleNamespace:
        assert len(arguments) == 1 and isinstance(arguments[0], StageDefinition)
        expected = keywords["expected_snapshot"]
        assert isinstance(expected, SimpleNamespace)
        assert isinstance(expected.snapshot, WorkDispatchSnapshot)
        created = keywords["created_at_utc_ns"]
        assert isinstance(created, int)
        registered = await self.ledger.try_register_initial_stage(
            arguments[0], expected_snapshot=expected.snapshot, created_at_utc_ns=created
        )
        if registered.stage_identifier is not None:
            stage = await self.ledger.stage(registered.stage_identifier)
            self.stages[stage.identifier] = SimpleNamespace(
                identifier=stage.identifier,
                work_item_identifier=stage.work_item_identifier,
                kind=stage.kind,
                resources=stage.resources,
                resident_session_identifier=stage.resident_session_identifier,
            )
        return SimpleNamespace(stage_identifier=registered.stage_identifier)

    async def offer_fair_dispatch_candidates(self, **arguments: object) -> None:
        identifiers = cast(tuple[str, ...], arguments["work_identifiers"])
        # The advertisement must precede the corresponding receiver handoffs.
        assert all(identifier not in self.dispatcher._queued for identifier in identifiers)
        self.offer_batches.append(identifiers)
        await self.ledger.offer_fair_dispatch_candidates(
            scope="test-host", work_identifiers=identifiers, now_utc_ns=self.clock()
        )

    @asynccontextmanager
    async def admit(self, identifier: str, **_arguments: object) -> AsyncIterator[SimpleNamespace]:
        stage = await self.ledger.stage(identifier)
        self.entered.append(str(stage.work_item_identifier))
        self.claim_number += 1
        self.inflight_claims += 1
        try:
            result = await self.ledger.try_claim_stage(
                stage_identifier=identifier,
                token=f"claim-{self.claim_number}",
                worker_identifier="test-dispatcher",
                resource_scope="test-host",
                capacities=self.resources.capacities,
                lease_duration_ns=DURATION,
                now_utc_ns=self.clock(),
                component=COMPONENT,
                provenance=_provenance(),
                invocation={},
            )
        finally:
            self.inflight_claims -= 1
        try:
            yield SimpleNamespace(execution=None if result.lease is None else stage, result=result)
        finally:
            if result.lease is not None:
                with anyio.CancelScope(shield=True):
                    await self.ledger.release_stage_execution(
                        result.lease, now_utc_ns=self.clock(), reason={"test": "stopped"}
                    )
                    assert await self.ledger.release_resource_permit(
                        token=result.lease.token, owner="test-dispatcher"
                    )


class _PreviewRollback(Exception):
    pass


async def test_unhanded_initial_winner_cannot_pin_empty_cpu_behind_blocked_head(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    identifiers = (
        "blocked",
        "ready-0",
        "ready-1",
        "ready-2",
        "initial",
        *(f"tail-{index:02}" for index in range(27)),
    )
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        for index, identifier in enumerate(identifiers):
            await _seed(
                database,
                identifier,
                root="A" if identifier in {"blocked", "initial"} else f"B{index:02}",
                workspace="shared",
                register=identifier != "initial",
            )
        await _seed(database, "peer", root="peer", workspace="shared", register=False)
        async with database._connections.writer() as connection:
            await connection.execute(
                "UPDATE work_items SET acquisition_resource_identity_json='[\"same-resource\"]' "
                "WHERE id IN ('blocked','peer')"
            )
            await connection.execute(
                "UPDATE work_items SET state='leased',attempt=1,lease_token='peer-token',"
                "lease_owner='peer-owner',lease_expires_at_utc_ns=? WHERE id='peer'",
                (NOW + 1_000_000_000_000,),
            )
        await database.enable_fair_scheduling(
            "test-host",
            NOW,
            initial_resources=((CAPABILITY, (ResourceRequest(name="cpu"),)),),
        )
        async with database._connections.writer() as connection:
            # Distinct root ranks make this regression independent of aged-work
            # tie ordering: the later initial work has the first root's turn.
            await connection.execute(
                "UPDATE fair_root_service SET sequence=CASE "
                'WHEN root_request_identifier=\'["root","A"]\' THEN 0 ELSE 1 END '
                "WHERE scope='test-host'"
            )
        assert await database.resource_occupancy("test-host") == {}
        with pytest.raises(_PreviewRollback):
            async with database.transaction():
                await database.offer_fair_dispatch_candidates(
                    scope="test-host", work_identifiers=identifiers, now_utc_ns=NOW
                )
                preview = await database.try_claim_stage(
                    stage_identifier="stage-ready-0",
                    token="preview",
                    worker_identifier="preview",
                    resource_scope="test-host",
                    capacities={"cpu": 4},
                    lease_duration_ns=DURATION,
                    now_utc_ns=NOW,
                    component=COMPONENT,
                    provenance=_provenance(),
                    invocation={},
                )
                assert preview.lease is None
                raise _PreviewRollback
        page = tuple(
            _candidate(identifier, ResourceRequest(name="cpu")).model_copy(
                update={"stage_identifier": None, "stage_kind": None}
            )
            if identifier == "initial"
            else _candidate(identifier, ResourceRequest(name="cpu"))
            for identifier in identifiers
        )
        harness = _GateHarness(database, page)
        _without_recovery(monkeypatch)

        async def settled_progress() -> bool:
            # Settle finite admission work before the dispatcher reads winner
            # hints, not after that read inside synthetic discovery. Otherwise
            # a blocked stage lookup can let the fake clock advance a page
            # before its hint exists. Long-running handlers clear their hints.
            await anyio.wait_all_tasks_blocked()
            while harness.inflight_claims or harness.dispatcher._pending_admissions:
                await anyio.sleep(0.001)
            return False

        monkeypatch.setattr(harness.dispatcher, "_progress", settled_progress)
        with anyio.fail_after(5):
            async with anyio.create_task_group() as tasks:
                tasks.start_soon(harness.dispatcher.run)
                await harness.third_page.wait()
                # The routed initial winner may finish admission after the
                # other second-turn contenders decline. They must run on the
                # next turn, rather than depend on that registration race.
                await harness.event("executed-ready-0").wait()
                assert "initial" in harness.executed
                assert harness.page_reads <= 4
                assert any(identifier.startswith("ready-") for identifier in harness.executed)
                assert await database.fair_admissions("test-host")
                assert harness.offer_batches[0] == identifiers
                tasks.cancel_scope.cancel()
