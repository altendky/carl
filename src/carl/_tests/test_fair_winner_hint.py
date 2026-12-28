"""Fair winner advice preserves authoritative choice, resource drains and scope."""

# Inspect the real gate/ledger; hints cannot replace a physical execution lease.
# pyright: reportPrivateUsage=false

from __future__ import annotations

from pathlib import Path

import pytest

from carl._tests.test_fair_discovery_native import _controller as _controller
from carl._tests.test_fair_discovery_native import anyio_backend as anyio_backend
from carl._tests.test_fair_storage import _seed
from carl._tests.test_stage_storage import COMPONENT, DURATION, NOW, _definition
from carl._tests.test_worker import _provenance
from carl.core.fair_scheduling import FAIR_AGING_NS, FairLane
from carl.core.resources import ResourceRequest
from carl.core.stages import StageClaimResult, StageDefinition, StageWaitKind
from carl.io import fair_gate, fair_scheduling
from carl.io.sqlite import Database

pytestmark = pytest.mark.anyio
SCOPE = "test-host"


async def _claim(
    database: Database, stage: StageDefinition, capacities: dict[str, int], now: int
) -> StageClaimResult:
    return await database.try_claim_stage(
        stage_identifier=stage.identifier,
        token="claim-" + stage.identifier,
        worker_identifier="worker",
        resource_scope=SCOPE,
        capacities=capacities,
        lease_duration_ns=DURATION,
        now_utc_ns=now,
        component=COMPONENT,
        provenance=_provenance(),
        invocation={},
    )


async def _gate_with_boolean_oracle(
    database: Database, stage: StageDefinition, capacities: dict[str, int], now: int
) -> fair_gate.GateResult:
    async with database._connections.writer() as connection:
        result = await database._fair_gate_result(
            connection,
            scope=SCOPE,
            work_identifier=stage.work_item_identifier,
            stage_identifier=stage.identifier,
            signature=stage.model_dump_json(),
            resources=stage.resources,
            capacities=capacities,
            now_utc_ns=now,
        )
        assert result.lane is not None

        async def eligible(
            offers: tuple[tuple[str, str | None], ...], lane: FairLane
        ) -> frozenset[str]:
            return await database._fair_offers_eligible(
                connection, scope=SCOPE, offers=offers, lane=lane, now_utc_ns=now
            )

        assert (
            await fair_scheduling.admission_allowed(
                connection,
                scope=SCOPE,
                lane=result.lane,
                work_identifier=stage.work_item_identifier,
                capacities=capacities,
                now=now,
                eligible=eligible,
            )
            is result.allowed
        )
        return result


async def test_fair_hint_matches_live_cpu_drain_without_reserving_partial_units(
    tmp_path: Path,
) -> None:
    capacities = {"cpu": 4}
    now = NOW + FAIR_AGING_NS
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        await _seed(database, "heavy", root="A", register=False)
        heavy = _definition(
            "heavy", identifier="stage-heavy", resources=(ResourceRequest(name="cpu", units=4),)
        )
        await database.register_stage(heavy, created_at_utc_ns=NOW)
        light = await _seed(database, "light", root="B")
        await database.enable_fair_scheduling(SCOPE, NOW)
        holder = await database.try_acquire_resource_permit(
            scope=SCOPE,
            token="holder",
            owner="holder",
            requests=(ResourceRequest(name="cpu", units=3),),
            capacities=capacities,
            now_utc_ns=NOW,
            lease_duration_ns=3 * FAIR_AGING_NS,
        )
        assert holder is not None
        await database.offer_fair_dispatch_candidates(
            scope=SCOPE, work_identifiers=("heavy", "light"), now_utc_ns=now
        )
        decision = await _gate_with_boolean_oracle(database, light, capacities, now)
        assert not decision.allowed and decision.lane is FairLane.CPU
        assert decision.preferred_work_identifier == "heavy"
        declined = await _claim(database, light, capacities, now)
        assert declined.lease is None and declined.wait_kind is StageWaitKind.OWNERSHIP
        assert declined.preferred_work_identifier == "heavy"
        assert await database.resource_occupancy(SCOPE) == {"cpu": 3}
        assert await database.fair_admissions(SCOPE) == ()
        async with database._connections.reader() as connection:
            assert await (
                await connection.execute(
                    "SELECT json_extract(intent_json,'$.identifier') FROM fair_cpu_drains "
                    "WHERE scope=?",
                    (SCOPE,),
                )
            ).fetchone() == ("heavy",)


@pytest.mark.parametrize("resource", ("cpu", "http"))
async def test_no_fitting_offer_does_not_invent_a_fair_winner(
    tmp_path: Path, resource: str
) -> None:
    capacities = {"cpu": 1, "http": 1}
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        await _seed(database, "target", root="A", register=False)
        stage = _definition(
            "target", identifier="stage-target", resources=(ResourceRequest(name=resource),)
        )
        await database.register_stage(stage, created_at_utc_ns=NOW)
        await database.enable_fair_scheduling(SCOPE, NOW)
        holder = await database.try_acquire_resource_permit(
            scope=SCOPE,
            token="holder",
            owner="holder",
            requests=(ResourceRequest(name=resource),),
            capacities=capacities,
            now_utc_ns=NOW,
            lease_duration_ns=DURATION,
        )
        assert holder is not None
        decision = await _gate_with_boolean_oracle(database, stage, capacities, NOW + 1)
        assert decision.allowed and decision.preferred_work_identifier is None
        declined = await _claim(database, stage, capacities, NOW + 1)
        assert declined.lease is None and declined.wait_kind is StageWaitKind.RESOURCE
        assert declined.preferred_work_identifier is None
        assert await database.resource_occupancy(SCOPE) == {resource: 1}
        assert await database.fair_admissions(SCOPE) == ()


@pytest.mark.parametrize("enabled", (False, True))
async def test_granted_claims_carry_no_competing_work_hint(tmp_path: Path, enabled: bool) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        stage = await _seed(database, "target", root="A")
        if enabled:
            await database.enable_fair_scheduling(SCOPE, NOW)
        granted = await _claim(database, stage, {"cpu": 1}, NOW)
        assert granted.lease is not None and granted.preferred_work_identifier is None
