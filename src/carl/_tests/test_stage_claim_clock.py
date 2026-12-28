"""Writer queueing must not age an injected admission timestamp."""

# Storage assertions inspect real transaction and lease fences.
# pyright: reportPrivateUsage=false

from collections.abc import Awaitable, Callable
from dataclasses import dataclass, replace
from pathlib import Path

import anyio
import pytest

from carl._tests.test_fair_storage import _seed
from carl._tests.test_fair_storage import anyio_backend as anyio_backend
from carl._tests.test_stage_storage import (
    CAPACITIES,
    COMPONENT,
    DURATION,
    NOW,
    _definition,
    _enqueue,
)
from carl._tests.test_worker import _provenance
from carl.core.resources import ResourceRequest
from carl.core.stages import StageClaimResult, StageWaitKind
from carl.io.sqlite import Database
from carl.io.stages import StageManager, stage_manager

pytestmark = pytest.mark.anyio
FRESH = NOW + 250_000_000
SCOPE = "test-host"


@dataclass
class _Clock:
    now: int = NOW
    calls: int = 0

    def __call__(self) -> int:
        self.calls += 1
        return self.now


async def _claim(
    database: Database, *, identifier: str = "stage", clock: _Clock | None = None
) -> StageClaimResult:
    return await database.try_claim_stage(
        stage_identifier=identifier,
        token="new-token",
        worker_identifier="worker",
        resource_scope=SCOPE,
        capacities=CAPACITIES,
        lease_duration_ns=DURATION,
        now_utc_ns=NOW,
        component=COMPONENT,
        provenance=_provenance(),
        invocation={},
        utc_now_ns=clock,
    )


async def _after_writer_delay(
    database: Database,
    clock: _Clock,
    claim: Callable[[], Awaitable[StageClaimResult]],
    *,
    release_at: int = FRESH,
    calls_before_release: int = 0,
) -> StageClaimResult:
    entered = anyio.Event()
    outcome: StageClaimResult | Exception | None = None

    async def queued() -> None:
        nonlocal outcome
        entered.set()
        try:
            outcome = await claim()
        except Exception as error:
            outcome = error

    with anyio.fail_after(5):
        async with anyio.create_task_group() as tasks, database._connections.writer():
            tasks.start_soon(queued)
            await entered.wait()
            await anyio.wait_all_tasks_blocked()
            assert clock.calls == calls_before_release
            clock.now = release_at
    if isinstance(outcome, Exception):
        raise outcome
    assert outcome is not None
    return outcome


async def _fair_pair(database: Database, scope: str = SCOPE) -> None:
    await _seed(database, "first", root="A")
    await _seed(database, "second", root="B")
    await database.enable_fair_scheduling(scope, NOW)
    await database.offer_fair_dispatch_candidates(
        scope=scope, work_identifiers=("first", "second"), now_utc_ns=NOW
    )


@pytest.mark.parametrize("injected", (False, True))
async def test_retry_clock_is_sampled_after_writer_and_fixed_timestamp_stays_fixed(
    tmp_path: Path, injected: bool
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        await _fair_pair(database)
        clock = _Clock()

        async def claim() -> StageClaimResult:
            return await _claim(
                database, identifier="stage-second", clock=clock if injected else None
            )

        result = await _after_writer_delay(database, clock, claim)
        expected = FRESH if injected else NOW
        assert clock.calls == int(injected)
        assert result.lease is None and result.wait_kind is StageWaitKind.OWNERSHIP
        assert result.next_eligible_at_utc_ns == expected + 100_000_000
        async with database._connections.reader() as connection:
            row = await (
                await connection.execute(
                    "SELECT wait_entered_at_utc_ns,eligible_at_utc_ns FROM work_stages WHERE id='stage-second'"
                )
            ).fetchone()
            assert row == (expected, expected + 100_000_000)
        assert await database.resource_occupancy(SCOPE) == {}


@pytest.mark.parametrize("eligibility", ("stage", "work"))
async def test_fresh_snapshot_admits_newly_due_work_with_consistent_lease_fences(
    tmp_path: Path, eligibility: str
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        await _enqueue(database, "work")
        await database.register_stage(
            _definition(
                network=True,
                resources=(ResourceRequest(name="cpu"), ResourceRequest(name="http")),
                not_before=NOW + 125_000_000 if eligibility == "stage" else 0,
            ),
            created_at_utc_ns=NOW,
        )
        if eligibility == "work":
            async with database._connections.writer() as connection:
                await connection.execute(
                    "UPDATE work_items SET eligible_at_utc_ns=? WHERE id='work'",
                    (NOW + 125_000_000,),
                )
        clock = _Clock()

        async def claim() -> StageClaimResult:
            return await _claim(database, clock=clock)

        result = await _after_writer_delay(database, clock, claim)
        assert clock.calls == 1
        lease = result.lease
        assert lease is not None and lease.resource_lease is not None
        assert lease.network_admission is not None
        assert lease.resource_lease.acquired_at_utc_ns == FRESH
        assert lease.resource_lease.expires_at_utc_ns == FRESH + DURATION
        assert lease.network_admission.admitted_at_utc_ns == FRESH
        assert lease.network_admission.permit_expires_at_utc_ns == FRESH + DURATION
        # The operation binding conservatively extends the initial work fence.
        assert lease.work_lease.expires_at_utc_ns == FRESH + DURATION + 1
        async with database._connections.reader() as connection:
            assert await (
                await connection.execute("SELECT lease_expires_at_utc_ns FROM work_stages")
            ).fetchone() == (FRESH + DURATION,)


async def test_invalid_sampled_clock_rolls_back_without_starting_an_attempt(tmp_path: Path) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        await _enqueue(database, "work")
        await database.register_stage(_definition(), created_at_utc_ns=NOW)
        clock = _Clock()

        async def claim() -> StageClaimResult:
            return await _claim(database, clock=clock)

        with pytest.raises(ValueError, match="Stage claim timestamps are invalid"):
            await _after_writer_delay(database, clock, claim, release_at=-1)
        assert clock.calls == 1
        work = await database.work("work")
        assert work["state"] == "pending" and work["attempt"] == 0
        assert work["operations"] == []
        assert await database.resource_occupancy(SCOPE) == {}
        async with database._connections.reader() as connection:
            assert await (
                await connection.execute("SELECT count(*) FROM stage_execution_tokens")
            ).fetchone() == (0,)


async def test_manager_passes_its_injected_clock_through_writer_wait(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(
        tmp_path / "carl.sqlite3", initialize=True, resource_capacities={"cpu": 1}
    ) as database:
        clock = _Clock()
        manager = replace(stage_manager(database), utc_now_ns=clock)
        await _fair_pair(database, manager.resources.scope)

        async def recovered(_manager: StageManager) -> None:
            # This fixture has no expired execution; isolate admission queueing.
            pass

        monkeypatch.setattr(StageManager, "recover", recovered)

        async def claim() -> StageClaimResult:
            async with manager.admit(
                "stage-second", component=COMPONENT, provenance=_provenance(), invocation={}
            ) as admission:
                assert admission.execution is None
                return admission.result

        result = await _after_writer_delay(database, clock, claim, calls_before_release=1)
        assert clock.calls == 2
        assert result.next_eligible_at_utc_ns == FRESH + 100_000_000
