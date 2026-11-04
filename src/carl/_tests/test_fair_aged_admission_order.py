"""Aged discovery and admission must agree before capacity filters a page."""

# Inspect the admission ledger through synthetic storage only.
# pyright: reportPrivateUsage=false

from pathlib import Path

import pytest

from carl._tests.test_fair_storage import _seed
from carl._tests.test_fair_storage import anyio_backend as anyio_backend
from carl._tests.test_stage_storage import CAPABILITY, NOW, _claim
from carl.core.fair_scheduling import FAIR_AGING_NS
from carl.core.stages import StageWaitKind
from carl.core.work_dispatch import DispatchCandidate
from carl.io.sqlite import Database

pytestmark = pytest.mark.anyio
SCOPE = "test-host"


async def _tied_work(database: Database, tie_break: str) -> None:
    await _seed(database, "a-lexical", root="shared-root")
    await _seed(database, "z-priority", root="shared-root")
    async with database._connections.writer() as connection:
        if tie_break == "priority":
            await connection.execute("UPDATE work_items SET priority=100 WHERE id='z-priority'")
        else:
            # A prior short backoff changes availability, not original readiness.
            await connection.execute(
                "UPDATE work_stages SET eligible_at_utc_ns=? WHERE id='stage-a-lexical'",
                (NOW + 1,),
            )
    await database.enable_fair_scheduling(SCOPE, NOW)


async def _advertise(database: Database, now: int) -> tuple[DispatchCandidate, ...]:
    page = await database.fair_dispatch_candidates(
        scope=SCOPE, supported_capabilities=(CAPABILITY,), now_utc_ns=now, limit=32
    )
    await database.offer_fair_dispatch_candidates(
        scope=SCOPE,
        work_identifiers=tuple(candidate.work_item_identifier for candidate in page.items),
        now_utc_ns=now,
    )
    return page.items


@pytest.mark.parametrize("tie_break", ("priority", "availability"))
async def test_aged_equal_readiness_discovery_head_wins_admission(
    tmp_path: Path, tie_break: str
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        await _tied_work(database, tie_break)
        page = await _advertise(database, NOW + FAIR_AGING_NS)
        assert tuple(item.work_item_identifier for item in page) == ("a-lexical", "z-priority")
        result = await _claim(database, "stage-a-lexical", now=NOW + FAIR_AGING_NS)
        assert result.lease is not None
        assert (await database.fair_admissions(SCOPE))[0].work_item_identifier == "a-lexical"


@pytest.mark.parametrize("tie_break", ("priority", "availability"))
async def test_repeated_capacity_one_passes_cannot_livelock_on_an_aged_tie(
    tmp_path: Path, tie_break: str
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        await _tied_work(database, tie_break)
        now = NOW + FAIR_AGING_NS + 1
        declines = 0
        for turn in range(8):
            page = await _advertise(database, now)
            assert tuple(item.work_item_identifier for item in page) == (
                "a-lexical",
                "z-priority",
            )
            identifier = page[0].stage_identifier
            assert identifier is not None
            result = await _claim(database, identifier, token=f"attempt-{turn}", now=now)
            if result.lease is not None:
                break
            assert result.wait_kind is StageWaitKind.OWNERSHIP
            assert await database.resource_occupancy(SCOPE) == {}
            assert result.next_eligible_at_utc_ns is not None
            declines += 1
            now = result.next_eligible_at_utc_ns
        assert declines < 8, "Repeated advertised passes must admit work while CPU is empty"


@pytest.mark.parametrize("tie_break", ("priority", "availability"))
async def test_unaged_priority_and_availability_still_precede_identifier(
    tmp_path: Path, tie_break: str
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        await _tied_work(database, tie_break)
        page = await _advertise(database, NOW + 2)
        assert tuple(item.work_item_identifier for item in page) == ("z-priority", "a-lexical")
        result = await _claim(database, "stage-z-priority", now=NOW + 2)
        assert result.lease is not None
        assert (await database.fair_admissions(SCOPE))[0].work_item_identifier == "z-priority"
