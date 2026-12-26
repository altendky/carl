"""An active acquisition lookup never scans the unstarted peer cohort per head."""

# Private VM counters measure the real production query on canonical fixtures.
# pyright: reportPrivateUsage=false

from collections.abc import Callable
from pathlib import Path

import pytest

from carl._tests.test_stage_storage import COMPONENT, NOW
from carl._tests.test_worker import _provenance
from carl.core.ebay_items import CollectEbayImagePayload, collect_ebay_image_work
from carl.core.fair_scheduling import SchedulingContext
from carl.core.resources import ResourceRequest
from carl.core.work import WorkCapability, WorkRequester
from carl.io.logical_execution_storage import LogicalExecutionStorage
from carl.io.sqlite import Database

pytestmark = pytest.mark.anyio


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


async def _seed(database: Database, identifiers: tuple[str, ...]) -> WorkCapability:
    capability: WorkCapability | None = None
    async with database._connections.writer():
        for identifier in identifiers:
            work = collect_ebay_image_work(
                identifier=identifier,
                payload=CollectEbayImagePayload(
                    item_identifier="123456789",
                    observation_record_identifier="observation",
                    reference_record_identifier=f"reference-{identifier}",
                    url="https://i.ebayimg.com/images/g/shared/s-l1600.png",
                ),
            )
            _ = await database.enqueue_work(
                work,
                WorkRequester(
                    request_identifier=f"request-{identifier}",
                    kind=("test", "root"),
                    identifier="root",
                    context={},
                    scheduling=SchedulingContext(
                        root_request_identifier="root", workspace_identifier="workspace"
                    ),
                ),
                event_identifier=f"enqueue-{identifier}",
                enqueued_at_utc_ns=NOW,
            )
            capability = WorkCapability(kind=work.kind, payload_schema_version=1)
    assert capability is not None
    return capability


async def _measure(database: Database, capability: WorkCapability, *, active: bool) -> int:
    steps = 0

    def progress() -> bool:
        nonlocal steps
        steps += 100
        return False

    async with database._connections.reader() as connection:
        await connection.set_progress_handler(progress, nsteps=100, id="acquisition-cost")
        try:
            candidates = await database.logical_work_candidates(
                capabilities=(capability,),
                excluded_identifiers=("zzowner",),
                now_utc_ns=NOW,
                limit=16,
            )
        finally:
            await connection.set_progress_handler(None, id="acquisition-cost")
    assert len(candidates) == (0 if active else 16)
    return steps


@pytest.mark.parametrize("active", (False, True))
async def test_acquisition_lookup_cost_uses_active_owners_not_pending_peer_cross_product(
    tmp_path: Path, active: bool, record_property: Callable[[str, object], None]
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        capability = await _seed(database, (*tuple(f"peer-{i:05}" for i in range(32)), "zzowner"))
        await database.enable_fair_scheduling(
            database._scheduler_scope(None),
            NOW,
            initial_resources=((capability, (ResourceRequest(name="http"),)),),
        )
        if active:
            storage = LogicalExecutionStorage(database._connections)
            await storage.activate_owner("owner", 1)
            _ = await storage.begin_attempt(
                work_item_identifier="zzowner",
                operation_identifier="operation",
                token="token",
                owner_identifier="owner",
                owner_epoch=1,
                command_identifier="begin",
                component=COMPONENT,
                provenance=_provenance(),
                now_utc_ns=NOW,
            )
        small = await _measure(database, capability, active=active)
        _ = await _seed(database, tuple(f"peer-{i:05}" for i in range(32, 1000)))
        large = await _measure(database, capability, active=active)
        record_property("vm_steps_32", small)
        record_property("vm_steps_1000", large)
        # Empty groups may inspect each blocked candidate once. A ready group
        # should do the same bounded head work regardless of pending peer count.
        assert large < small * (40 if active else 2)
