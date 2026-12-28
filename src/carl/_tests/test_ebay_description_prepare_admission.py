"""Description metadata preparation feeds HTTP independently of CPU occupancy."""

# Reuse staged worker fixtures to exercise actual handler and admission paths.
# pyright: reportPrivateUsage=false

from pathlib import Path

import pytest

from carl._tests.test_ebay_item_workers import (
    DESCRIPTION_URL,
    ITEM,
    _provenance,
    _Response,
    _retain_records,
)
from carl._tests.test_ebay_stateless_stages import (
    _Capture,
    _dependencies,
    _held,
    _identifier,
    _start,
)
from carl.core.ebay_items import (
    CollectEbayDescriptionPayload,
    EbayItemRequest,
    collect_ebay_description_work,
)
from carl.core.models import RecordDraft
from carl.core.resources import ResourceRequest
from carl.core.stages import StageWaitKind, WaitWork
from carl.core.work import WorkCapability
from carl.ebay_stateless_stages import build_ebay_stateless_stage_registry
from carl.io.local_resources import local_execution_resources
from carl.io.sqlite import Database
from carl.io.stages import stage_manager

pytestmark = pytest.mark.anyio


async def test_description_prepare_reaches_http_with_all_cpu_occupied(tmp_path: Path) -> None:
    async with Database.managed(
        tmp_path / "carl.sqlite3", initialize=True, resource_capacities={"cpu": 1}
    ) as database:
        await _retain_records(
            database,
            (
                RecordDraft(
                    identifier="observation-1",
                    kind=("carl", "ebay", "listing_observation"),
                    schema_version=1,
                    value={"item_identifier": ITEM, "description_url": DESCRIPTION_URL},
                ),
            ),
            _identifier,
        )
        capture = _Capture({DESCRIPTION_URL: _Response(b"<p>description</p>", "text/html")})
        registry = build_ebay_stateless_stage_registry(_dependencies(database, tmp_path, capture))
        definition = collect_ebay_description_work(
            identifier=_identifier(),
            payload=CollectEbayDescriptionPayload(
                request=EbayItemRequest(item_identifier=ITEM),
                observation_record_identifier="observation-1",
                url=DESCRIPTION_URL,
            ),
        )
        adapter = registry.require_adapter(
            WorkCapability(kind=definition.kind, payload_schema_version=1)
        )
        assert adapter.initial_resources == ()
        initial, component = await _start(database, registry, definition)
        assert initial.resources == ()
        manager = stage_manager(database)
        async with manager.resources.admit(ResourceRequest(name="cpu")):
            with manager.resources.acquire_active_pool() as owner:
                async with manager.admit(
                    initial.identifier, component=component, provenance=_provenance(), invocation={}
                ) as admission:
                    assert admission.execution is not None, admission.result
                    async with local_execution_resources((), owner):
                        outcome = await registry.run(admission.execution)
                    assert isinstance(outcome, WaitWork)
                    assert outcome.wait_kind is StageWaitKind.RESOURCE
                    assert outcome.continuation.resources == (ResourceRequest(name="http"),)
                    assert await _held(database, "cpu") == 1
                    await admission.execution.apply(outcome)
