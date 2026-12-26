"""Fresh Facebook detail work feeds HTTP without waiting for retained-body CPU."""

# Reuse integration fixtures for real admission, evidence, and request charges.
# pyright: reportPrivateUsage=false

from pathlib import Path
from typing import cast

import pytest

from carl._tests.test_ebay_item_workers import (
    _Acquirer,
    _enqueue,
    _mapping,
    _provenance,
    _Response,
    _run_next,
)
from carl._tests.test_ebay_stateless_stages import _held, _identifier, _run, _start
from carl._tests.test_ebay_workers import _directories
from carl._tests.test_facebook import HTML
from carl.core.facebook_work import COLLECT_ITEM_WORK_KIND, CollectItemPayload, collect_item_work
from carl.core.http import RequestPlan
from carl.core.resources import ResourceRequest
from carl.core.stages import StageWaitKind, WaitWork
from carl.core.work import WorkCapability
from carl.core.worker import CompletedWork
from carl.facebook_stateless_stages import (
    FacebookStatelessStageDependencies,
    build_facebook_stateless_stage_registry,
)
from carl.facebook_workers import FacebookWorkerDependencies, build_facebook_worker_registry
from carl.io.local_resources import local_execution_resources
from carl.io.proton import ProtonSessionManager
from carl.io.sqlite import Database
from carl.io.stages import stage_manager

pytestmark = pytest.mark.anyio


@pytest.mark.parametrize("source", ("none", "prior", "overlap", "challenge"))
async def test_item_metadata_prepares_with_all_cpu_occupied_and_checks_reuse_offline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, source: str
) -> None:
    url = "https://www.facebook.com/marketplace/item/123/"
    payload = CollectItemPayload(
        listing_id="123", request_plan=RequestPlan(url=url, routing=("decodo", "personal", "items"))
    )
    pages = _Acquirer({url: _Response(HTML.encode())})
    source_pages = _Acquirer(
        {
            url: _Response(
                b'<html><form id="login_form"></form></html>'
                if source == "challenge"
                else HTML.encode()
            )
        }
    )
    async with Database.managed(
        tmp_path / "carl.sqlite3", initialize=True, resource_capacities={"cpu": 1}
    ) as database:
        legacy = build_facebook_worker_registry(
            FacebookWorkerDependencies(database, source_pages, _identifier)
        )
        if source != "none":
            _ = await _enqueue(
                database,
                collect_item_work(
                    identifier="source", payload=payload, not_before_utc_ns=0
                ).model_copy(update={"deduplication_identity": ("source",)}),
                _identifier,
            )
        source_work = None
        if source == "prior":
            source_work = await _run_next(database, legacy, _identifier, COLLECT_ITEM_WORK_KIND)
        registry = build_facebook_stateless_stage_registry(
            FacebookStatelessStageDependencies(
                database,
                _directories(tmp_path),
                _identifier,
                cast(ProtonSessionManager, object()),
                item_acquirer=pages,
            )
        )
        definition = collect_item_work(
            identifier="target", payload=payload, not_before_utc_ns=0
        ).model_copy(update={"deduplication_identity": ("target",)})
        initial, component = await _start(database, registry, definition)
        adapter = registry.require_adapter(
            WorkCapability(kind=definition.kind, payload_schema_version=1)
        )
        assert initial.resources == adapter.initial_resources == ()
        if source in {"overlap", "challenge"}:
            source_work = await _run_next(database, legacy, _identifier, COLLECT_ITEM_WORK_KIND)
        manager = stage_manager(database)

        async def unexpected_body_read(*_args: object, **_kwargs: object) -> None:
            pytest.fail("Metadata preparation must not read retained body bytes")

        async with manager.resources.admit(ResourceRequest(name="cpu")):
            with manager.resources.acquire_active_pool() as owner:
                async with manager.admit(
                    initial.identifier, component=component, provenance=_provenance(), invocation={}
                ) as admission:
                    assert admission.execution is not None, admission.result
                    with monkeypatch.context() as scoped:
                        scoped.setattr(database, "get_artifact", unexpected_body_read)
                        async with local_execution_resources((), owner):
                            prepared = await registry.run(admission.execution)
                    assert isinstance(prepared, WaitWork)
                    assert prepared.wait_kind is StageWaitKind.RESOURCE
                    assert await _held(database, "cpu") == 1
                    await admission.execution.apply(prepared)
            if source in {"overlap", "challenge"}:
                assert prepared.continuation.resources == (ResourceRequest(name="cpu"),)
                async with manager.admit(
                    prepared.continuation.identifier,
                    component=component,
                    provenance=_provenance(),
                    invocation={},
                ) as blocked:
                    assert blocked.execution is None
                    assert blocked.result.wait_kind is StageWaitKind.RESOURCE
            else:
                assert prepared.continuation.resources == (ResourceRequest(name="http"),)
        assert not pages.plans
        if source in {"overlap", "challenge"}:
            outcome = await _run(manager, registry, prepared.continuation, component)
            if source == "overlap":
                assert isinstance(outcome, CompletedWork)
                assert source_work is not None
                acquisition = _mapping(source_work["result"])["acquisition_record_identifier"]
                assert _mapping(outcome.result)["reused_acquisition"] is True
                assert outcome.inputs[0].object_identifier == acquisition
                assert outcome.follow_on_work[0].definition.payload == {
                    "acquisition_record_identifier": acquisition
                }
                requester = outcome.follow_on_work[0].requester
                assert requester.identifier == acquisition
                assert requester.context == {"operation_identifier": initial.operation_identifier}
                assert not pages.plans
                return
            assert isinstance(outcome, WaitWork)
            assert outcome.continuation.resources == (ResourceRequest(name="http"),)
            prepared = outcome
        captured = await _run(manager, registry, prepared.continuation, component)
        assert isinstance(captured, WaitWork)
        completed = await _run(manager, registry, captured.continuation, component)
        assert isinstance(completed, CompletedWork)
        assert not _mapping(completed.result).get("reused_acquisition")
        assert len(pages.plans) == 1
