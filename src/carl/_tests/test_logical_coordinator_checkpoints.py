"""Real coordinator image plans publish and resume without legacy work leases."""

# Private seed checkpoints start at retained observations, without marketplace traffic.
# pyright: reportPrivateUsage=false

from pathlib import Path
from typing import Any, Literal, cast
from uuid import uuid4

import anyio
import pytest

from carl import ebay_refresh_workers, facebook_listing_workers
from carl._tests.test_ebay_refresh_workers import _source_records
from carl._tests.test_facebook_acquisition_reuse import URL
from carl._tests.test_logical_acquisition_gate import _state
from carl._tests.test_stage_storage import COMPONENT
from carl._tests.test_worker import _provenance
from carl.coordinator_stages import COORDINATOR_SELECT_STAGE_KIND, CoordinatorWorkReference
from carl.core.ebay import EbaySearchRequest
from carl.core.ebay_items import EbayItemRequest, ExtractEbayItemPayload, extract_ebay_item_work
from carl.core.ebay_refresh import RefreshEbaySearchPayload, refresh_ebay_search_work
from carl.core.facebook_listing import (
    RequestFacebookListingDetailsPayload,
    request_facebook_listing_details_work,
)
from carl.core.models import JsonValue, RecordDraft
from carl.core.stages import StageDefinition
from carl.core.work import WorkDefinition, WorkRequester
from carl.core.worker import WorkOutcome
from carl.io.logical_execution_storage import LogicalExecutionStorage
from carl.io.scheduler_benchmark import _directories, _enqueue, _publish, _State, _terminal
from carl.io.sqlite import Database
from carl.work_runtime import RuntimeComposition, managed_worker_pool

pytestmark = pytest.mark.anyio
type Provider = Literal["ebay", "facebook"]


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


async def _seed(
    database: Database, state: _State, provider: Provider, identifier: str
) -> tuple[WorkDefinition, str, str]:
    observation = f"observation-{identifier}"
    if provider == "ebay":
        url = "https://i.ebayimg.com/images/g/shared/s-l1600.png"
        kind = ("carl", "ebay", "listing_observation")
        value: JsonValue = {
            "item_identifier": "123456789012",
            "classification": "detail",
            "gallery_urls": [url],
        }
        work = refresh_ebay_search_work(
            identifier=identifier,
            payload=RefreshEbaySearchPayload(
                base_search_run_record_identifier=f"base-{identifier}",
                search_work_identifier=f"search-{identifier}",
                search=EbaySearchRequest(query="eyepiece"),
                maximum_images=1,
            ),
        )
        result: JsonValue = {
            "stage": "items_complete",
            "observation_record_identifiers": [observation],
            "item_failures": 0,
            "description_failures": 0,
        }
        plan = ebay_refresh_workers._identifier(identifier, "image_plan")
    else:
        url = URL
        kind = ("carl", "facebook", "listing_observation")
        value = {
            "listing_id": "123",
            "images": [
                {
                    "original_url": url,
                    "photo_id": "photo-1",
                    "role": "listing_gallery",
                    "gallery_order": 0,
                    "source": {
                        "acquisition_record_id": f"source-{identifier}",
                        "block_index": 0,
                        "json_path": ["images", 0],
                    },
                    "declared_dimensions": {"width": 16, "height": 16},
                }
            ],
        }
        work = request_facebook_listing_details_work(
            identifier=identifier,
            payload=RequestFacebookListingDetailsPayload(
                listing_identifier="123", maximum_images=1
            ),
        )
        result = {"stage": "items_complete", "observation_record_identifier": observation}
        plan = facebook_listing_workers._identifier(identifier, "image_plan")
    state.urls.add(url)
    await _publish(
        database,
        state,
        (RecordDraft(identifier=observation, kind=kind, schema_version=1, value=value),),
    )
    await _enqueue(database, state, [work])
    storage = LogicalExecutionStorage(database._connections)
    epoch = await storage.next_epoch()
    await storage.activate_owner("fixture", epoch)
    operation = str(uuid4())
    execution = await storage.begin_attempt(
        work_item_identifier=identifier,
        operation_identifier=operation,
        token=str(uuid4()),
        owner_identifier="fixture",
        owner_epoch=epoch,
        command_identifier=str(uuid4()),
        component=COMPONENT,
        provenance=_provenance(),
        now_utc_ns=state.now(),
    )
    definition = StageDefinition(
        identifier=str(uuid4()),
        work_item_identifier=identifier,
        operation_identifier=operation,
        kind=COORDINATOR_SELECT_STAGE_KIND,
        payload=CoordinatorWorkReference(
            work_item_identifier=identifier, work_kind=work.kind, payload_schema_version=1
        ).model_dump(mode="json"),
    )
    _ = await storage.checkpoint(
        execution,
        command_identifier=str(uuid4()),
        result=result,
        resume_descriptor={
            "stage": definition.model_dump(mode="json"),
            "wait_kind": None,
            "progress_wait": None,
        },
        now_utc_ns=state.now(),
    )
    return work, operation, plan


@pytest.mark.parametrize("provider", ("ebay", "facebook"))
@pytest.mark.parametrize("action", ("complete", "restart", "cancel"))
async def test_real_image_plan_checkpoint_precedes_intake_and_survives_stop(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    provider: Provider,
    action: Literal["complete", "restart", "cancel"],
) -> None:
    state = await _state(tmp_path)
    directories = _directories(tmp_path)
    directories.data.mkdir()
    composition = RuntimeComposition(directories, state.stateless, state.probe, state.now)
    entered = anyio.Event()
    hold = action != "complete"
    rows: list[dict[str, JsonValue]] = []
    async with Database.managed(directories.database_file, initialize=True) as database:
        work, operation, plan = await _seed(database, state, provider, "parent")
        enqueue = database.enqueue_work_with_requests

        async def observed(definition: WorkDefinition, requester: WorkRequester, **kwargs: Any):
            # Plans and their input/output evidence must commit before child intake.
            _, _, value = await database.get_record(plan)
            assert isinstance(value, dict)
            if hold:
                entered.set()
                await anyio.sleep_forever()
            return await enqueue(definition, requester, **kwargs)

        monkeypatch.setattr(database, "enqueue_work_with_requests", observed)
        async with managed_worker_pool(database, tmp_path, composition=composition):
            with anyio.fail_after(10):
                if action == "complete":
                    rows = await _terminal(database, (work.identifier,))
                else:
                    await entered.wait()
                    snapshot = await LogicalExecutionStorage(database._connections).load(
                        work.identifier
                    )
                    assert (
                        snapshot is not None
                        and snapshot.execution.operation_identifier == operation
                    )
                    assert snapshot.result is not None
                    if action == "cancel":
                        _ = await database.cancel_work(
                            work.identifier,
                            reason="test",
                            caller="fixture",
                            requested_at_utc_ns=state.now(),
                        )
                        rows = await _terminal(database, (work.identifier,))
        if action == "cancel":
            assert rows[0]["state"] == "cancelled"
            assert not state.calls
            _ = await database.get_record(plan)
            return
        if action == "restart":
            hold = False
            async with managed_worker_pool(database, tmp_path, composition=composition):
                with anyio.fail_after(10):
                    rows = await _terminal(database, (work.identifier,))
        assert rows[0]["state"] == "completed", rows
        assert sum(state.calls.values()) == 1
        snapshot = await LogicalExecutionStorage(database._connections).load(work.identifier)
        assert snapshot is not None and snapshot.execution.operation_identifier == operation
        assert snapshot.execution.attempt == 1
        async with database._connections.reader() as connection:
            bindings = await (
                await connection.execute(
                    "SELECT count(*) FROM operation_outputs WHERE operation_id=? AND object_id=?",
                    (operation, plan),
                )
            ).fetchone()
            assert bindings == (1,)
            inputs = await (
                await connection.execute(
                    "SELECT count(*) FROM operation_inputs WHERE operation_id=?", (operation,)
                )
            ).fetchone()
            assert inputs is not None and cast(int, inputs[0]) > 0
            assert await (
                await connection.execute("SELECT count(*) FROM work_stages")
            ).fetchone() == (0,)
        # A second real coordinator retains a distinct caller's reuse evidence,
        # exercising the second intermediate checkpoint without another fetch.
        second, _, second_plan = await _seed(database, state, provider, "second")
        monkeypatch.setattr(database, "enqueue_work_with_requests", enqueue)
        async with managed_worker_pool(database, tmp_path, composition=composition):
            with anyio.fail_after(10):
                second_rows = await _terminal(database, (second.identifier,))
        assert second_rows[0]["state"] == "completed", second_rows
        assert sum(state.calls.values()) == 1
        _ = await database.get_record(second_plan)
        reuse_kind = ("carl", provider, "image_result" if provider == "ebay" else "image_reuse")
        reuses = await database.records_by_kind(reuse_kind)
        assert reuses


async def test_real_ebay_item_completion_advances_in_memory_to_image_plan(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    state = await _state(tmp_path)
    directories = _directories(tmp_path)
    directories.data.mkdir()
    item_calls = 0
    original = ebay_refresh_workers._item_phase

    async def observed(*args: Any, **kwargs: Any) -> WorkOutcome:
        nonlocal item_calls
        item_calls += 1
        assert item_calls <= 2, "Retained extracting_items checkpoint was reread after completion"
        return await original(*args, **kwargs)

    monkeypatch.setattr(ebay_refresh_workers, "_item_phase", observed)
    async with Database.managed(directories.database_file, initialize=True) as database:
        work, operation, plan = await _seed(database, state, "ebay", "parent")
        await _publish(
            database,
            state,
            (
                *_source_records("base-parent", ()),
                *_source_records("fresh-parent", ("123456789012",)),
                RecordDraft(
                    identifier="source", kind=("test", "source"), schema_version=1, value={}
                ),
            ),
        )
        extraction = extract_ebay_item_work(
            identifier="extraction",
            payload=ExtractEbayItemPayload(
                request=EbayItemRequest(item_identifier="123456789012"),
                acquisition_record_identifier="source",
            ),
        )
        _ = await database.enqueue_work(
            extraction,
            WorkRequester(
                request_identifier="item-request",
                kind=("carl", "ebay", "search_refresh", "item"),
                identifier=ebay_refresh_workers._identifier(
                    "parent", "item_requester", "123456789012"
                ),
                parent_work_identifier="parent",
                context={},
            ),
            event_identifier="enqueue-extraction",
            enqueued_at_utc_ns=state.now(),
        )
        storage = LogicalExecutionStorage(database._connections)
        snapshot = await storage.load("parent")
        assert snapshot is not None
        child = await storage.begin_attempt(
            work_item_identifier="extraction",
            operation_identifier="extract-operation",
            token="extract-token",
            owner_identifier=snapshot.execution.owner_identifier,
            owner_epoch=snapshot.execution.owner_epoch,
            command_identifier="begin-extraction",
            component=COMPONENT,
            provenance=_provenance(),
            now_utc_ns=state.now(),
        )
        _ = await storage.settle(
            child,
            command_identifier="complete-extraction",
            outcome="completed",
            result={
                "classification": "detail",
                "observation_record_identifier": "observation-parent",
                "description_work_identifiers": [],
            },
            now_utc_ns=state.now(),
        )
        _ = await storage.checkpoint(
            snapshot.execution,
            command_identifier="extracting-items",
            result={
                "stage": "extracting_items",
                "refreshed_search_run_record_identifier": "fresh-parent",
            },
            resume_descriptor=snapshot.resume_descriptor,
            now_utc_ns=state.now(),
        )
        async with managed_worker_pool(
            database,
            tmp_path,
            composition=RuntimeComposition(directories, state.stateless, state.probe, state.now),
        ):
            with anyio.fail_after(10):
                rows = await _terminal(database, (work.identifier,))
        assert rows[0]["state"] == "completed", rows
        assert item_calls == 1
        assert sum(state.calls.values()) == 1
        _ = await database.get_record(plan)
        snapshot = await storage.load("parent")
        assert snapshot is not None and snapshot.execution.operation_identifier == operation
