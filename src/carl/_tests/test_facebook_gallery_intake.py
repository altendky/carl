"""Gallery producers preserve every evidence edge in bounded atomic intake."""

# Exercise the existing private producer phases against genuine SQLite intake.
# pyright: reportPrivateUsage=false

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Literal

import apsw
import pytest

from carl import facebook_listing_workers as listing
from carl import facebook_refresh_workers as refresh
from carl._tests.test_ebay_item_workers import _identifiers, _retain_records
from carl._tests.test_facebook_acquisition_reuse import URL, _reference
from carl._tests.test_pipeline_search_occurrences import _attempt
from carl.core.facebook_images import CollectImagePayload, collect_image_work
from carl.core.facebook_listing import RequestFacebookListingDetailsPayload
from carl.core.facebook_refresh import RefreshSearchPayload
from carl.core.fair_scheduling import SchedulingContext
from carl.core.http import RequestPlan
from carl.core.models import Header, JsonValue, RecordDraft
from carl.core.work import SchedulingScope, SchedulingScopeKind, WorkDefinition, WorkRequester
from carl.core.worker import RetryWork
from carl.io.logical_benchmark import _measure_writer
from carl.io.sqlite import Database

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from apsw import SQLiteValue

    from carl.core.worker import WorkOutcome

pytestmark = pytest.mark.anyio
ROUTING = ("proton", "personal", "test")
PARENT_KIND = ("test", "gallery")


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


async def _rows(
    database: Database, sql: str, bindings: tuple[SQLiteValue, ...] = ()
) -> list[tuple[SQLiteValue, ...]]:
    async with database._connections.reader() as connection:
        return await (await connection.execute(sql, bindings)).fetchall()


async def _fixture(
    database: Database, producer: Literal["listing", "refresh"], count: int, *, shared: bool = False
) -> tuple[Callable[[], Awaitable[WorkOutcome]], str | None]:
    identifiers = _identifiers()
    parent = WorkDefinition(
        identifier="parent",
        kind=PARENT_KIND,
        payload_schema_version=1,
        payload=None,
        deduplication_identity=("parent",),
        not_before_utc_ns=0,
        scopes=(
            SchedulingScope(kind=SchedulingScopeKind.OVERALL, identity=()),
            SchedulingScope(kind=SchedulingScopeKind.WORK_KIND, identity=PARENT_KIND),
        ),
    )
    _ = await database.enqueue_work(
        parent,
        WorkRequester(
            request_identifier="parent-request",
            kind=("test",),
            identifier="root",
            context={},
            scheduling=SchedulingContext(
                root_request_identifier="root", workspace_identifier="workspace"
            ),
        ),
        event_identifier="parent-event",
        enqueued_at_utc_ns=0,
    )
    context = await _attempt(database, "parent", "facebook", work_kind=PARENT_KIND)
    references = tuple(
        _reference(URL).model_copy(update={"gallery_order": index, "json_path": ("images", index)})
        for index in range(count)
    )
    reference_ids = [f"reference-{index}" for index in range(count)]
    if producer == "listing":
        plan_id = listing._identifier("parent", "image_plan")
        kind = ("carl", "facebook", "listing_details_image_plan")
        plan: dict[str, JsonValue] = {
            "reference_record_identifiers": reference_ids,
            "download_groups": [reference_ids],
            "reuses": [],
        }
    else:
        plan_id = refresh._stable_identifier("parent", "image_plan")
        kind = ("carl", "facebook", "image_followup_plan")
        plan = {
            "reference_record_identifiers": reference_ids,
            "selected_reference_record_identifiers": reference_ids,
            "reuse_decisions": [],
        }
    await _retain_records(
        database,
        (
            *tuple(
                RecordDraft(
                    identifier=identifier,
                    kind=("carl", "facebook", "gallery_image_reference"),
                    schema_version=1,
                    value=reference.model_dump(mode="json"),
                )
                for identifier, reference in zip(reference_ids, references, strict=True)
            ),
            RecordDraft(identifier=plan_id, kind=kind, schema_version=1, value=plan),
        ),
        identifiers,
    )
    canonical: str | None = None
    if shared:
        canonical = "canonical-image"
        definition = collect_image_work(
            identifier=canonical,
            payload=CollectImagePayload(
                reference_record_identifier=reference_ids[0],
                reference=references[0],
                request_plan=RequestPlan(
                    url=URL,
                    headers=(
                        Header(
                            name=b"Accept",
                            value=b"image/avif,image/webp,image/apng,image/*,*/*;q=0.8",
                        ),
                    ),
                    follow_redirects=False,
                    max_redirects=0,
                    routing=ROUTING,
                    compression=("identity",),
                ),
            ),
            not_before_utc_ns=0,
        )
        _ = await database.enqueue_work(
            definition,
            WorkRequester(
                request_identifier="canonical-request",
                kind=("test",),
                identifier="shared",
                context={},
                scheduling=SchedulingContext(
                    root_request_identifier="shared-root", workspace_identifier="shared-workspace"
                ),
            ),
            event_identifier="canonical-event",
            enqueued_at_utc_ns=0,
        )
        if producer == "listing":
            # The intake winner may already own this exact evidence edge.
            await database.attach_work_request(
                canonical,
                WorkRequester(
                    request_identifier="prior-reference",
                    kind=("carl", "facebook", "gallery_image_reference"),
                    identifier=reference_ids[0],
                    parent_work_identifier="parent",
                    context={},
                ),
                event_identifier="prior-reference-event",
                requested_at_utc_ns=0,
            )
    if producer == "listing":

        async def run() -> WorkOutcome:
            return await listing._image_phase(
                RequestFacebookListingDetailsPayload(
                    listing_identifier="123", maximum_images=1, image_routing=ROUTING
                ),
                {"observation_record_identifier": "observation-123"},
                context,
                listing.FacebookListingWorkerDependencies(database, identifiers),
            )
    else:
        payload = RefreshSearchPayload.model_validate(
            {
                "base_search_run_record_identifier": "base",
                "search_work_identifier": "search",
                "search": {
                    "request": {
                        "query": "telescope",
                        "location": {"kind": "facebook_location", "identifier": "123"},
                        "radius": {"value": 60, "unit": "miles"},
                    },
                    "traversal": {"maximum_pages": 1},
                    "routing": ROUTING,
                },
                "item_routing": ROUTING,
                "image_routing": ROUTING,
                "maximum_images": 1,
            }
        )

        async def run() -> WorkOutcome:
            return await refresh._image_phase(
                payload,
                {"refreshed_search_run_record_identifier": "fresh"},
                context,
                refresh.RefreshWorkerDependencies(database, identifiers),
            )

    return run, canonical


@pytest.mark.parametrize("producer", ("listing", "refresh"))
@pytest.mark.parametrize("count", (2, 35))
@pytest.mark.parametrize("shared", (False, True))
async def test_gallery_bundle_keeps_all_edges_actual_child_and_repeat_safety(
    tmp_path: Path, producer: Literal["listing", "refresh"], count: int, shared: bool
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        run, canonical = await _fixture(database, producer, count, shared=shared)
        async with _measure_writer(database._connections) as cost:
            outcome = await run()
        assert isinstance(outcome, RetryWork)
        children = await _rows(database, "SELECT id FROM work_items WHERE id!='parent'")
        assert len(children) == 1
        child = children[0][0]
        assert isinstance(child, str)
        if shared:
            assert child == canonical
            assert (await database.work_scheduling(child)).root_request_identifier == "shared-root"
        else:
            assert await database.work_scheduling(child) == await database.work_scheduling("parent")
        already_linked = int(shared and producer == "listing")
        assert cost.transactions == 1 + max(0, count - already_linked - 31)
        assert await _rows(
            database, "SELECT count(*) FROM work_requests WHERE work_item_id=?", (child,)
        ) == [(count + 1 + int(shared),)]
        assert await _rows(
            database,
            'SELECT requester_identifier FROM work_requests WHERE work_item_id=? AND requester_kind_parts_json=\'["carl","facebook","gallery_image_reference"]\' ORDER BY requester_identifier',
            (child,),
        ) == [
            (identifier,) for identifier in sorted(f"reference-{index}" for index in range(count))
        ]
        assert await _rows(
            database,
            "SELECT count(*) FROM work_events WHERE work_item_id=? AND event_kind='requester_attached'",
            (child,),
        ) == [(count + int(shared),)]
        assert await _rows(
            database,
            "SELECT count(*) FROM work_consumer_edges WHERE parent_work_id='parent' AND child_work_id=?",
            (child,),
        ) == [(2,)]
        async with _measure_writer(database._connections) as repeated:
            assert isinstance(await run(), RetryWork)
        assert repeated.transactions == 0
        assert await _rows(
            database, "SELECT count(*) FROM work_requests WHERE work_item_id=?", (child,)
        ) == [(count + 1 + int(shared),)]


@pytest.mark.parametrize("producer", ("listing", "refresh"))
async def test_gallery_attachment_failure_does_not_publish_partial_child(
    tmp_path: Path, producer: Literal["listing", "refresh"]
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        run, _ = await _fixture(database, producer, 2)
        async with database._connections.writer() as connection:
            _ = await connection.execute(
                """CREATE TRIGGER reject_gallery BEFORE INSERT ON work_requests WHEN NEW.requester_identifier='reference-1' BEGIN SELECT RAISE(ABORT,'fixture rejection'); END"""
            )
        before = await database.work_progress_watermark()
        with pytest.raises(apsw.ConstraintError, match="fixture rejection"):
            _ = await run()
        assert await _rows(database, "SELECT id FROM work_items WHERE id!='parent'") == []
        assert await _rows(
            database,
            'SELECT count(*) FROM work_requests WHERE requester_kind_parts_json=\'["carl","facebook","gallery_image_reference"]\'',
        ) == [(0,)]
        assert await database.work_progress_watermark() == before
