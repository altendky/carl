"""Parent search admits bounded waves and publishes useful partial results durably."""

# pyright: reportPrivateUsage=false

from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path
from typing import cast
from uuid import uuid4

import pytest

from carl._tests.test_ebay_workers import _directories
from carl._tests.test_facebook_work import _payload
from carl.core.facebook_search import (
    OverlappingPricePartitionSearchTraversalStrategy,
    PricePartitionSearchTraversalState,
    SearchPageFacts,
    SearchPricePartitionOrder,
    SearchTraversalPolicy,
)
from carl.core.facebook_search_lanes import LaneSearchPayload
from carl.core.facebook_work import (
    COLLECT_SEARCH_PAYLOAD_SCHEMA_VERSION,
    CollectSearchPayload,
    collect_search_work,
)
from carl.core.json import encode_json
from carl.core.models import JsonValue, RecordDraft
from carl.core.stages import StageAttemptContext, StageDefinition, WaitWork
from carl.core.work import EnqueueResult, WorkCapability, WorkDefinition, WorkRequester
from carl.core.worker import CompletedWork, TerminalFailureWork
from carl.facebook_parallel_search import ParallelSearchProgress, build_parallel_search_registry
from carl.facebook_session_stages import (
    FacebookResidentPool,
    FacebookSessionStageDependencies,
    SearchProgress,
    build_facebook_session_stage_registry,
)
from carl.io.proton import ProtonSessionManager
from carl.io.sqlite import Database
from carl.io.stage_workers import StageHandlerRegistry
from carl.marketplace_projection import run_listing_identifiers

pytestmark = pytest.mark.anyio


def _mapping(value: JsonValue) -> dict[str, JsonValue]:
    assert isinstance(value, dict)
    return cast("dict[str, JsonValue]", value)


@dataclass
class _Database:
    """Durable-store boundary fixture; handlers still exchange real typed records."""

    records: dict[str, RecordDraft] = field(default_factory=dict)
    rows: dict[str, dict[str, JsonValue]] = field(default_factory=dict)
    definitions: dict[str, WorkDefinition] = field(default_factory=dict)
    requests: dict[str, WorkRequester] = field(default_factory=dict)
    watermark: int = 0
    cancellations: list[str] = field(default_factory=list)

    async def work_progress(self, identifiers: tuple[str, ...]) -> tuple[dict[str, JsonValue], ...]:
        return tuple(self.rows[identifier] for identifier in identifiers)

    async def work_progress_watermark(self) -> int:
        return self.watermark

    async def get_record(self, identifier: str) -> tuple[tuple[str, ...], int, JsonValue]:
        record = self.records[identifier]
        return record.kind, record.schema_version, record.value

    async def records_by_identifiers(
        self, identifiers: list[str]
    ) -> tuple[tuple[str, tuple[str, ...], int, JsonValue], ...]:
        return tuple(
            [(identifier, *(await self.get_record(identifier))) for identifier in identifiers]
        )

    async def enqueue_work(
        self,
        definition: WorkDefinition,
        requester: WorkRequester,
        *,
        event_identifier: str,
        enqueued_at_utc_ns: int,
    ) -> EnqueueResult:
        del event_identifier, enqueued_at_utc_ns
        created = definition.identifier not in self.definitions
        if not created:
            assert self.definitions[definition.identifier] == definition
            assert self.requests[definition.identifier] == requester
        self.definitions[definition.identifier] = definition
        self.requests[definition.identifier] = requester
        _ = self.rows.setdefault(
            definition.identifier,
            {"identifier": definition.identifier, "state": "leased", "result": None},
        )
        return EnqueueResult(
            work_item_identifier=definition.identifier, created=created, eligible_at_utc_ns=0
        )

    async def cancel_work(
        self, identifier: str, *, reason: str, caller: str, requested_at_utc_ns: int
    ) -> dict[str, JsonValue]:
        assert reason == "parallel_search_stopped" and caller == "parent"
        assert requested_at_utc_ns >= 0
        assert self.rows[identifier]["state"] == "pending"
        self.cancellations.append(identifier)
        self.rows[identifier]["state"] = "cancelled"
        self.watermark += 1
        return {}

    def publish(self, work: str, outcome: WaitWork | CompletedWork | TerminalFailureWork) -> None:
        for record in outcome.records:
            assert record.identifier not in self.records
            self.records[record.identifier] = record
        self.rows[work] = {
            "identifier": work,
            "state": "pending"
            if isinstance(outcome, WaitWork)
            else "completed"
            if isinstance(outcome, CompletedWork)
            else "terminal_failure",
            "result": outcome.result,
        }
        self.watermark += 1


@dataclass
class _Harness:
    database: _Database
    registry: StageHandlerRegistry
    stage: StageDefinition
    now: int = 1_000

    async def run(self, *, publish: bool = True) -> WaitWork | CompletedWork | TerminalFailureWork:
        stage = self.stage
        result = await self.registry.require_stage(stage).execute(
            stage.payload,
            StageAttemptContext(
                work_item_identifier=stage.work_item_identifier,
                operation_identifier=stage.operation_identifier,
                lease_token="token",
                worker_identifier="owner",
                attempt=1,
                stage_identifier=stage.identifier,
                execution=1,
            ),
        )
        assert isinstance(result, (WaitWork, CompletedWork, TerminalFailureWork))
        if publish:
            self.database.publish(stage.work_item_identifier, result)
            if isinstance(result, WaitWork):
                self.stage = result.continuation
        return result

    def progress(self) -> ParallelSearchProgress:
        result = _mapping(self.database.rows["parent"]["result"])
        reference = result["progress_record_identifier"]
        assert isinstance(reference, str)
        return ParallelSearchProgress.model_validate_json(
            encode_json(self.database.records[reference].value)
        )

    def page(
        self,
        ordinal: int,
        *,
        listing_ids: tuple[str, ...] | None = None,
        has_next_page: bool = False,
    ) -> None:
        progress = self.progress()
        lane_index = (ordinal - 1) % len(progress.lane_identifiers)
        identifier = progress.lane_identifiers[lane_index]
        definition = self.database.definitions[identifier]
        lane = LaneSearchPayload.model_validate_json(encode_json(definition.payload))
        row = self.database.rows[identifier]
        prior = row.get("result")
        reference = (
            _mapping(prior).get("progress_record_identifier") if isinstance(prior, dict) else None
        )
        if isinstance(reference, str):
            saved = SearchProgress.model_validate_json(
                encode_json(self.database.records[reference].value)
            )
        else:
            saved = SearchProgress(
                search=progress.search,
                traversal=PricePartitionSearchTraversalState(
                    search_run_identifier=f"lane-run-{identifier}",
                    attempt=1,
                    policy=SearchTraversalPolicy(maximum_pages=10_000),
                    strategy=progress.traversal.strategy,
                    partitions=lane.local_partitions(),
                ),
                navigation_headers=(),
                retry_scope="stack",
                accounted_at_utc_ns=self.now,
                lane=lane.identity(),
            )
        local = (ordinal - 1) // len(progress.lane_identifiers) + 1
        listing_ids = listing_ids or (str(ordinal),)
        occurrences: list[JsonValue] = []
        for position, listing in enumerate(listing_ids):
            source = f"source-{ordinal}-{position}"
            occurrences.append(source)
            self.database.records[source] = RecordDraft(
                identifier=source,
                kind=("carl", "facebook", "search_listing_occurrence"),
                schema_version=1,
                value={
                    "listing_identifier": listing,
                    "search_run_identifier": saved.traversal.search_run_identifier,
                    "page_ordinal": local,
                    "price_partition": lane.local_partitions()[local - 1].model_dump(mode="json"),
                    "acquisition_record_identifier": f"capture-{ordinal}",
                },
            )
        page: dict[str, JsonValue] = {
            "page_ordinal": local,
            "original_partition_ordinal": ordinal,
            "price_partition": lane.local_partitions()[local - 1].model_dump(mode="json"),
            "listing_occurrence_records": occurrences,
            "page_facts": SearchPageFacts(
                listing_identifiers=listing_ids,
                has_next_page=has_next_page,
                interval_elapsed_duration_ns=500,
                transferred_bytes=100,
                decoded_body_bytes=200,
            ).model_dump(mode="json"),
        }
        saved = saved.model_copy(update={"pages": (*saved.pages, page)})
        reference = str(uuid4())
        self.database.records[reference] = RecordDraft(
            identifier=reference,
            kind=("carl", "facebook", "search_stage_progress"),
            schema_version=1,
            value=saved.model_dump(mode="json"),
        )
        row["result"] = {"progress_record_identifier": reference}
        self.database.watermark += 1


async def _harness(
    tmp_path: Path, *, policy: SearchTraversalPolicy | None = None, buckets: int = 8
) -> _Harness:
    database = _Database(
        rows={"parent": {"identifier": "parent", "state": "pending", "result": None}}
    )
    source = _payload()
    assert source.request.price is not None
    payload = source.model_copy(
        update={
            "routing": ("decodo", "fixture", "datacenter"),
            "request": source.request.model_copy(
                update={
                    "price": source.request.price.model_copy(
                        update={"maximum": Decimal(buckets * 10)}
                    )
                }
            ),
            "traversal": policy or SearchTraversalPolicy(maximum_pages=100),
            "traversal_strategy": OverlappingPricePartitionSearchTraversalStrategy(
                width=Decimal(10), order=SearchPricePartitionOrder.ASCENDING
            ),
        }
    )
    holder: list[_Harness] = []
    dependencies = FacebookSessionStageDependencies(
        database=cast(Database, cast(object, database)),
        directories=_directories(tmp_path),
        new_identifier=lambda: str(uuid4()),
        proton_manager=cast(ProtonSessionManager, object()),
        residents=cast(FacebookResidentPool, object()),
        utc_now_ns=lambda: holder[0].now,
    )
    serial = build_facebook_session_stage_registry(dependencies)
    registry = build_parallel_search_registry(dependencies, serial)
    work = collect_search_work(identifier="parent", payload=payload, not_before_utc_ns=0)
    adapter = registry.require_adapter(
        WorkCapability(kind=work.kind, payload_schema_version=COLLECT_SEARCH_PAYLOAD_SCHEMA_VERSION)
    )
    harness = _Harness(
        database, registry, adapter.initial_stage(work, "prepare", "parent-operation")
    )
    holder.append(harness)
    assert harness.stage.resident_session_identifier is None
    assert harness.stage.resources == ()
    _ = await harness.run()
    _ = await harness.run()
    return harness


async def test_out_of_order_bucket_completion_streams_each_accepted_prefix(tmp_path: Path) -> None:
    h = await _harness(tmp_path)
    assert h.progress().grants == (1, 2, 3, 4)
    assert len(h.database.definitions) == 4
    h.page(4)
    result = await h.run()
    assert isinstance(result, WaitWork) and result.progress_wait is not None
    assert h.progress().traversal.partitions_processed == 0
    h.page(1, listing_ids=("100", "200"))
    h.now += 100
    _ = await h.run()
    progress = h.progress()
    assert progress.traversal.unique_listing_identifiers == ("100", "200")
    assert progress.traversal.elapsed_duration_ns == 100
    assert progress.grants == (1, 2, 3, 4)
    parent_occurrence = h.database.records[
        cast(str, progress.pages[0]["listing_occurrence_records"][0])
    ]
    value = _mapping(parent_occurrence.value)
    assert value["search_run_identifier"] == progress.traversal.search_run_identifier
    assert value["acquisition_record_identifier"] == "capture-1"
    h.page(3)
    h.page(2, listing_ids=("200", "300"))
    h.now += 100
    _ = await h.run()
    progress = h.progress()
    assert progress.traversal.partitions_processed == 4
    assert progress.traversal.unique_listing_identifiers == ("100", "200", "300", "3", "4")
    assert progress.traversal.elapsed_duration_ns == 200
    assert progress.traversal.transferred_bytes == 400
    assert progress.grants == (5, 6, 7, 8)


async def test_parent_does_not_watch_ready_lanes_waiting_for_an_earlier_bucket(
    tmp_path: Path,
) -> None:
    h = await _harness(tmp_path)
    initial = h.progress()
    for ordinal in (2, 3, 4):
        h.page(ordinal)
    waiting = await h.run()
    assert isinstance(waiting, WaitWork) and waiting.progress_wait is not None
    # Watching a ready lane here would create a progress feedback loop: parent
    # checkpoints wake that lane, its unchanged grant wait wakes the parent.
    assert waiting.progress_wait.watch.work_identifiers == (initial.lane_identifiers[0],)
    assert h.progress().traversal.partitions_processed == 0
    h.page(1)
    _ = await h.run()
    assert h.progress().traversal.unique_listing_identifiers == ("1", "2", "3", "4")
    assert h.progress().grants == (5, 6, 7, 8)


async def test_global_result_limit_stops_before_another_wave_and_waits_for_cleanup(
    tmp_path: Path,
) -> None:
    h = await _harness(tmp_path, policy=SearchTraversalPolicy(maximum_results=2))
    for ordinal in (4, 3, 2, 1):
        h.page(ordinal)
    _ = await h.run()
    progress = h.progress()
    assert progress.stopped
    assert progress.traversal.partitions_processed == 2
    assert progress.traversal.unique_listing_identifiers == ("1", "2")
    assert len(progress.pages) == 2
    assert all(f"source-{i}-0" in h.database.records for i in (3, 4))
    waiting = await h.run()
    assert isinstance(waiting, WaitWork) and waiting.progress_wait is not None
    for identifier in progress.lane_identifiers:
        h.database.rows[identifier]["state"] = "completed"
    done = await h.run()
    assert isinstance(done, CompletedWork)
    assert _mapping(done.result)["pages_processed"] == 2
    runs = [r for r in done.records if r.kind == ("carl", "facebook", "search_run")]
    assert len(runs) == 1
    assert _mapping(runs[0].value)["pages"] == list(progress.pages)


async def test_page_limit_reduces_known_wave_before_dispatch(tmp_path: Path) -> None:
    h = await _harness(tmp_path, policy=SearchTraversalPolicy(maximum_pages=2))
    assert h.progress().grants == (1, 2)
    assert len(h.database.definitions) == 2


async def test_replayed_launch_reattaches_identical_child_work_without_more_requests(
    tmp_path: Path,
) -> None:
    h = await _harness(tmp_path)
    identifiers = tuple(h.database.definitions)
    prepare = next(
        handler
        for handler in h.registry.handlers
        if handler.kind[-2:] == ("parallel_search", "prepare")
    )
    # Resume through the public entry adapter as an owner recovery does; retained
    # generation and deterministic requester IDs recover a partially applied launch.
    stage = h.stage.model_copy(
        update={
            "kind": prepare.kind,
            "payload": {
                "work_kind": ["carl", "facebook", "work", "collect_search"],
                "payload_schema_version": COLLECT_SEARCH_PAYLOAD_SCHEMA_VERSION,
                "payload": h.progress().search.model_dump(mode="json"),
            },
        }
    )
    h.stage = stage
    _ = await h.run()
    _ = await h.run()
    assert tuple(h.database.definitions) == identifiers
    assert len(h.database.requests) == 4


async def test_failed_lane_publishes_stop_and_preserves_completed_prefix(tmp_path: Path) -> None:
    h = await _harness(tmp_path)
    h.page(1)
    h.page(3)
    failed = h.progress().lane_identifiers[1]
    h.database.rows[failed].update(state="terminal_failure", error={"kind": "exhausted"})
    stopped = await h.run()
    assert isinstance(stopped, WaitWork)
    assert h.progress().stopped and h.progress().traversal.partitions_processed == 1
    wait = await h.run()
    assert isinstance(wait, WaitWork) and wait.progress_wait is not None
    assert failed not in wait.progress_wait.watch.work_identifiers
    for identifier in h.progress().lane_identifiers:
        h.database.rows[identifier]["state"] = "completed"
    result = await h.run()
    assert isinstance(result, CompletedWork)
    details = _mapping(result.result)
    assert details["state"] == "partial"
    assert details["pages_processed"] == 2
    assert details["warnings"] == ["partial_search_results"]
    assert _mapping(details["partial_failure"])["kind"] == "parallel_search_lane_failed"
    assert details["search_coverage"] == {
        "complete": False,
        "accepted_partition_count": 2,
        "planned_partition_count": 8,
        "saturated_partition_count": 0,
        "accepted_partition_ordinals": [1, 3],
        "missing_partition_ordinals": [2, 4, 5, 6, 7, 8],
    }
    run = next(r for r in result.records if r.kind == ("carl", "facebook", "search_run"))
    saved = _mapping(run.value)
    pages = saved["pages"]
    assert isinstance(pages, list)
    assert [_mapping(page)["page_ordinal"] for page in pages] == [1, 3]
    assert len(h.progress().pages) == 1
    assert h.progress().traversal.partitions_processed == 1
    traversal = _mapping(saved["traversal"])
    assert traversal["resumable"] is False
    assert traversal["partitions_processed"] == 2
    assert await run_listing_identifiers(
        cast(Database, cast(object, h.database)), run.identifier
    ) == (
        "1",
        "3",
    )
    assert saved["warnings"] == details["warnings"]
    assert saved["partial_failure"] == details["partial_failure"]
    assert saved["search_coverage"] == details["search_coverage"]
    assert "source-3-0" in h.database.records


async def test_first_failed_bucket_salvages_sparse_siblings_as_readable_refresh_base(
    tmp_path: Path,
) -> None:
    h = await _harness(tmp_path)
    h.page(2, listing_ids=("20", "100"))
    h.page(4, listing_ids=("40", "100"), has_next_page=True)
    failed = h.progress().lane_identifiers[0]
    h.database.rows[failed].update(state="terminal_failure", error={"kind": "exhausted"})
    _ = await h.run()
    assert h.progress().traversal.partitions_processed == 0
    for identifier in h.progress().lane_identifiers:
        h.database.rows[identifier]["state"] = "completed"
    result = await h.run()
    assert isinstance(result, CompletedWork)
    details = _mapping(result.result)
    assert details["state"] == "partial"
    assert details["pages_processed"] == 2
    assert details["listing_observations"] == 4
    assert details["unique_listings"] == 3
    assert details["saturated_price_partitions"] == [4]
    assert _mapping(details["search_coverage"])["accepted_partition_ordinals"] == [2, 4]
    run = next(r for r in result.records if r.kind == ("carl", "facebook", "search_run"))
    saved = _mapping(run.value)
    traversal = _mapping(saved["traversal"])
    assert traversal["resumable"] is False
    assert traversal["transferred_bytes"] == 200
    assert traversal["decoded_body_bytes"] == 400
    assert traversal["saturated_partition_ordinals"] == [4]
    saved_pages = saved["pages"]
    assert isinstance(saved_pages, list)
    for page in saved_pages:
        mapping = _mapping(page)
        references = mapping["listing_occurrence_records"]
        assert isinstance(references, list)
        for reference in references:
            assert isinstance(reference, str)
            occurrence = _mapping(h.database.records[reference].value)
            assert occurrence["search_run_identifier"] == saved["search_run_identifier"]
            assert occurrence["page_ordinal"] == mapping["page_ordinal"]
    assert await run_listing_identifiers(
        cast(Database, cast(object, h.database)), run.identifier
    ) == (
        "20",
        "100",
        "40",
    )
    # Fresh refreshes recover search intent, not the terminal run's sparse
    # execution frontier; the standard policy/request models still accept it.
    source = h.progress().search
    refresh = CollectSearchPayload.model_validate_json(
        encode_json(
            {
                "request": saved["request"],
                "traversal": traversal["policy"],
                "traversal_strategy": saved["traversal_strategy"],
                "routing": list(source.routing),
            }
        )
    )
    assert refresh.request == source.request
    assert refresh.traversal == source.traversal
    assert h.progress().traversal.partitions_processed == 0


@pytest.mark.parametrize(
    "policy",
    (
        SearchTraversalPolicy(maximum_results=2),
        SearchTraversalPolicy(maximum_transferred_bytes=150),
        SearchTraversalPolicy(maximum_decoded_body_bytes=300),
    ),
)
async def test_salvaged_siblings_still_obey_global_budgets(
    tmp_path: Path, policy: SearchTraversalPolicy
) -> None:
    h = await _harness(tmp_path, policy=policy)
    for ordinal in (2, 3, 4):
        h.page(ordinal)
    failed = h.progress().lane_identifiers[0]
    h.database.rows[failed].update(state="terminal_failure", error={"kind": "exhausted"})
    _ = await h.run()
    for identifier in h.progress().lane_identifiers:
        h.database.rows[identifier]["state"] = "completed"
    result = await h.run()
    assert isinstance(result, CompletedWork)
    assert _mapping(_mapping(result.result)["search_coverage"])["accepted_partition_ordinals"] == [
        2,
        3,
    ]
    assert "source-4-0" in h.database.records


async def test_failed_lane_without_usable_pages_remains_terminal(tmp_path: Path) -> None:
    h = await _harness(tmp_path)
    failed = h.progress().lane_identifiers[0]
    h.database.rows[failed].update(state="terminal_failure", error={"kind": "exhausted"})
    _ = await h.run()
    for identifier in h.progress().lane_identifiers:
        h.database.rows[identifier]["state"] = "completed"
    result = await h.run()
    assert isinstance(result, TerminalFailureWork)
    assert _mapping(result.error)["kind"] == "parallel_search_lane_failed"
    assert not any(r.kind == ("carl", "facebook", "search_run") for r in result.records)


async def test_time_budget_counts_parent_wall_time_and_stops_waiting_lanes(tmp_path: Path) -> None:
    h = await _harness(tmp_path, policy=SearchTraversalPolicy(maximum_elapsed_duration_ns=100))
    h.now += 100
    _ = await h.run()
    assert h.progress().stopped
    assert h.progress().traversal.elapsed_duration_ns == 100
    assert h.progress().traversal.partitions_processed == 0


async def test_time_bound_sets_dependency_deadline_without_timing_cleanup(tmp_path: Path) -> None:
    h = await _harness(tmp_path, policy=SearchTraversalPolicy(maximum_elapsed_duration_ns=100))
    waiting = await h.run()
    assert isinstance(waiting, WaitWork) and waiting.progress_wait is not None
    assert waiting.continuation.dependency_wait_deadline_utc_ns == h.now + 100
    h.now += 100
    stopped = await h.run()
    assert isinstance(stopped, WaitWork)
    assert stopped.continuation.dependency_wait_deadline_utc_ns is None
    cleanup = await h.run()
    assert isinstance(cleanup, WaitWork) and cleanup.progress_wait is not None
    assert cleanup.continuation.dependency_wait_deadline_utc_ns is None


async def test_foreign_lane_checkpoint_is_rejected(tmp_path: Path) -> None:
    h = await _harness(tmp_path)
    h.page(1)
    identifier = h.progress().lane_identifiers[0]
    result = _mapping(h.database.rows[identifier]["result"])
    assert isinstance(result["progress_record_identifier"], str)
    record = h.database.records[result["progress_record_identifier"]]
    value = SearchProgress.model_validate_json(encode_json(record.value))
    assert value.lane is not None
    value = value.model_copy(
        update={"lane": value.lane.model_copy(update={"parent_generation": "foreign"})}
    )
    h.database.records[record.identifier] = record.model_copy(
        update={"value": value.model_dump(mode="json")}
    )
    with pytest.raises(ValueError, match="different parent plan"):
        _ = await h.run()


@pytest.mark.parametrize(
    "policy",
    (
        SearchTraversalPolicy(maximum_transferred_bytes=150),
        SearchTraversalPolicy(maximum_decoded_body_bytes=300),
    ),
)
async def test_byte_limits_are_search_wide_instead_of_per_lane(
    tmp_path: Path, policy: SearchTraversalPolicy
) -> None:
    h = await _harness(tmp_path, policy=policy)
    for ordinal in (4, 3, 2, 1):
        h.page(ordinal)
    _ = await h.run()
    assert h.progress().stopped
    assert h.progress().traversal.partitions_processed == 2
    assert h.progress().traversal.transferred_bytes == 200
    assert h.progress().traversal.decoded_body_bytes == 400


async def test_second_wave_retains_original_ordinals_and_cleanup_failure(tmp_path: Path) -> None:
    h = await _harness(tmp_path)
    for ordinal in (4, 3, 2, 1):
        h.page(ordinal)
    _ = await h.run()
    for ordinal in (8, 7, 6, 5):
        h.page(ordinal)
    _ = await h.run()
    progress = h.progress()
    assert progress.stopped
    assert progress.traversal.partitions_processed == 8
    assert progress.traversal.unique_listing_identifiers == tuple(str(i) for i in range(1, 9))
    page = progress.pages[4]
    identifiers = page["listing_occurrence_records"]
    assert isinstance(identifiers, list) and isinstance(identifiers[0], str)
    occurrence = _mapping(h.database.records[identifiers[0]].value)
    assert occurrence["page_ordinal"] == 5
    assert occurrence["price_partition"] == progress.traversal.partitions[4].model_dump(mode="json")
    for identifier in progress.lane_identifiers:
        h.database.rows[identifier]["state"] = "completed"
    first = h.database.rows[progress.lane_identifiers[0]]
    first["result"] = {
        **_mapping(first["result"]),
        "session_cleanup_failure": {"kind": "synthetic_cleanup_failure"},
    }
    done = await h.run()
    assert isinstance(done, CompletedWork)
    cleanup = _mapping(done.result)["session_cleanup_failure"]
    assert isinstance(cleanup, dict)
    run = next(
        record for record in done.records if record.kind == ("carl", "facebook", "search_run")
    )
    assert _mapping(run.value)["session_cleanup_failure"] == cleanup


async def test_stop_cancels_distant_queued_retry_without_waiting_for_its_timer(
    tmp_path: Path,
) -> None:
    h = await _harness(tmp_path, policy=SearchTraversalPolicy(maximum_results=1))
    h.page(1)
    progress = h.progress()
    deferred = progress.lane_identifiers[1]
    h.database.rows[deferred].update(state="pending", eligible_at_utc_ns=h.now + 600_000_000_000)
    _ = await h.run()
    assert h.progress().stopped
    waiting = await h.run()
    assert isinstance(waiting, WaitWork) and waiting.progress_wait is not None
    assert h.database.cancellations == [deferred]
    assert deferred not in waiting.progress_wait.watch.work_identifiers
    for identifier in progress.lane_identifiers:
        if identifier != deferred:
            h.database.rows[identifier]["state"] = "completed"
    done = await h.run()
    assert isinstance(done, CompletedWork)
