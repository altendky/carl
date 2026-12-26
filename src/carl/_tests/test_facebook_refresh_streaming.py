"""Refresh details start from durable search prefixes without finalizing comparisons early."""

# Reuse offline storage fixtures, and inspect private orchestration integration points.
# pyright: reportPrivateUsage=false

from pathlib import Path
from time import time_ns
from typing import cast
from uuid import uuid4

import pytest

from carl import facebook_refresh_workers as workers
from carl._tests.test_pipeline_search_occurrences import _attempt, _publish
from carl.core.facebook import FacebookItemResponseKind
from carl.core.facebook_refresh import REFRESH_SEARCH_WORK_KIND, RefreshSearchPayload
from carl.core.facebook_work import SuccessfulItemPageResult
from carl.core.models import JsonValue, NamedOutput, RecordDraft
from carl.core.worker import AttemptContext, RetryWork
from carl.io.sqlite import Database

pytestmark = pytest.mark.anyio
_ITEM_REQUESTER = ("carl", "facebook", "search_refresh", "item")


def _payload(maximum_items: int | None = None) -> RefreshSearchPayload:
    return RefreshSearchPayload.model_validate(
        {
            "base_search_run_record_identifier": "base",
            "search_work_identifier": "search",
            "search": {
                "request": {
                    "query": "griddle",
                    "location": {"kind": "facebook_location", "identifier": "123"},
                    "radius": {"value": 60, "unit": "miles"},
                    "price": {"currency": "USD", "maximum": "100"},
                },
                "traversal": {"maximum_results": 1000},
                "traversal_strategy": {"kind": "overlapping_price_partitions", "width": "10"},
                "routing": ("decodo", "personal", "datacenter"),
            },
            "maximum_items": maximum_items,
            "item_routing": ("decodo", "personal", "datacenter"),
            "image_routing": ("decodo", "personal", "datacenter"),
        }
    )


def _record(payload: RefreshSearchPayload, identifier: str, ids: list[str]) -> RecordDraft:
    return RecordDraft(
        identifier=identifier,
        kind=("carl", "facebook", "search_run"),
        schema_version=1,
        value={
            "request": payload.search.request.model_dump(mode="json"),
            "traversal": {"unique_listing_identifiers": ids},
        },
    )


async def _progress(
    database: Database,
    search: AttemptContext,
    ids: list[str],
    *,
    kind: tuple[str, ...] = ("carl", "facebook", "search_stage_progress"),
) -> None:
    identifier = str(uuid4())
    await database.publish_leased_operation_checkpoint(
        work_item_identifier=search.work_item_identifier,
        lease_token=search.lease_token,
        worker_identifier=search.worker_identifier,
        utc_now_ns=time_ns,
        operation_id=search.operation_identifier,
        records=(
            RecordDraft(
                identifier=identifier,
                kind=kind,
                schema_version=1,
                value={"traversal": {"unique_listing_identifiers": ids}},
            ),
        ),
        artifacts=(),
        outputs=(NamedOutput(name=("progress", identifier), object_identifier=identifier),),
        checkpoint_result={"state": "collecting", "progress_record_identifier": identifier},
    )


async def _requested(database: Database, listing: str) -> tuple[str, ...]:
    return await database.requested_work_identifiers(
        requester_kind=_ITEM_REQUESTER,
        requester_identifier=workers._stable_identifier("refresh", "item_requester", listing),
    )


@pytest.mark.parametrize("progress_kind", ("search_stage_progress", "parallel_search_progress"))
async def test_pending_search_prefetches_bounded_prefix_and_recovers_before_checkpoint(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, progress_kind: str
) -> None:
    payload = _payload(maximum_items=2)
    monkeypatch.setattr(workers, "brave_navigation_headers", lambda: ())
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        await _publish(database, (_record(payload, "base", ["9"]),))
        parent = await _attempt(database, "refresh", "facebook", work_kind=REFRESH_SEARCH_WORK_KIND)
        search = await _attempt(database, "search", "facebook")
        await _progress(
            database, search, ["2", "2", "3", "4"], kind=("carl", "facebook", progress_kind)
        )
        dependencies = workers.RefreshWorkerDependencies(database, lambda: str(uuid4()))
        first = await workers._search_phase(payload, parent, dependencies)
        assert isinstance(first, RetryWork)
        assert first.result["stage"] == "collecting_search"
        assert first.result["streamed_item_listing_identifiers"] == ["2", "3"]
        assert "absent_from_refresh_listing_identifiers" not in first.result
        assert first.progress_watch is not None
        assert first.progress_watch.work_identifiers == ("search",)
        assert first.progress_watch.consumer_requester_kinds == (_ITEM_REQUESTER,)
        child_ids = (await _requested(database, "2"), await _requested(database, "3"))
        assert all(len(ids) == 1 for ids in child_ids)
        assert await _requested(database, "4") == await _requested(database, "9") == ()
        assert (await database.work("search"))["state"] == "leased"

        # The enqueue can commit before the refresh coordinator checkpoints its cursor.
        restarted = await workers._search_phase(payload, parent, dependencies)
        assert isinstance(restarted, RetryWork)
        assert (await _requested(database, "2"), await _requested(database, "3")) == child_ids
        for listing in ("2", "3"):
            edges = await database.requested_work_edges(
                requester_kind=_ITEM_REQUESTER,
                requester_identifier=workers._stable_identifier(
                    "refresh", "item_requester", listing
                ),
            )
            assert len(edges) == 1

        await database.complete_leased_operation(
            work_item_identifier="search",
            lease_token=search.lease_token,
            worker_identifier=search.worker_identifier,
            utc_now_ns=time_ns,
            event_identifier=str(uuid4()),
            operation_id=search.operation_identifier,
            records=(_record(payload, "fresh", ["2", "3", "4"]),),
            artifacts=(),
            outputs=(NamedOutput(name=("run",), object_identifier="fresh"),),
            result={"search_run_record_identifier": "fresh"},
            ended_at_utc="2026-11-06T20:00:00+00:00",
            duration_ns=1,
        )
        completed = await workers._search_phase(
            payload, parent, dependencies, checkpoint=first.result
        )
        assert isinstance(completed, RetryWork)
        assert completed.result["stage"] == "search_complete"
        final_wait = await workers._item_phase(payload, "fresh", parent, dependencies)
        assert isinstance(final_wait, RetryWork)
        assert set(cast(list[str], final_wait.result["item_collection_work_identifiers"])) == {
            *child_ids[0],
            *child_ids[1],
        }

        async def finished(
            _database: Database, ids: tuple[str, ...]
        ) -> tuple[dict[str, JsonValue], ...]:
            return tuple(
                {"identifier": identifier, "state": "completed", "result": {}} for identifier in ids
            )

        monkeypatch.setattr(workers, "_works", finished)
        final = await workers._item_phase(payload, "fresh", parent, dependencies)
        assert isinstance(final, RetryWork)
        assert final.result["stage"] == "items_complete"
        assert final.result["selected_unique_listings"] == 2
        assert final.result["new_listing_identifiers"] == ["2", "3", "4"]
        assert final.result["absent_from_refresh_listing_identifiers"] == ["9"]
        assert await _requested(database, "9") == ()


async def test_streaming_batches_continue_then_watch_new_search_prefixes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    payload = _payload()
    monkeypatch.setattr(workers, "brave_navigation_headers", lambda: ())
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        await _publish(database, (_record(payload, "base", ["99"]),))
        parent = await _attempt(database, "refresh", "facebook", work_kind=REFRESH_SEARCH_WORK_KIND)
        search = await _attempt(database, "search", "facebook")
        await _progress(database, search, [str(index) for index in range(1, 34)])
        dependencies = workers.RefreshWorkerDependencies(database, lambda: str(uuid4()))
        first = await workers._search_phase(payload, parent, dependencies)
        assert isinstance(first, RetryWork)
        assert len(cast(list[str], first.result["streamed_item_listing_identifiers"])) == 32
        assert first.delay_ns == 0 and first.progress_watch is None
        assert first.reason == {"kind": "continue_refresh"}
        assert await _requested(database, "33") == ()
        second = await workers._search_phase(payload, parent, dependencies, checkpoint=first.result)
        assert isinstance(second, RetryWork)
        assert len(cast(list[str], second.result["streamed_item_listing_identifiers"])) == 33
        assert len(await _requested(database, "33")) == 1
        assert second.progress_watch is not None
        await _progress(database, search, [*(str(index) for index in range(1, 34)), "34"])
        third = await workers._search_phase(payload, parent, dependencies, checkpoint=second.result)
        assert isinstance(third, RetryWork)
        assert len(cast(list[str], third.result["streamed_item_listing_identifiers"])) == 34
        assert len(await _requested(database, "34")) == 1
        assert await _requested(database, "99") == ()


async def test_retry_prefix_streaming_preserves_reuse_and_gallery_request_recovery(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    payload = _payload()
    monkeypatch.setattr(workers, "brave_navigation_headers", lambda: ())

    async def successful(
        _database: Database, ids: tuple[str, ...]
    ) -> tuple[SuccessfulItemPageResult, ...]:
        return tuple(
            SuccessfulItemPageResult(
                listing_id=identifier,
                acquisition_record_identifier=f"acquisition-{identifier}",
                observation_record_identifier=f"observation-{identifier}",
                response_classification=FacebookItemResponseKind.FULL_LISTING,
                acquisition_completion_sequence=1,
                extraction_completion_sequence=1,
            )
            for identifier in ids
        )

    async def expired(
        results: tuple[SuccessfulItemPageResult, ...],
        _dependencies: workers.RefreshWorkerDependencies,
    ) -> frozenset[str]:
        return frozenset(result.listing_id for result in results if result.listing_id == "2")

    monkeypatch.setattr(Database, "successful_facebook_item_page_results", successful)
    monkeypatch.setattr(workers, "_expired_galleries_needing_refresh", expired)
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        parent = await _attempt(database, "refresh", "facebook", work_kind=REFRESH_SEARCH_WORK_KIND)
        dependencies = workers.RefreshWorkerDependencies(database, lambda: str(uuid4()))
        retry_work: dict[str, JsonValue] = {
            "result": {
                "partition_retry_checkpoint": {
                    "traversal_state": {"unique_listing_identifiers": ["1", "2"]}
                }
            }
        }
        first, more = await workers._stream_search_items(
            payload, retry_work, parent, dependencies, checkpoint={}
        )
        assert not more
        assert first["streamed_item_listing_identifiers"] == ["1", "2"]
        assert first["gallery_refresh_listing_identifiers"] == ["2"]
        assert await _requested(database, "1") == ()
        (child,) = await _requested(database, "2")
        recovered, _ = await workers._stream_search_items(
            payload, retry_work, parent, dependencies, checkpoint={}
        )
        assert recovered["gallery_refresh_listing_identifiers"] == ["2"]
        assert await _requested(database, "2") == (child,)
        edges = await database.requested_work_edges(
            requester_kind=_ITEM_REQUESTER,
            requester_identifier=workers._stable_identifier("refresh", "item_requester", "2"),
        )
        assert len(edges) == 1
        assert cast(dict[str, JsonValue], edges[0]["context"])["reason"] == "expired_gallery"


@pytest.mark.parametrize("changed_scope", (False, True))
async def test_only_final_search_adds_baseline_items_and_establishes_absence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, changed_scope: bool
) -> None:
    payload = _payload()
    base_payload = payload.model_copy(
        update={
            "search": payload.search.model_copy(
                update={
                    "request": payload.search.request.model_copy(
                        update={"query": "telescope" if changed_scope else "griddle"}
                    )
                }
            )
        }
    )
    monkeypatch.setattr(workers, "brave_navigation_headers", lambda: ())

    async def finished(
        _database: Database, ids: tuple[str, ...]
    ) -> tuple[dict[str, JsonValue], ...]:
        return tuple(
            {"identifier": identifier, "state": "completed", "result": {}} for identifier in ids
        )

    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        await _publish(
            database, (_record(base_payload, "base", ["9"]), _record(payload, "fresh", ["2", "3"]))
        )
        parent = await _attempt(database, "refresh", "facebook", work_kind=REFRESH_SEARCH_WORK_KIND)
        dependencies = workers.RefreshWorkerDependencies(database, lambda: str(uuid4()))
        streamed, _ = await workers._stream_search_items(
            payload,
            {
                "result": {
                    "partition_retry_checkpoint": {
                        "traversal_state": {"unique_listing_identifiers": ["2"]}
                    }
                }
            },
            parent,
            dependencies,
            checkpoint={},
        )
        assert len(await _requested(database, "2")) == 1
        assert await _requested(database, "3") == await _requested(database, "9") == ()
        monkeypatch.setattr(workers, "_works", finished)
        final = await workers._item_phase(
            payload, "fresh", parent, dependencies, checkpoint=streamed
        )
        assert isinstance(final, RetryWork)
        assert final.result["selected_unique_listings"] == (2 if changed_scope else 3)
        assert final.result["new_listing_identifiers"] == ["2", "3"]
        assert final.result["absent_from_refresh_listing_identifiers"] == (
            [] if changed_scope else ["9"]
        )
        assert final.result["search_scope_comparison_valid"] is not changed_scope
        assert len(await _requested(database, "3")) == 1
        assert len(await _requested(database, "9")) == (0 if changed_scope else 1)
