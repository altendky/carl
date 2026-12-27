"""Durable orchestration for refreshing search, item, and image evidence."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from itertools import islice
from time import perf_counter_ns, time_ns
from typing import cast
from uuid import NAMESPACE_URL, uuid5

import anyio

from carl.coordinator_progress import consumer_progress_watch
from carl.core.components import Component, ComponentId, Registry
from carl.core.composed_projection import (
    SearchComparisonCoverage,
    classify_search_comparison_coverage,
)
from carl.core.facebook import FacebookItemResponseKind
from carl.core.facebook_images import (
    CollectImagePayload,
    GalleryImageReference,
    ImageReuseMatchKind,
    SavedImageCandidate,
    collect_image_work,
    facebook_image_url_expiry_utc_ns,
    gallery_references,
    image_reuse_record,
    plan_image_followups,
)
from carl.core.facebook_refresh import (
    LEGACY_REFRESH_SEARCH_PAYLOAD_SCHEMA_VERSION,
    REFRESH_SEARCH_PAYLOAD_SCHEMA_VERSION,
    REFRESH_SEARCH_WORK_KIND,
    RefreshSearchPayload,
)
from carl.core.facebook_search import SearchStoppingReason
from carl.core.facebook_search_support import (
    UnsupportedFacebookSearchMode,
    require_supported_facebook_search_acquisition,
)
from carl.core.facebook_work import (
    CollectItemPayload,
    ItemPageFollowupDecision,
    SearchRunListingCandidates,
    SuccessfulItemPageResult,
    collect_item_work,
    collect_search_work,
    plan_item_page_followups,
    retryable_search_failure,
)
from carl.core.http import RequestPlan
from carl.core.json import encode_json
from carl.core.models import (
    CodeProvenance,
    Header,
    JsonValue,
    NamedInput,
    NamedOutput,
    RecordDraft,
)
from carl.core.refresh_recovery import classify_refresh_completion, refresh_failure_summary
from carl.core.search_scope import search_scope_changed
from carl.core.work import WorkCapability, WorkRequester, WorkState
from carl.core.work_progress import WorkProgressWatch
from carl.core.worker import (
    AttemptContext,
    CompletedWork,
    RetryWork,
    TerminalFailureWork,
    WorkOutcome,
)
from carl.facebook_image_workers import (
    EXTRACT_FACEBOOK_GALLERY_REFERENCES,
    REUSE_FACEBOOK_GALLERY_IMAGE,
    build_image_component_registry,
    publish_shared_image_reuses,
    validate_saved_image_results,
)
from carl.io.browser_identity import brave_navigation_headers
from carl.io.provenance import process_invocation
from carl.io.sqlite import Database
from carl.io.worker import TypedWorkHandler, WorkHandlerRegistry
from carl.refresh_route_workers import queue_workspace_refresh_routes

REFRESH_FACEBOOK_SEARCH = ComponentId(("carl", "facebook", "refresh", "search"))
_CHILD_WAIT_DELAY_NS = 5_000_000_000
_IMAGE_INTAKE_BATCH_SIZE = 32


def _component_anchor() -> None:
    """Identity anchor for the refresh coordinator."""


def build_refresh_component_registry() -> Registry:
    return Registry((Component(REFRESH_FACEBOOK_SEARCH, 4, _component_anchor),))


def _stable_identifier(*parts: str) -> str:
    return str(uuid5(NAMESPACE_URL, "\x1f".join(parts)))


def _utc_text(utc_ns: int) -> str:
    return datetime.fromtimestamp(utc_ns / 1_000_000_000, tz=UTC).isoformat()


def _saved_image_candidates(
    results: tuple[tuple[str, dict[str, JsonValue]], ...],
) -> tuple[SavedImageCandidate, ...]:
    return tuple(
        SavedImageCandidate.model_validate(
            {
                "image_result_record_identifier": identifier,
                "source_photo_id": value.get("source_photo_id"),
                "original_url": value.get("original_url"),
                "width": value.get("width"),
                "height": value.get("height"),
            }
        )
        for identifier, value in results
    )


@dataclass(frozen=True, slots=True)
class RefreshWorkerDependencies:
    database: Database
    new_identifier: Callable[[], str]
    utc_now_ns: Callable[[], int] = time_ns
    monotonic_ns: Callable[[], int] = perf_counter_ns
    code_provenance: Callable[[], Awaitable[CodeProvenance]] | None = None

    async def provenance(self) -> CodeProvenance:
        if self.code_provenance is None:
            raise RuntimeError("Refresh worker requires a code-provenance provider")
        return await self.code_provenance()


async def _work_or_none(database: Database, identifier: str) -> dict[str, JsonValue] | None:
    try:
        return await database.work(identifier)
    except KeyError:
        return None


async def _works(
    database: Database, identifiers: tuple[str, ...]
) -> tuple[dict[str, JsonValue], ...]:
    works: list[dict[str, JsonValue]] = []
    for offset in range(0, len(identifiers), 1000):
        works.extend(await database.work_progress(identifiers[offset : offset + 1000]))
    return tuple(works)


async def _records(
    database: Database, identifiers: tuple[str, ...]
) -> tuple[tuple[str, tuple[str, ...], int, JsonValue], ...]:
    records: list[tuple[str, tuple[str, ...], int, JsonValue]] = []
    for offset in range(0, len(identifiers), 1000):
        records.extend(await database.records_by_identifiers(identifiers[offset : offset + 1000]))
    return tuple(records)


def _unfinished(works: tuple[dict[str, JsonValue], ...]) -> bool:
    return any(
        work.get("state") in {WorkState.PENDING.value, WorkState.LEASED.value} for work in works
    )


def _search_child_delay_ns(work: dict[str, JsonValue], now_utc_ns: int) -> int:
    """Wait out a deferred search retry before polling its collection again."""

    eligible_at = work.get("eligible_at_utc_ns")
    if (
        work.get("state") == WorkState.PENDING.value
        and isinstance(eligible_at, int)
        and eligible_at > now_utc_ns
    ):
        return eligible_at - now_utc_ns
    return _CHILD_WAIT_DELAY_NS


def _search_listing_identifiers(value: JsonValue) -> tuple[str, ...]:
    if not isinstance(value, dict):
        raise ValueError("Search run is malformed")
    traversal = value.get("traversal")
    identifiers = (
        traversal.get("unique_listing_identifiers") if isinstance(traversal, dict) else None
    )
    if not isinstance(identifiers, list) or not all(
        isinstance(identifier, str) and identifier.isdecimal() for identifier in identifiers
    ):
        raise ValueError("Search run has no valid listing identifiers")
    return tuple(identifiers)


async def _activate_page_policy(
    dependencies: RefreshWorkerDependencies,
    routing: tuple[str, ...],
    operation_identifier: str,
) -> None:
    """Compatibility hook; worker startup retires the old pacing definitions."""
    return None


async def _search_phase(
    payload: RefreshSearchPayload,
    context: AttemptContext,
    dependencies: RefreshWorkerDependencies,
    *,
    checkpoint: dict[str, JsonValue] | None = None,
) -> WorkOutcome:
    checkpoint = checkpoint or {}
    database = dependencies.database
    requester_kind = ("carl", "facebook", "search_refresh", "search")
    requested = await database.requested_work_identifiers(
        requester_kind=requester_kind,
        requester_identifier=context.work_item_identifier,
    )
    if len(requested) > 1:
        raise RuntimeError("Search refresh has more than one requested search work item")
    search_work_identifier = requested[0] if requested else payload.search_work_identifier
    work = await _work_or_none(database, search_work_identifier)
    if work is None or work.get("state") != WorkState.COMPLETED.value:
        try:
            require_supported_facebook_search_acquisition(
                payload.search.request, payload.search.traversal_strategy
            )
        except UnsupportedFacebookSearchMode as error:
            return TerminalFailureWork(
                error={"kind": "unsupported_facebook_search_mode", "message": str(error)},
                result={"stage": "search_unsupported"},
            )
    await _activate_page_policy(dependencies, payload.search.routing, context.operation_identifier)
    if work is None:
        enqueued = await database.enqueue_work(
            collect_search_work(
                identifier=search_work_identifier,
                payload=payload.search,
                not_before_utc_ns=0,
            ),
            WorkRequester(
                parent_work_identifier=context.work_item_identifier,
                request_identifier=dependencies.new_identifier(),
                kind=requester_kind,
                identifier=context.work_item_identifier,
                context={"stage": "search"},
            ),
            event_identifier=dependencies.new_identifier(),
            enqueued_at_utc_ns=dependencies.utc_now_ns(),
        )
        search_work_identifier = enqueued.work_item_identifier
    result = await database.work(search_work_identifier)
    if result.get("state") in {WorkState.PENDING.value, WorkState.LEASED.value}:
        streamed, more = await _stream_search_items(
            payload, result, context, dependencies, checkpoint=checkpoint
        )
        return RetryWork(
            inputs=(
                NamedInput(
                    name=("base_search_run",),
                    object_identifier=payload.base_search_run_record_identifier,
                ),
            ),
            delay_ns=0 if more else _search_child_delay_ns(result, dependencies.utc_now_ns()),
            progress_watch=None
            if more
            else WorkProgressWatch(
                work_identifiers=(search_work_identifier,),
                consumer_requester_kinds=(("carl", "facebook", "search_refresh", "item"),),
            ),
            reason={"kind": "continue_refresh" if more else "waiting_for_search_collection"},
            result={
                **streamed,
                "stage": "collecting_search",
                "search_work_identifier": search_work_identifier,
            },
        )
    if result.get("state") != WorkState.COMPLETED.value:
        error = result.get("error")
        attempt = result.get("attempt")
        operations = result.get("operations")
        latest_operation = operations[-1] if isinstance(operations, list) and operations else None
        checkpoint_operation_identifier = (
            latest_operation.get("operation_identifier")
            if isinstance(latest_operation, dict)
            else None
        )
        if (
            isinstance(attempt, int)
            and retryable_search_failure(error, attempt=attempt)
            and isinstance(checkpoint_operation_identifier, str)
        ):
            await database.retry_terminal_work_from_operation(
                work_item_identifier=search_work_identifier,
                checkpoint_operation_identifier=checkpoint_operation_identifier,
                retried_at_utc_ns=dependencies.utc_now_ns(),
                event_identifier=dependencies.new_identifier(),
                reason={
                    "kind": "search_refresh_resumed_transient_search_failure",
                    "refresh_work_identifier": context.work_item_identifier,
                },
            )
            return RetryWork(
                inputs=(
                    NamedInput(
                        name=("base_search_run",),
                        object_identifier=payload.base_search_run_record_identifier,
                    ),
                ),
                delay_ns=_CHILD_WAIT_DELAY_NS,
                progress_watch=WorkProgressWatch(work_identifiers=(search_work_identifier,)),
                reason={"kind": "resumed_search_collection_after_transient_failure"},
                result={
                    "stage": "collecting_search",
                    "search_work_identifier": search_work_identifier,
                },
            )
        return TerminalFailureWork(
            inputs=(
                NamedInput(
                    name=("base_search_run",),
                    object_identifier=payload.base_search_run_record_identifier,
                ),
            ),
            error={"kind": "refresh_search_collection_failed"},
            result={
                "stage": "search_failed",
                "search_work_identifier": search_work_identifier,
                "search_work": result,
            },
        )
    work_result = result.get("result")
    refreshed = (
        work_result.get("search_run_record_identifier") if isinstance(work_result, dict) else None
    )
    if not isinstance(refreshed, str):
        return TerminalFailureWork(
            error={"kind": "refresh_search_result_missing"},
            result={"stage": "search_failed", "search_work_identifier": result["identifier"]},
        )
    return RetryWork(
        inputs=(
            NamedInput(
                name=("base_search_run",),
                object_identifier=payload.base_search_run_record_identifier,
            ),
            NamedInput(name=("refreshed_search_run",), object_identifier=refreshed),
        ),
        delay_ns=0,
        reason={"kind": "continue_refresh", "next_stage": "items"},
        result={
            "gallery_refresh_listing_identifiers": checkpoint.get(
                "gallery_refresh_listing_identifiers", []
            ),
            "stage": "search_complete",
            "search_work_identifier": search_work_identifier,
            "refreshed_search_run_record_identifier": refreshed,
        },
    )


async def _stream_search_items(
    payload: RefreshSearchPayload,
    search_work: dict[str, JsonValue],
    context: AttemptContext,
    dependencies: RefreshWorkerDependencies,
    *,
    checkpoint: dict[str, JsonValue],
) -> tuple[dict[str, JsonValue], bool]:
    """Prefetch the final-order prefix, without treating an unfinished search as complete."""
    result = search_work.get("result")
    if not isinstance(result, dict):
        return checkpoint, False
    progress_identifier = result.get("progress_record_identifier")
    if isinstance(progress_identifier, str):
        kind, schema, progress = await dependencies.database.get_record(progress_identifier)
        if (
            kind
            not in {
                ("carl", "facebook", "search_stage_progress"),
                ("carl", "facebook", "parallel_search_progress"),
            }
            or schema != 1
        ):
            raise ValueError("Search refresh has an invalid search progress record")
        listing_ids = _search_listing_identifiers(progress)
    else:
        retry = result.get("partition_retry_checkpoint")
        traversal = retry.get("traversal_state") if isinstance(retry, dict) else None
        if not isinstance(traversal, dict):
            return checkpoint, False
        listing_ids = _search_listing_identifiers({"traversal": traversal})
    # Never spend the item budget on the old baseline while new results can still arrive.
    selected = tuple(dict.fromkeys(listing_ids))[: payload.maximum_items]
    previous = checkpoint.get("streamed_item_listing_identifiers", [])
    if not isinstance(previous, list) or not all(isinstance(value, str) for value in previous):
        raise ValueError("Search refresh has invalid streamed item identifiers")
    seen = set(previous)
    remaining = tuple(identifier for identifier in selected if identifier not in seen)
    batch = remaining[:32]
    if not batch:
        return checkpoint, False
    successful = await dependencies.database.successful_facebook_item_page_results(batch)
    latest: dict[str, SuccessfulItemPageResult] = {}
    for saved in successful:
        current = latest.get(saved.listing_id)
        if current is None or (
            saved.acquisition_completion_sequence,
            saved.extraction_completion_sequence,
        ) > (current.acquisition_completion_sequence, current.extraction_completion_sequence):
            latest[saved.listing_id] = saved
    requested = await _request_item_collections(
        payload,
        tuple(
            ItemPageFollowupDecision(
                listing_id=identifier,
                search_run_record_identifiers=(),
                latest_successful_result=latest.get(identifier),
            )
            for identifier in batch
        ),
        context,
        dependencies,
        refreshed_identifier=None,
        checkpoint=checkpoint,
        present_listings=frozenset(batch),
    )
    return {
        **checkpoint,
        "streamed_item_listing_identifiers": [*previous, *batch],
        "gallery_refresh_listing_identifiers": sorted(requested.gallery_refresh_listings),
    }, len(remaining) > len(batch)


@dataclass(frozen=True, slots=True)
class _ItemCollections:
    identifiers: list[str]
    listings: dict[str, str]
    reused_results: list[SuccessfulItemPageResult]
    gallery_refresh_listings: set[str]
    absence_check_listings: set[str] = field(default_factory=set)
    reappearance_check_listings: set[str] = field(default_factory=set)


async def _request_item_collections(
    payload: RefreshSearchPayload,
    decisions: tuple[ItemPageFollowupDecision, ...],
    context: AttemptContext,
    dependencies: RefreshWorkerDependencies,
    *,
    refreshed_identifier: str | None,
    checkpoint: dict[str, JsonValue],
    absent_listings: frozenset[str] = frozenset(),
    present_listings: frozenset[str] = frozenset(),
) -> _ItemCollections:
    """Use the same durable requester for streamed and finalized search listings."""
    database = dependencies.database
    collection_identifiers: list[str] = []
    collection_listings: dict[str, str] = {}
    reused_results: list[SuccessfulItemPageResult] = []
    gallery_refresh_listings = set(checkpoint.get("gallery_refresh_listing_identifiers", []))
    absence_check_listings: set[str] = set()
    reappearance_check_listings: set[str] = set()
    has_image_budget = payload.maximum_images is None or payload.maximum_images > int(
        checkpoint.get("prior_image_collection_count", 0)
    )
    requested_by_listing: dict[str, tuple[str, ...]] = {}
    for decision in decisions:
        requested = await database.requested_work_identifiers(
            requester_kind=("carl", "facebook", "search_refresh", "item"),
            requester_identifier=_stable_identifier(
                context.work_item_identifier, "item_requester", decision.listing_id
            ),
        )
        if len(requested) > 1:
            raise RuntimeError("Search refresh requested an item page more than once")
        requested_by_listing[decision.listing_id] = requested
    expired_galleries: frozenset[str] = (
        await _expired_galleries_needing_refresh(
            tuple(
                decision.latest_successful_result
                for decision in decisions
                if decision.latest_successful_result is not None
                and not requested_by_listing[decision.listing_id]
            ),
            dependencies,
        )
        if has_image_budget
        else frozenset()
    )
    headers: tuple[Header, ...] | None = None
    for decision in decisions:
        listing_identifier = decision.listing_id
        requester_identifier = _stable_identifier(
            context.work_item_identifier, "item_requester", listing_identifier
        )
        requested = requested_by_listing[listing_identifier]
        if requested:
            collection_identifiers.append(requested[0])
            collection_listings[requested[0]] = listing_identifier
            # A crash can happen after enqueue but before the coordinator
            # checkpoint records why this page was renewed.
            edges = await database.requested_work_edges(
                requester_kind=("carl", "facebook", "search_refresh", "item"),
                requester_identifier=requester_identifier,
            )
            reasons = {
                edge["context"].get("reason")
                for edge in edges
                if isinstance(edge.get("context"), dict)
            }
            if "expired_gallery" in reasons:
                gallery_refresh_listings.add(listing_identifier)
            if "absent_from_refresh" in reasons:
                absence_check_listings.add(listing_identifier)
            if "reappeared_in_search" in reasons:
                reappearance_check_listings.add(listing_identifier)
            continue
        refresh_gallery = False
        check_absence = False
        check_reappearance = False
        if decision.latest_successful_result is not None:
            unavailable = (
                decision.latest_successful_result.response_classification
                is FacebookItemResponseKind.LISTING_UNAVAILABLE
            )
            # A retained page cannot show that a listing missing from the new
            # search is gone; read it again unless it already reads unavailable.
            check_absence = listing_identifier in absent_listings and not unavailable
            # Nor can a retained unavailable page outweigh the listing showing
            # up in search again, as a relisted or mistaken listing does.
            # Possible refinement: skip this reread when the new search card
            # itself reports the listing sold (is_sold), since that card is
            # already fresh evidence of the status.
            check_reappearance = listing_identifier in present_listings and unavailable
            refresh_gallery = (
                not check_absence
                and not check_reappearance
                and listing_identifier in expired_galleries
            )
            if not refresh_gallery and not check_absence and not check_reappearance:
                reused_results.append(decision.latest_successful_result)
                continue
            if refresh_gallery:
                gallery_refresh_listings.add(listing_identifier)
            elif check_absence:
                absence_check_listings.add(listing_identifier)
            else:
                reappearance_check_listings.add(listing_identifier)
        if headers is None:
            await _activate_page_policy(
                dependencies, payload.item_routing, context.operation_identifier
            )
            headers = await anyio.to_thread.run_sync(
                brave_navigation_headers, abandon_on_cancel=True
            )
        requested_identifier = _stable_identifier(
            context.work_item_identifier, "item", listing_identifier
        )
        existing = await _work_or_none(database, requested_identifier)
        requester = WorkRequester(
            parent_work_identifier=context.work_item_identifier,
            request_identifier=dependencies.new_identifier(),
            kind=("carl", "facebook", "search_refresh", "item"),
            identifier=requester_identifier,
            context={
                "stage": "item",
                "listing_identifier": listing_identifier,
                "search_refresh_work_identifier": context.work_item_identifier,
                "base_search_run_record_identifier": payload.base_search_run_record_identifier,
                **(
                    {"refreshed_search_run_record_identifier": refreshed_identifier}
                    if refreshed_identifier is not None
                    else {"search_work_identifier": payload.search_work_identifier}
                ),
                "reason": (
                    "expired_gallery"
                    if refresh_gallery
                    else "absent_from_refresh"
                    if check_absence
                    else "reappeared_in_search"
                    if check_reappearance
                    else "missing_item_page"
                ),
            },
        )
        if existing is None:
            definition = collect_item_work(
                identifier=requested_identifier,
                payload=CollectItemPayload(
                    listing_id=listing_identifier,
                    request_plan=RequestPlan(
                        url=(f"https://www.facebook.com/marketplace/item/{listing_identifier}/"),
                        headers=headers,
                        routing=payload.item_routing,
                    ),
                ),
                not_before_utc_ns=0,
            )
            if refresh_gallery or check_absence or check_reappearance:
                # One stable requester per listing bounds gallery renewal even
                # when the replacement page still has an expired signature.
                enqueued = await database.enqueue_work(
                    definition,
                    requester,
                    event_identifier=dependencies.new_identifier(),
                    enqueued_at_utc_ns=dependencies.utc_now_ns(),
                )
                late_reuse = None
            else:
                (
                    enqueued,
                    late_reuse,
                ) = await database.enqueue_work_unless_facebook_item_page_is_usable(
                    definition,
                    requester,
                    listing_identifier=listing_identifier,
                    event_identifier=dependencies.new_identifier(),
                    enqueued_at_utc_ns=dependencies.utc_now_ns(),
                )
            if late_reuse is not None:
                reused_results.append(late_reuse)
                continue
            if enqueued is None:
                raise AssertionError("Item-page enqueue returned no work or reusable result")
            requested_identifier = enqueued.work_item_identifier
        else:
            await database.attach_work_request(
                requested_identifier,
                requester,
                event_identifier=dependencies.new_identifier(),
                requested_at_utc_ns=dependencies.utc_now_ns(),
            )
        collection_identifiers.append(requested_identifier)
        collection_listings[requested_identifier] = listing_identifier
    return _ItemCollections(
        collection_identifiers,
        collection_listings,
        reused_results,
        gallery_refresh_listings,
        absence_check_listings,
        reappearance_check_listings,
    )


async def _item_phase(
    payload: RefreshSearchPayload,
    refreshed_identifier: str,
    context: AttemptContext,
    dependencies: RefreshWorkerDependencies,
    *,
    checkpoint: dict[str, JsonValue] | None = None,
) -> WorkOutcome:
    checkpoint = checkpoint or {}
    database = dependencies.database
    _, _, base = await database.get_record(payload.base_search_run_record_identifier)
    _, _, refreshed = await database.get_record(refreshed_identifier)
    base_ids = _search_listing_identifiers(base)
    refreshed_ids = _search_listing_identifiers(refreshed)
    scope_changed = search_scope_changed(
        "facebook",
        base.get("request") if isinstance(base, dict) else None,
        payload.search.request.model_dump(mode="json"),
    )
    partial_search = isinstance(refreshed, dict) and refreshed.get("partial_failure") is not None
    comparison_base_ids = () if scope_changed else base_ids
    absent_ids = tuple(
        identifier
        for identifier in comparison_base_ids
        if not partial_search and identifier not in set(refreshed_ids)
    )
    # A search cut short (rate limited, lost cursor) never reached many base
    # listings, so their absence is no reason to read them again.  Saturated
    # price partitions only bound coverage; their absences are still checked.
    traversal = refreshed.get("traversal") if isinstance(refreshed, dict) else None
    stopping_reason = traversal.get("stopping_reason") if isinstance(traversal, dict) else None
    reread_absent = classify_search_comparison_coverage(
        SearchStoppingReason(stopping_reason)
        if stopping_reason in {reason.value for reason in SearchStoppingReason}
        else None,
        partial_failure=partial_search,
    ) in {SearchComparisonCoverage.COMPLETE, SearchComparisonCoverage.BOUNDED}
    listing_ids = tuple(dict.fromkeys((*refreshed_ids, *comparison_base_ids)))[
        : payload.maximum_items
    ]
    successful_results = await database.successful_facebook_item_page_results(listing_ids)
    followup_plan = plan_item_page_followups(
        (
            SearchRunListingCandidates(
                search_run_record_identifier=refreshed_identifier,
                listing_identifiers=refreshed_ids,
            ),
            SearchRunListingCandidates(
                search_run_record_identifier=payload.base_search_run_record_identifier,
                listing_identifiers=comparison_base_ids,
            ),
        ),
        successful_results,
        maximum_items=payload.maximum_items,
    )
    requested = await _request_item_collections(
        payload,
        followup_plan.decisions,
        context,
        dependencies,
        refreshed_identifier=refreshed_identifier,
        checkpoint=checkpoint,
        absent_listings=frozenset(absent_ids) if reread_absent else frozenset(),
        present_listings=frozenset(refreshed_ids),
    )
    collection_identifiers = requested.identifiers
    collection_listings = requested.listings
    reused_results = requested.reused_results
    gallery_refresh_listings = requested.gallery_refresh_listings
    availability_check_listings = (
        requested.absence_check_listings | requested.reappearance_check_listings
    )
    collections = await _works(database, tuple(collection_identifiers))
    if _unfinished(collections):
        return RetryWork(
            delay_ns=_CHILD_WAIT_DELAY_NS,
            progress_watch=await consumer_progress_watch(
                database,
                parent_work_identifier=context.work_item_identifier,
                requester_kind=("carl", "facebook", "search_refresh", "item"),
                work_identifiers=collection_identifiers,
            ),
            reason={"kind": "waiting_for_item_collections"},
            result={
                "stage": "collecting_items",
                **(
                    {
                        "item_retry_generation_identifier": checkpoint[
                            "item_retry_generation_identifier"
                        ],
                        "prior_image_collection_count": checkpoint.get(
                            "prior_image_collection_count", 0
                        ),
                    }
                    if isinstance(checkpoint.get("item_retry_generation_identifier"), str)
                    else {}
                ),
                "refreshed_search_run_record_identifier": refreshed_identifier,
                "reused_successful_item_pages": len(reused_results),
                "gallery_refresh_listing_identifiers": sorted(gallery_refresh_listings),
                "item_collection_work_identifiers": collection_identifiers,
            },
        )
    extraction_identifiers = tuple(
        extraction_identifier
        for collection in collections
        if isinstance(collection.get("result"), dict)
        and isinstance(
            extraction_identifier := collection["result"].get("extraction_work_identifier"),
            str,
        )
    )
    extractions = await _works(database, extraction_identifiers)
    if _unfinished(extractions):
        return RetryWork(
            delay_ns=_CHILD_WAIT_DELAY_NS,
            progress_watch=WorkProgressWatch(
                work_identifiers=tuple(dict.fromkeys(extraction_identifiers))
            ),
            reason={"kind": "waiting_for_item_extractions"},
            result={
                "stage": "extracting_items",
                **(
                    {
                        "item_retry_generation_identifier": checkpoint[
                            "item_retry_generation_identifier"
                        ],
                        "prior_image_collection_count": checkpoint.get(
                            "prior_image_collection_count", 0
                        ),
                    }
                    if isinstance(checkpoint.get("item_retry_generation_identifier"), str)
                    else {}
                ),
                "refreshed_search_run_record_identifier": refreshed_identifier,
                "reused_successful_item_pages": len(reused_results),
                "gallery_refresh_listing_identifiers": sorted(gallery_refresh_listings),
                "item_collection_work_identifiers": collection_identifiers,
                "item_extraction_work_identifiers": list(extraction_identifiers),
            },
        )
    gallery_collection_ids = {
        identifier
        for identifier, listing_id in collection_listings.items()
        if listing_id in gallery_refresh_listings
    }
    # Like gallery renewals, availability rereads (listings missing from the
    # refresh, or back in it over an unavailable page) are optional evidence:
    # their failures do not fail the refresh.
    availability_collection_ids = {
        identifier
        for identifier, listing_id in collection_listings.items()
        if listing_id in availability_check_listings
    }
    availability_extraction_ids = {
        collection["result"]["extraction_work_identifier"]
        for collection in collections
        if collection.get("identifier") in availability_collection_ids
        and isinstance(collection.get("result"), dict)
        and isinstance(collection["result"].get("extraction_work_identifier"), str)
    }
    gallery_extraction_ids = {
        collection["result"]["extraction_work_identifier"]
        for collection in collections
        if collection.get("identifier") in gallery_collection_ids
        and isinstance(collection.get("result"), dict)
        and isinstance(collection["result"].get("extraction_work_identifier"), str)
    }
    failed = sum(
        work.get("state") != WorkState.COMPLETED.value
        for work in collections
        if work.get("identifier") not in gallery_collection_ids | availability_collection_ids
    )
    failed += sum(
        work.get("state") != WorkState.COMPLETED.value
        for work in extractions
        if work.get("identifier") not in gallery_extraction_ids | availability_extraction_ids
    )
    availability_check_failed = sum(
        work.get("state") != WorkState.COMPLETED.value
        for work in (*collections, *extractions)
        if work.get("identifier") in availability_collection_ids | availability_extraction_ids
    )
    gallery_failed = sum(
        work.get("state") != WorkState.COMPLETED.value
        for work in collections
        if work.get("identifier") in gallery_collection_ids
    ) + sum(
        work.get("state") != WorkState.COMPLETED.value
        for work in extractions
        if work.get("identifier") in gallery_extraction_ids
    )
    return RetryWork(
        inputs=(
            NamedInput(
                name=("base_search_run",),
                object_identifier=payload.base_search_run_record_identifier,
            ),
            NamedInput(name=("refreshed_search_run",), object_identifier=refreshed_identifier),
            *(
                NamedInput(
                    name=("reused_item_page", f"{index:08d}"),
                    object_identifier=result.observation_record_identifier,
                )
                for index, result in enumerate(reused_results)
            ),
        ),
        delay_ns=0,
        reason={"kind": "continue_refresh", "next_stage": "images"},
        result={
            "stage": "items_complete",
            **(
                {
                    "item_retry_generation_identifier": checkpoint[
                        "item_retry_generation_identifier"
                    ],
                    "prior_image_collection_count": checkpoint.get(
                        "prior_image_collection_count", 0
                    ),
                }
                if isinstance(checkpoint.get("item_retry_generation_identifier"), str)
                else {}
            ),
            "refreshed_search_run_record_identifier": refreshed_identifier,
            "base_unique_listings": len(base_ids),
            "refreshed_unique_listings": len(refreshed_ids),
            "selected_unique_listings": len(listing_ids),
            "new_listing_identifiers": [
                identifier for identifier in refreshed_ids if identifier not in set(base_ids)
            ],
            "absent_from_refresh_listing_identifiers": list(absent_ids),
            "absence_check_listing_identifiers": sorted(requested.absence_check_listings),
            "reappearance_check_listing_identifiers": sorted(requested.reappearance_check_listings),
            "availability_check_failures": availability_check_failed,
            "search_scope_comparison_valid": not scope_changed and not partial_search,
            "search_scope_changed": scope_changed,
            "comparison_warnings": [
                *(["search_scope_changed"] if scope_changed else []),
                *(["partial_search_results"] if partial_search else []),
            ],
            **(
                {
                    "search_partial_failure": refreshed.get("partial_failure"),
                    "search_coverage": refreshed.get("search_coverage"),
                }
                if partial_search and isinstance(refreshed, dict)
                else {}
            ),
            "reused_successful_item_pages": len(reused_results),
            "gallery_refresh_listing_identifiers": sorted(gallery_refresh_listings),
            "gallery_refresh_failures": gallery_failed,
            "item_collections": len(collections),
            "item_extractions": len(extractions),
            "item_failures": failed,
        },
    )


async def _expired_galleries_needing_refresh(
    results: tuple[SuccessfulItemPageResult, ...], dependencies: RefreshWorkerDependencies
) -> frozenset[str]:
    """Validate shared saved bytes once for all expired galleries in this phase."""
    if not results:
        return frozenset()
    observations = await _records(
        dependencies.database, tuple(result.observation_record_identifier for result in results)
    )
    now = dependencies.utc_now_ns()
    expired = tuple(
        reference
        for identifier, _, _, observation in observations
        for reference in gallery_references(
            observation_identifier=identifier, observation=observation
        )
        if (expiry := facebook_image_url_expiry_utc_ns(reference.original_url)) is not None
        and expiry <= now
    )
    if not expired:
        return frozenset()
    candidates: dict[str, dict[str, JsonValue]] = {}
    for offset in range(0, len(expired), 1000):
        candidates.update(
            await dependencies.database.saved_facebook_image_candidates_for_references(
                expired[offset : offset + 1000]
            )
        )
    saved = await validate_saved_image_results(
        dependencies.database, tuple(candidates.items()), references=expired
    )
    plan = plan_image_followups(
        expired, _saved_image_candidates(saved), len(expired), observed_at_utc_ns=now
    )
    return frozenset(expired[index].listing_id for index in plan.expired_reference_indices)


def _unavailable_image_plan_reuses(
    checkpoint: dict[str, JsonValue],
    plan_identifier: str,
    reference_identifiers: tuple[str, ...],
    source_identifiers: tuple[str, ...],
) -> TerminalFailureWork:
    return TerminalFailureWork(
        error={
            "kind": "refresh_image_reuse_evidence_unavailable",
            "image_followup_plan_record_identifier": plan_identifier,
            "reference_record_identifiers": list(reference_identifiers),
            "source_image_result_record_identifiers": list(source_identifiers),
        },
        result={
            **checkpoint,
            "stage": "collecting_images",
            "state": "terminal_failure",
            "image_followup_plan_record_identifier": plan_identifier,
        },
    )


async def _image_phase(
    payload: RefreshSearchPayload,
    checkpoint: dict[str, JsonValue],
    context: AttemptContext,
    dependencies: RefreshWorkerDependencies,
) -> WorkOutcome:
    database = dependencies.database
    refreshed_identifier = checkpoint.get("refreshed_search_run_record_identifier")
    if not isinstance(refreshed_identifier, str):
        raise ValueError("Refresh checkpoint has no search-run record identifier")
    generation = checkpoint.get("item_retry_generation_identifier")
    plan_identifier = (
        _stable_identifier(context.work_item_identifier, "image_plan", generation)
        if isinstance(generation, str)
        else _stable_identifier(context.work_item_identifier, "image_plan")
    )
    stored_plan: dict[str, JsonValue] | None = None
    try:
        kind, _, value = await database.get_record(plan_identifier)
    except KeyError:
        pass
    else:
        if kind != ("carl", "facebook", "image_followup_plan") or not isinstance(value, dict):
            raise ValueError("Stored refresh image plan is malformed")
        stored_plan = cast(dict[str, JsonValue], value)
    plan_exists = stored_plan is not None
    stored_reuse_counts: dict[str, int] = {}
    stored_expired_reference_identifiers: set[str] = set()
    exact_reuses = 0
    source_reuse_count = 0
    planned_reuses: list[tuple[str, str, ImageReuseMatchKind]] = []
    if stored_plan is not None:
        raw_references = stored_plan.get("reference_record_identifiers")
        raw_selected = stored_plan.get("selected_reference_record_identifiers")
        if not isinstance(raw_references, list) or not all(
            isinstance(identifier, str) for identifier in raw_references
        ):
            raise ValueError("Stored refresh image plan has no reference set")
        if not isinstance(raw_selected, list) or not all(
            isinstance(identifier, str) for identifier in raw_selected
        ):
            raise ValueError("Stored refresh image plan has no selected references")
        reference_ids = tuple(cast(list[str], raw_references))
        selected_ids = tuple(cast(list[str], raw_selected))
        reference_records = await _records(database, reference_ids)
        references_by_identifier: dict[str, GalleryImageReference] = {}
        for identifier, kind, _, value in reference_records:
            if kind != ("carl", "facebook", "gallery_image_reference") or not isinstance(
                value, dict
            ):
                raise ValueError("Stored refresh image plan references malformed evidence")
            references_by_identifier[identifier] = GalleryImageReference.model_validate_json(
                encode_json({field: value[field] for field in GalleryImageReference.model_fields})
            )
        if any(identifier not in references_by_identifier for identifier in selected_ids):
            raise ValueError(
                "Stored refresh image plan selects references outside its reference set"
            )
        references = [references_by_identifier[identifier] for identifier in reference_ids]
        reference_identifiers = {
            reference: identifier for identifier, reference in references_by_identifier.items()
        }
        stored_groups: dict[tuple[str, ...], list[tuple[str, GalleryImageReference]]] = {}
        for identifier in selected_ids:
            reference = references_by_identifier[identifier]
            stored_groups.setdefault(reference.rendition_identity, []).append(
                (identifier, reference)
            )
        selected = tuple(tuple(entries) for entries in stored_groups.values())
        stored_expired_reference_identifiers = {
            identifier
            for identifier in stored_plan.get("expired_reference_record_identifiers", [])
            if isinstance(identifier, str)
        }
        if not stored_expired_reference_identifiers.issubset(references_by_identifier):
            raise ValueError("Stored refresh image plan has unknown expired references")
        expired_references = [
            references_by_identifier[identifier]
            for identifier in stored_expired_reference_identifiers
        ]
        expired_renditions_skipped = {
            reference.rendition_identity for reference in expired_references
        }
        gallery_stale_listings = {reference.listing_id for reference in expired_references}
        for field in ("already_saved_exact_renditions", "reused_source_photo_images"):
            count = stored_plan.get(field)
            if isinstance(count, int) and not isinstance(count, bool) and count >= 0:
                stored_reuse_counts[field] = count
        resumed_identifiers = [
            identifier
            for identifier in stored_plan.get(
                "resumed_image_extraction_work_identifiers",
                checkpoint.get("resumed_image_extraction_work_identifiers", []),
            )
            if isinstance(identifier, str)
        ]
        resumed_results = await _works(database, tuple(resumed_identifiers))
        if _unfinished(resumed_results):
            return RetryWork(
                delay_ns=_CHILD_WAIT_DELAY_NS,
                progress_watch=WorkProgressWatch(
                    work_identifiers=tuple(dict.fromkeys(resumed_identifiers))
                ),
                reason={"kind": "waiting_for_resumed_image_extractions"},
                result={
                    **checkpoint,
                    "stage": "extracting_resumed_images",
                    "resumed_image_extraction_work_identifiers": resumed_identifiers,
                },
            )
        raw_reuses = stored_plan.get("reuse_decisions")
        if raw_reuses is None:
            # Older plans did not retain reuse decisions. Recover only the
            # selected references through the indexed candidate lookup.
            candidates: dict[str, dict[str, JsonValue]] = {}
            for offset in range(0, len(references), 1000):
                candidates.update(
                    await database.saved_facebook_image_candidates_for_references(
                        tuple(references[offset : offset + 1000]),
                        published_before_record_identifier=plan_identifier,
                    )
                )
            saved = await validate_saved_image_results(
                database, tuple(candidates.items()), references=tuple(references)
            )
            plan = plan_image_followups(
                tuple(references),
                _saved_image_candidates(saved),
                len(references),
                observed_at_utc_ns=dependencies.utc_now_ns(),
            )
            planned_reuses = [
                (
                    reference_identifiers[references[decision.reference_index]],
                    decision.candidate.image_result_record_identifier,
                    decision.match_kind,
                )
                for decision in plan.reuse_decisions
            ]
            # Legacy plans retain counts but not source IDs. A lost cached
            # image must not silently become an omitted, successful reuse.
            selected_id_set = set(selected_ids)
            retained_reuses = sum(
                identifier not in selected_id_set for identifier, _, _ in planned_reuses
            )
            if retained_reuses < sum(stored_reuse_counts.values()):
                return _unavailable_image_plan_reuses(checkpoint, plan_identifier, (), ())
        elif isinstance(raw_reuses, list):
            for raw in cast(list[JsonValue], raw_reuses):
                if not isinstance(raw, dict):
                    raise ValueError("Stored refresh image plan has malformed reuse decisions")
                reuse = cast(dict[str, JsonValue], raw)
                reference_identifier = reuse.get("reference_record_identifier")
                source_identifier = reuse.get("source_image_result_record_identifier")
                if (
                    not isinstance(reference_identifier, str)
                    or reference_identifier not in references_by_identifier
                    or not isinstance(source_identifier, str)
                ):
                    raise ValueError("Stored refresh image plan has malformed reuse evidence")
                planned_reuses.append(
                    (
                        reference_identifier,
                        source_identifier,
                        ImageReuseMatchKind(reuse.get("match_kind")),
                    )
                )
            source_identifiers = tuple(dict.fromkeys(source for _, source, _ in planned_reuses))
            source_results: dict[str, dict[str, JsonValue]] = {}
            for offset in range(0, len(source_identifiers), 1000):
                source_results.update(
                    await database.saved_facebook_image_results_by_identifiers(
                        source_identifiers[offset : offset + 1000]
                    )
                )
            available = {
                identifier
                for identifier, _ in await validate_saved_image_results(
                    database, tuple(source_results.items())
                )
            }
            missing = tuple(
                identifier for identifier in source_identifiers if identifier not in available
            )
            if missing:
                return _unavailable_image_plan_reuses(
                    checkpoint,
                    plan_identifier,
                    tuple(
                        reference
                        for reference, source, _ in planned_reuses
                        if source not in available
                    ),
                    missing,
                )
        else:
            raise ValueError("Stored refresh image plan has malformed reuse decisions")
    else:
        _, _, base = await database.get_record(payload.base_search_run_record_identifier)
        _, _, refreshed = await database.get_record(refreshed_identifier)
        scope_changed = search_scope_changed(
            "facebook",
            base.get("request") if isinstance(base, dict) else None,
            payload.search.request.model_dump(mode="json"),
        )
        listing_ids = tuple(
            dict.fromkeys(
                (
                    *_search_listing_identifiers(refreshed),
                    *(() if scope_changed else _search_listing_identifiers(base)),
                )
            )
        )[: payload.maximum_items]
        successful = await database.successful_facebook_item_page_results(listing_ids)
        latest_by_listing: dict[str, SuccessfulItemPageResult] = {}
        for result in successful:
            latest_by_listing[result.listing_id] = result
        references: list[GalleryImageReference] = []
        observations = await _records(
            database,
            tuple(result.observation_record_identifier for result in latest_by_listing.values()),
        )
        for identifier, _, _, observation in observations:
            references.extend(
                gallery_references(observation_identifier=identifier, observation=observation)
            )
        existing_references = await database.facebook_gallery_reference_identifiers(
            tuple(result.observation_record_identifier for result in latest_by_listing.values())
        )
        reference_identifiers = dict(existing_references)
        new_reference_records: list[RecordDraft] = []
        for reference in references:
            if reference in reference_identifiers:
                continue
            identifier = _stable_identifier(
                context.work_item_identifier,
                "gallery_reference",
                reference.listing_observation_record_identifier,
                str(reference.gallery_order),
                reference.original_url,
            )
            reference_identifiers[reference] = identifier
            new_reference_records.append(
                RecordDraft(
                    identifier=identifier,
                    kind=("carl", "facebook", "gallery_image_reference"),
                    schema_version=1,
                    value={
                        **reference.model_dump(mode="json"),
                        "reference_extractor": {
                            "component_parts": list(EXTRACT_FACEBOOK_GALLERY_REFERENCES.parts),
                            "output_schema_version": 1,
                        },
                        "operation_identifier": context.operation_identifier,
                    },
                )
            )
        configured_maximum_images = payload.maximum_images
        if configured_maximum_images is not None:
            configured_maximum_images = max(
                0,
                configured_maximum_images - int(checkpoint.get("prior_image_collection_count", 0)),
            )
        if configured_maximum_images is None:
            configured_maximum_images = len(
                {reference.rendition_identity for reference in references}
            )
        saved_before_resumption = await database.saved_facebook_image_renditions(
            tuple((reference.photo_id, reference.original_url) for reference in references)
        )
        pending_extractions = await database.pending_facebook_image_extractions()
        resumed_keys: set[tuple[str | None, str]] = set()
        resumed_identifiers: list[str] = []
        for reference in references:
            key = (reference.photo_id, reference.original_url)
            if (
                key in saved_before_resumption
                or key in resumed_keys
                or key not in pending_extractions
                or len(resumed_keys) >= configured_maximum_images
            ):
                continue
            resumed_keys.add(key)
            resumed_identifiers.extend(pending_extractions[key])
        resumed_results = await _works(database, tuple(resumed_identifiers))
        if _unfinished(resumed_results):
            return RetryWork(
                delay_ns=_CHILD_WAIT_DELAY_NS,
                progress_watch=WorkProgressWatch(
                    work_identifiers=tuple(dict.fromkeys(resumed_identifiers))
                ),
                reason={"kind": "waiting_for_resumed_image_extractions"},
                result={
                    **checkpoint,
                    "stage": "extracting_resumed_images",
                    "resumed_image_extraction_work_identifiers": resumed_identifiers,
                },
            )
        saved_values: dict[str, dict[str, JsonValue]] = {}
        for offset in range(0, len(references), 1000):
            saved_values.update(
                await database.saved_facebook_image_candidates_for_references(
                    tuple(references[offset : offset + 1000])
                )
            )
        saved_candidates = _saved_image_candidates(
            await validate_saved_image_results(
                database, tuple(saved_values.items()), references=tuple(references)
            )
        )
        maximum_images = max(0, configured_maximum_images - len(resumed_keys))
        plan = plan_image_followups(
            tuple(references),
            saved_candidates,
            maximum_images,
            frozenset(resumed_keys),
            observed_at_utc_ns=dependencies.utc_now_ns(),
        )
        expired_references = [references[index] for index in plan.expired_reference_indices]
        expired_renditions_skipped = {
            reference.rendition_identity for reference in expired_references
        }
        gallery_stale_listings = {reference.listing_id for reference in expired_references}
        source_reuse_count = sum(
            decision.match_kind is ImageReuseMatchKind.SOURCE_PHOTO_ADEQUATE_DIMENSIONS
            for decision in plan.reuse_decisions
        )
        exact_reuses = len(plan.reuse_decisions) - source_reuse_count
        planned_reuses = [
            (
                reference_identifiers[references[decision.reference_index]],
                decision.candidate.image_result_record_identifier,
                decision.match_kind,
            )
            for decision in plan.reuse_decisions
        ]
        selected = tuple(
            tuple((reference_identifiers[references[index]], references[index]) for index in group)
            for group in plan.download_groups
        )
        await database.publish_leased_operation_checkpoint(
            work_item_identifier=context.work_item_identifier,
            lease_token=context.lease_token,
            worker_identifier=context.worker_identifier,
            utc_now_ns=dependencies.utc_now_ns,
            operation_id=context.operation_identifier,
            records=(
                RecordDraft(
                    identifier=plan_identifier,
                    kind=("carl", "facebook", "image_followup_plan"),
                    schema_version=1,
                    value={
                        "search_run_record_identifiers": [
                            payload.base_search_run_record_identifier,
                            refreshed_identifier,
                        ],
                        "gallery_references": len(references),
                        "already_saved_exact_renditions": exact_reuses,
                        "reused_source_photo_images": source_reuse_count,
                        "selected_new_renditions": len(selected),
                        "resumed_extractions": len(resumed_results),
                        "resumed_image_extraction_work_identifiers": resumed_identifiers,
                        "reuse_decisions": [
                            {
                                "reference_record_identifier": reference_identifier,
                                "source_image_result_record_identifier": source_identifier,
                                "match_kind": match_kind.value,
                            }
                            for reference_identifier, source_identifier, match_kind in planned_reuses
                        ],
                        "expired_reference_record_identifiers": [
                            reference_identifiers[reference] for reference in expired_references
                        ],
                        "reference_record_identifiers": [
                            reference_identifiers[reference] for reference in references
                        ],
                        "selected_reference_record_identifiers": [
                            identifier for entries in selected for identifier, _ in entries
                        ],
                        "operation_identifier": context.operation_identifier,
                    },
                ),
                *new_reference_records,
            ),
            artifacts=(),
            outputs=(
                NamedOutput(name=("image_followup_plan",), object_identifier=plan_identifier),
                *(
                    NamedOutput(
                        name=("gallery_image_reference", f"{index:08d}"),
                        object_identifier=record.identifier,
                    )
                    for index, record in enumerate(new_reference_records)
                ),
            ),
            checkpoint_result={
                **checkpoint,
                "stage": "collecting_images",
                "image_followup_plan_record_identifier": plan_identifier,
                "selected_new_renditions": len(selected),
            },
            inputs=(
                NamedInput(
                    name=("base_search_run",),
                    object_identifier=payload.base_search_run_record_identifier,
                ),
                NamedInput(
                    name=("refreshed_search_run",),
                    object_identifier=refreshed_identifier,
                ),
                *(
                    NamedInput(
                        name=("listing_observation", f"{index:08d}"),
                        object_identifier=result.observation_record_identifier,
                    )
                    for index, result in enumerate(latest_by_listing.values())
                ),
            ),
        )
    existing_reuses = {
        (
            resolution.gallery_image_reference_record_identifier,
            resolution.source_image_result_record_identifier,
            resolution.match_kind,
        )
        for resolution in await database.facebook_image_reuse_resolutions(
            tuple(reference_identifiers.values())
        )
    }
    reuse_records: list[RecordDraft] = []
    reuse_inputs: list[tuple[tuple[str, ...], str]] = []
    for reference_identifier, source_identifier, match_kind in planned_reuses:
        key = (reference_identifier, source_identifier, match_kind)
        if key in existing_reuses:
            continue
        record_identifier = _stable_identifier(
            context.work_item_identifier,
            "image_reuse",
            reference_identifier,
            source_identifier,
        )
        reuse_records.append(
            RecordDraft(
                identifier=record_identifier,
                kind=("carl", "facebook", "image_reuse"),
                schema_version=1,
                value=image_reuse_record(match_kind).model_dump(mode="json"),
            )
        )
        index = f"{len(reuse_records) - 1:08d}"
        reuse_inputs.extend(
            (
                (("gallery_image_reference", index), reference_identifier),
                (
                    ("source_image_result", index),
                    source_identifier,
                ),
            )
        )
    if reuse_records:
        reuse_operation_identifier = dependencies.new_identifier()
        reuse_started_utc_ns = dependencies.utc_now_ns()
        reuse_started_monotonic_ns = dependencies.monotonic_ns()
        await database.begin_operation(
            operation_id=reuse_operation_identifier,
            component=build_image_component_registry().require(REUSE_FACEBOOK_GALLERY_IMAGE),
            provenance=await dependencies.provenance(),
            invocation=process_invocation(),
            configuration={
                "selection_policy": {
                    "source_identity": "facebook_photo_id",
                    "minimum_dimensions": ("saved_width_and_height_at_least_declared_dimensions"),
                    "missing_source_or_declared_dimensions": "require_exact_signed_url",
                }
            },
            started_at_utc=_utc_text(reuse_started_utc_ns),
            inputs=tuple(reuse_inputs),
        )
        with anyio.CancelScope(shield=True):
            await database.complete_operation(
                operation_id=reuse_operation_identifier,
                records=tuple(reuse_records),
                artifacts=(),
                outputs=tuple(
                    NamedOutput(
                        name=("image_reuse", f"{index:08d}"),
                        object_identifier=record.identifier,
                    )
                    for index, record in enumerate(reuse_records)
                ),
                result={"recorded_source_asset_reuses": len(reuse_records)},
                ended_at_utc=_utc_text(dependencies.utc_now_ns()),
                duration_ns=max(0, dependencies.monotonic_ns() - reuse_started_monotonic_ns),
            )
    intake_offset = checkpoint.get("image_intake_offset", 0)
    if type(intake_offset) is not int or not 0 <= intake_offset <= len(selected):
        raise ValueError("Invalid refresh image intake cursor")
    saved_collections = checkpoint.get("image_collection_work_identifiers", [])
    if not isinstance(saved_collections, list) or not all(
        isinstance(identifier, str) for identifier in saved_collections
    ):
        raise ValueError("Invalid refresh image intake work identifiers")
    collection_identifiers = list(dict.fromkeys(cast(list[str], saved_collections)))
    collection_identifier_set = set(collection_identifiers)
    prior_expired_count = checkpoint.get("image_intake_expired_rendition_count", 0)
    if type(prior_expired_count) is not int or prior_expired_count < 0:
        raise ValueError("Invalid refresh image intake expiration count")
    initial_expired_count = len(expired_renditions_skipped)
    gallery_stale_listings.update(
        identifier
        for identifier in checkpoint.get("gallery_stale_listing_identifiers", [])
        if isinstance(identifier, str)
    )
    intake_end = min(intake_offset + _IMAGE_INTAKE_BATCH_SIZE, len(selected))
    for entries in selected[intake_offset:intake_end]:
        reference_identifier, reference = entries[0]
        requester_identifier = _stable_identifier(
            context.work_item_identifier,
            "image_requester",
            reference.photo_id or "",
            reference.original_url,
        )
        requested = await database.requested_work_identifiers(
            requester_kind=("carl", "facebook", "search_refresh", "image"),
            requester_identifier=requester_identifier,
        )
        if len(requested) > 1:
            raise RuntimeError("Search refresh requested an image rendition more than once")
        requested_identifier = (
            requested[0]
            if requested
            else _stable_identifier(
                context.work_item_identifier,
                "image",
                reference.photo_id or "",
                reference.original_url,
            )
        )
        existing = await _work_or_none(database, requested_identifier)
        if existing is None:
            expiry = facebook_image_url_expiry_utc_ns(reference.original_url)
            if expiry is not None and expiry <= dependencies.utc_now_ns():
                expired_renditions_skipped.add(reference.rendition_identity)
                gallery_stale_listings.update(
                    image_reference.listing_id for _, image_reference in entries
                )
                continue
            definition = collect_image_work(
                identifier=requested_identifier,
                payload=CollectImagePayload(
                    reference_record_identifier=reference_identifier,
                    reference=reference,
                    request_plan=RequestPlan(
                        url=reference.original_url,
                        headers=(
                            Header(
                                name=b"Accept",
                                value=b"image/avif,image/webp,image/apng,image/*,*/*;q=0.8",
                            ),
                        ),
                        follow_redirects=False,
                        max_redirects=0,
                        routing=payload.image_routing,
                        compression=("identity",),
                    ),
                ),
                not_before_utc_ns=0,
            )
            gallery_requests = (
                (
                    WorkRequester(
                        parent_work_identifier=context.work_item_identifier,
                        request_identifier=dependencies.new_identifier(),
                        kind=("carl", "facebook", "gallery_image_reference"),
                        identifier=gallery_reference_identifier,
                        context={
                            "listing_id": image_reference.listing_id,
                            "image_followup_plan_record_identifier": plan_identifier,
                            "search_refresh_work_identifier": context.work_item_identifier,
                        },
                    ),
                    dependencies.new_identifier(),
                )
                for gallery_reference_identifier, image_reference in entries
            )
            enqueued = await database.enqueue_work_with_requests(
                definition,
                WorkRequester(
                    parent_work_identifier=context.work_item_identifier,
                    request_identifier=dependencies.new_identifier(),
                    kind=("carl", "facebook", "search_refresh", "image"),
                    identifier=requester_identifier,
                    context={
                        "stage": "image",
                        "image_followup_plan_record_identifier": plan_identifier,
                        "search_refresh_work_identifier": context.work_item_identifier,
                    },
                ),
                event_identifier=dependencies.new_identifier(),
                enqueued_at_utc_ns=dependencies.utc_now_ns(),
                additional_requests=tuple(islice(gallery_requests, 31)),
            )
            collection_identifier = enqueued.work_item_identifier
            # Large galleries retain the same per-reference audit edges without
            # exceeding the bounded atomic intake command.
            for requester, event_identifier in gallery_requests:
                await database.attach_work_request(
                    collection_identifier,
                    requester,
                    event_identifier=event_identifier,
                    requested_at_utc_ns=dependencies.utc_now_ns(),
                )
            requested_identifier = collection_identifier
        if requested_identifier not in collection_identifier_set:
            collection_identifiers.append(requested_identifier)
            collection_identifier_set.add(requested_identifier)
    expired_count = len(expired_renditions_skipped) + prior_expired_count
    gallery_status = {
        "gallery_state": "stale" if gallery_stale_listings else "current",
        "gallery_stale_listing_identifiers": sorted(gallery_stale_listings),
        "expired_image_renditions_skipped": expired_count,
        "gallery_warnings": ["expired_gallery_urls_require_item_refresh"]
        if gallery_stale_listings
        else [],
    }
    checkpoint = {
        **checkpoint,
        "image_followup_plan_record_identifier": plan_identifier,
        "image_intake_offset": intake_end,
        "image_intake_complete": intake_end == len(selected),
        "image_intake_expired_rendition_count": (
            prior_expired_count + len(expired_renditions_skipped) - initial_expired_count
        ),
        "image_collection_work_identifiers": collection_identifiers,
    }
    if intake_end < len(selected):
        return RetryWork(
            delay_ns=0,
            reason={"kind": "continue_refresh", "next_stage": "images"},
            result={**checkpoint, "stage": "collecting_images", **gallery_status},
        )
    collections = await _works(database, tuple(collection_identifiers))
    if _unfinished(collections):
        return RetryWork(
            delay_ns=_CHILD_WAIT_DELAY_NS,
            progress_watch=await consumer_progress_watch(
                database,
                parent_work_identifier=context.work_item_identifier,
                requester_kind=("carl", "facebook", "search_refresh", "image"),
                work_identifiers=collection_identifiers,
            ),
            reason={"kind": "waiting_for_image_collections"},
            result={
                **checkpoint,
                "stage": "collecting_images",
                **gallery_status,
                "image_collection_work_identifiers": collection_identifiers,
            },
        )
    extraction_identifiers = tuple(
        extraction_identifier
        for collection in collections
        if isinstance(collection.get("result"), dict)
        and isinstance(
            extraction_identifier := collection["result"].get("extraction_work_identifier"),
            str,
        )
    )
    extraction_results = await _works(database, extraction_identifiers)
    if _unfinished(extraction_results):
        return RetryWork(
            delay_ns=_CHILD_WAIT_DELAY_NS,
            progress_watch=WorkProgressWatch(
                work_identifiers=tuple(dict.fromkeys(extraction_identifiers))
            ),
            reason={"kind": "waiting_for_image_extractions"},
            result={
                **checkpoint,
                "stage": "extracting_images",
                **gallery_status,
                "image_collection_work_identifiers": collection_identifiers,
                "image_extraction_work_identifiers": list(extraction_identifiers),
            },
        )
    saved = sum(
        work.get("state") == WorkState.COMPLETED.value
        and isinstance(work.get("result"), dict)
        and work["result"].get("state") == "saved"
        for work in collections
    )
    await publish_shared_image_reuses(
        database=database,
        context=context,
        reference_identifiers=tuple(
            identifier for entries in selected for identifier, _ in entries
        ),
        checkpoint=checkpoint,
        utc_now_ns=dependencies.utc_now_ns,
    )
    failed = len(collections) - saved
    failed += sum(work.get("state") != WorkState.COMPLETED.value for work in extraction_results)
    resumed_saved = sum(work.get("state") == WorkState.COMPLETED.value for work in resumed_results)
    resumed_failed = len(resumed_results) - resumed_saved
    item_failures_value = checkpoint.get("item_failures", 0)
    item_failures = (
        item_failures_value
        if isinstance(item_failures_value, int) and not isinstance(item_failures_value, bool)
        else 0
    )
    result_identifier = (
        _stable_identifier(context.work_item_identifier, "result", generation)
        if isinstance(generation, str)
        else _stable_identifier(context.work_item_identifier, "result")
    )
    result_value: dict[str, JsonValue] = {
        **checkpoint,
        **gallery_status,
        "state": (
            "completed"
            if item_failures
            + failed
            + resumed_failed
            + expired_count
            + int(checkpoint.get("gallery_refresh_failures", 0))
            + int(checkpoint.get("availability_check_failures", 0))
            == 0
            else "completed_with_failures"
        ),
        "stage": "complete",
        "image_followup_plan_record_identifier": plan_identifier,
        "gallery_references": len(references),
        "already_saved_exact_renditions": stored_reuse_counts.get(
            "already_saved_exact_renditions", exact_reuses
        ),
        "reused_source_photo_images": stored_reuse_counts.get(
            "reused_source_photo_images", source_reuse_count
        ),
        "new_image_collections": len(collections),
        "new_images_saved": saved,
        "new_images_failed": failed,
        "resumed_extractions": len(resumed_results),
        "resumed_images_saved": resumed_saved,
        "resumed_images_failed": resumed_failed,
    }
    summary = refresh_failure_summary(result_value)
    result_value["failure_summary"] = summary.model_dump(mode="json")
    if summary.severity == "failed":
        result_value["state"] = "failed"
    return classify_refresh_completion(
        CompletedWork(
            inputs=(
                ()
                if not plan_exists
                else (
                    NamedInput(
                        name=("image_followup_plan",),
                        object_identifier=plan_identifier,
                    ),
                )
            ),
            records=(
                RecordDraft(
                    identifier=result_identifier,
                    kind=("carl", "facebook", "search_refresh"),
                    schema_version=1,
                    value=result_value,
                ),
            ),
            outputs=(NamedOutput(name=("search_refresh",), object_identifier=result_identifier),),
            result={**result_value, "search_refresh_record_identifier": result_identifier},
        )
    )


def build_refresh_worker_registry(
    dependencies: RefreshWorkerDependencies,
) -> WorkHandlerRegistry:
    component = build_refresh_component_registry().require(REFRESH_FACEBOOK_SEARCH)

    async def refresh(payload: RefreshSearchPayload, context: AttemptContext) -> WorkOutcome:
        current = await dependencies.database.work(context.work_item_identifier)
        checkpoint = current.get("result")
        if not isinstance(checkpoint, dict):
            return await _search_phase(payload, context, dependencies)
        stage = checkpoint.get("stage")
        refreshed_identifier = checkpoint.get("refreshed_search_run_record_identifier")
        if stage in {"collecting_search", "search_failed"}:
            return await _search_phase(payload, context, dependencies, checkpoint=checkpoint)
        if stage in {"search_complete", "collecting_items", "extracting_items"} and isinstance(
            refreshed_identifier, str
        ):
            return await _item_phase(
                payload,
                refreshed_identifier,
                context,
                dependencies,
                checkpoint=checkpoint,
            )
        if stage in {
            "items_complete",
            "queueing_routes",
            "extracting_resumed_images",
            "collecting_images",
            "extracting_images",
        }:
            if (
                payload.workspace_record_identifier is not None
                and stage in {"items_complete", "queueing_routes"}
                and checkpoint.get("route_refresh_queue_complete") is not True
                and isinstance(refreshed_identifier, str)
            ):
                _, _, refreshed = await dependencies.database.get_record(refreshed_identifier)
                listings = _search_listing_identifiers(refreshed)
                return await queue_workspace_refresh_routes(
                    database=dependencies.database,
                    workspace_identifier=payload.workspace_record_identifier,
                    refreshed_search_run_identifier=refreshed_identifier,
                    listing_identifiers=listings,
                    maximum_items=payload.maximum_items,
                    checkpoint=checkpoint,
                    context=context,
                    new_identifier=dependencies.new_identifier,
                    utc_now_ns=dependencies.utc_now_ns,
                )
            return await _image_phase(
                payload,
                checkpoint,
                context,
                dependencies,
            )
        return TerminalFailureWork(
            error={"kind": "invalid_search_refresh_checkpoint"},
            result={"stage": "failed", "checkpoint": checkpoint},
        )

    return WorkHandlerRegistry(
        handlers=(
            TypedWorkHandler(
                capability=WorkCapability(
                    kind=REFRESH_SEARCH_WORK_KIND,
                    payload_schema_version=LEGACY_REFRESH_SEARCH_PAYLOAD_SCHEMA_VERSION,
                ),
                component=component,
                payload_type=RefreshSearchPayload,
                handler=refresh,
            ),
            TypedWorkHandler(
                capability=WorkCapability(
                    kind=REFRESH_SEARCH_WORK_KIND,
                    payload_schema_version=REFRESH_SEARCH_PAYLOAD_SCHEMA_VERSION,
                ),
                component=component,
                payload_type=RefreshSearchPayload,
                handler=refresh,
            ),
        )
    )
