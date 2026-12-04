"""Durable, bounded waves of independent resident Facebook search lanes."""

from __future__ import annotations

from dataclasses import replace
from typing import cast
from uuid import NAMESPACE_URL, uuid5

from pydantic import Field, model_validator

from carl.core.facebook_search import (
    OverlappingPricePartitionSearchTraversalStrategy,
    PricePartitionSearchTraversalState,
    SearchPageFacts,
    account_search_elapsed_interval,
    advance_price_partition_search_traversal,
    plan_overlapping_price_partitions,
)
from carl.core.facebook_search_lanes import LaneSearchPayload
from carl.core.facebook_search_support import (
    UnsupportedFacebookSearchMode,
    require_supported_facebook_search_acquisition,
)
from carl.core.facebook_work import (
    COLLECT_SEARCH_PAYLOAD_SCHEMA_VERSION,
    COLLECT_SEARCH_WORK_KIND,
    CollectSearchPayload,
)
from carl.core.json import encode_json
from carl.core.models import JsonValue, NamedInput, NamedOutput, RecordDraft, StrictModel
from carl.core.stages import (
    StageAttemptContext,
    StageDefinition,
    StageOutcome,
    StageWaitKind,
    WaitWork,
    initial_work_stage,
)
from carl.core.work import (
    SchedulingScope,
    SchedulingScopeKind,
    WorkDefinition,
    WorkRequester,
)
from carl.core.work_progress import ProgressWait, WorkProgressWatch
from carl.core.worker import CompletedWork, TerminalFailureWork
from carl.facebook_session_stages import FacebookSessionStageDependencies, SearchProgress
from carl.facebook_stateless_stages import RetainedWorkPayload
from carl.facebook_workers import PLAN_FACEBOOK_OVERLAPPING_PRICE_PARTITIONS
from carl.io.stage_workers import StageHandlerRegistry, TypedStageHandler

_PREPARE = ("carl", "facebook", "stage", "parallel_search", "prepare")
_LAUNCH = ("carl", "facebook", "stage", "parallel_search", "launch")
_COLLECT = ("carl", "facebook", "stage", "parallel_search", "collect")
_PROGRESS_KIND = ("carl", "facebook", "parallel_search_progress")
_LANE_KIND = ("carl", "facebook", "work", "collect_search_lane")
_OCCURRENCE_KIND = ("carl", "facebook", "search_listing_occurrence")
_REQUESTER_KIND = ("carl", "facebook", "parallel_search", "lane")
_TERMINAL = frozenset({"completed", "terminal_failure", "cancelled"})


class ParallelSearchProgress(StrictModel):
    """The parent alone admits waves and accounts accepted pages and global limits."""

    search: CollectSearchPayload
    traversal: PricePartitionSearchTraversalState
    pages: tuple[dict[str, JsonValue], ...] = ()
    accounted_at_utc_ns: int = Field(ge=0)
    generation: str = Field(min_length=1)
    lane_identifiers: tuple[str, ...] = Field(min_length=1, max_length=4)
    grants: tuple[int | None, ...] = Field(min_length=1, max_length=4)
    stopped: bool = False
    failure: dict[str, JsonValue] | None = None

    @model_validator(mode="after")
    def validate_frontier(self) -> ParallelSearchProgress:
        if len(self.grants) != len(self.lane_identifiers):
            raise ValueError("Search grants must match the admitted lanes")
        if len(set(self.lane_identifiers)) != len(self.lane_identifiers):
            raise ValueError("Search lanes must have unique work identifiers")
        if len(self.pages) != self.traversal.partitions_processed:
            raise ValueError("Accepted pages must match the traversal frontier")
        for lane, grant in enumerate(self.grants):
            if grant is not None and (
                grant < 1
                or grant > len(self.traversal.partitions)
                or (grant - 1) % len(self.grants) != lane
            ):
                raise ValueError("A bucket grant must belong to its exact lane")
        if len(self.model_dump_json().encode()) > 16 * 1024 * 1024:
            raise ValueError("Parallel search progress exceeds its 16 MiB record bound")
        return self


class ParallelSearchPhase(StrictModel):
    progress_identifier: str = Field(min_length=1)


def _identifier(generation: str, purpose: str) -> str:
    return str(uuid5(NAMESPACE_URL, f"carl:facebook:parallel:{generation}:{purpose}"))


def _wave(state: PricePartitionSearchTraversalState, lane_count: int) -> tuple[int | None, ...]:
    start = state.partitions_processed + 1
    stop = min(len(state.partitions), start + lane_count - 1)
    maximum = state.policy.maximum_pages
    if maximum is not None:
        stop = min(stop, maximum)
    grants: list[int | None] = [None] * lane_count
    for ordinal in range(start, stop + 1):
        grants[(ordinal - 1) % lane_count] = ordinal
    return tuple(grants)


def _result(progress: ParallelSearchProgress, identifier: str) -> dict[str, JsonValue]:
    return {
        "state": "collecting",
        "progress_record_identifier": identifier,
        "parallel_search": {
            "generation": progress.generation,
            "grants": list(progress.grants),
            "stopped": progress.stopped,
        },
    }


def build_parallel_search_registry(
    dependencies: FacebookSessionStageDependencies, serial: StageHandlerRegistry
) -> StageHandlerRegistry:
    """Replace search entry adapters; retained serial continuations remain runnable."""

    database = dependencies.database

    def initial(work: WorkDefinition, identifier: str, operation: str) -> StageDefinition:
        return initial_work_stage(
            work,
            identifier=identifier,
            operation_identifier=operation,
            kind=_PREPARE,
        )

    async def load(payload: ParallelSearchPhase) -> ParallelSearchProgress:
        kind, version, value = await database.get_record(payload.progress_identifier)
        if kind != _PROGRESS_KIND or version != 1:
            raise ValueError("Not a parallel Facebook search checkpoint")
        return ParallelSearchProgress.model_validate_json(encode_json(value))

    def continuation(
        progress: ParallelSearchProgress,
        context: StageAttemptContext,
        *,
        phase: tuple[str, ...] = _COLLECT,
        records: tuple[RecordDraft, ...] = (),
        inputs: tuple[NamedInput, ...] = (),
        outputs: tuple[NamedOutput, ...] = (),
        baseline: int | None = None,
        watch: tuple[str, ...] = (),
    ) -> WaitWork:
        identifier = dependencies.new_identifier()
        progress = ParallelSearchProgress.model_validate_json(progress.model_dump_json())
        record = RecordDraft(
            identifier=identifier,
            kind=_PROGRESS_KIND,
            schema_version=1,
            value=progress.model_dump(mode="json"),
        )
        maximum_elapsed = progress.traversal.policy.maximum_elapsed_duration_ns
        deadline = (
            progress.accounted_at_utc_ns
            + max(0, maximum_elapsed - progress.traversal.elapsed_duration_ns)
            if watch and not progress.stopped and maximum_elapsed is not None
            else None
        )
        return WaitWork(
            continuation=StageDefinition(
                identifier=dependencies.new_identifier(),
                work_item_identifier=context.work_item_identifier,
                operation_identifier=context.operation_identifier,
                kind=phase,
                payload=ParallelSearchPhase(progress_identifier=identifier).model_dump(mode="json"),
                checkpoint_inputs=(NamedInput(name=("progress",), object_identifier=identifier),),
                dependency_wait_deadline_utc_ns=deadline,
            ),
            wait_kind=StageWaitKind.DEPENDENCY if watch else StageWaitKind.RESOURCE,
            progress_wait=ProgressWait(
                observed_through_revision=baseline,
                watch=WorkProgressWatch(work_identifiers=watch),
            )
            if watch and baseline is not None
            else None,
            records=(*records, record),
            inputs=inputs,
            outputs=(
                *outputs,
                NamedOutput(
                    name=("search_stage", identifier, "progress"), object_identifier=identifier
                ),
            ),
            result=_result(progress, identifier),
        )

    async def prepare(payload: RetainedWorkPayload, context: StageAttemptContext) -> StageOutcome:
        if payload.work_kind != COLLECT_SEARCH_WORK_KIND:
            raise ValueError("Parallel search requires Facebook search work")
        search = CollectSearchPayload.model_validate_json(encode_json(payload.payload))
        try:
            require_supported_facebook_search_acquisition(search.request, search.traversal_strategy)
        except UnsupportedFacebookSearchMode as error:
            return TerminalFailureWork(
                error={"kind": "unsupported_facebook_search_mode", "message": str(error)},
                result={"state": "unsupported"},
            )
        (previous,) = await database.work_progress((context.work_item_identifier,))
        retained = previous.get("result")
        prior = cast("dict[str, JsonValue]", retained) if isinstance(retained, dict) else {}
        restored = prior.get("progress_record_identifier")
        if isinstance(prior.get("parallel_search"), dict) and isinstance(restored, str):
            progress = await load(ParallelSearchPhase(progress_identifier=restored))
            return continuation(progress, context, phase=_LAUNCH)
        strategy = search.traversal_strategy
        assert isinstance(strategy, OverlappingPricePartitionSearchTraversalStrategy)
        price = search.request.price
        assert price is not None and price.maximum is not None
        if (
            price.maximum - (price.minimum or 0)
            > strategy.width + (strategy.width - strategy.overlap) * 9_999
        ):
            raise ValueError("Facebook search exceeds its partition bound")
        state = PricePartitionSearchTraversalState(
            search_run_identifier=dependencies.new_identifier(),
            attempt=context.attempt,
            policy=search.traversal,
            strategy=strategy,
            partitions=plan_overlapping_price_partitions(
                currency=price.currency,
                minimum=price.minimum,
                maximum=price.maximum,
                strategy=strategy,
            ),
        )
        generation = dependencies.new_identifier()
        count = min(4, len(state.partitions), state.policy.maximum_pages or len(state.partitions))
        progress = ParallelSearchProgress(
            search=search,
            traversal=state,
            accounted_at_utc_ns=dependencies.utc_now_ns(),
            generation=generation,
            lane_identifiers=tuple(
                _identifier(generation, f"lane:{lane}") for lane in range(count)
            ),
            grants=_wave(state, count),
        )
        return continuation(progress, context, phase=_LAUNCH)

    async def launch(payload: ParallelSearchPhase, context: StageAttemptContext) -> StageOutcome:
        progress = await load(payload)
        count = len(progress.lane_identifiers)
        for lane, identifier in enumerate(progress.lane_identifiers):
            definition = WorkDefinition(
                identifier=identifier,
                kind=_LANE_KIND,
                payload_schema_version=1,
                payload={
                    "search": progress.search.model_dump(mode="json"),
                    "parent_work_identifier": context.work_item_identifier,
                    "parent_generation": progress.generation,
                    "lane_index": lane,
                    "lane_count": count,
                    "parent_partitions": [
                        p.model_dump(mode="json") for p in progress.traversal.partitions
                    ],
                },
                deduplication_identity=("facebook_search_lane", progress.generation, str(lane)),
                not_before_utc_ns=0,
                scopes=(
                    SchedulingScope(kind=SchedulingScopeKind.OVERALL, identity=()),
                    SchedulingScope(kind=SchedulingScopeKind.WORK_KIND, identity=_LANE_KIND),
                    SchedulingScope(
                        kind=SchedulingScopeKind.NETWORK_PATH, identity=progress.search.routing
                    ),
                ),
            )
            result = await database.enqueue_work(
                definition,
                WorkRequester(
                    request_identifier=_identifier(progress.generation, f"request:{lane}"),
                    kind=_REQUESTER_KIND,
                    identifier=context.work_item_identifier,
                    parent_work_identifier=context.work_item_identifier,
                    context={"lane_index": lane, "generation": progress.generation},
                ),
                event_identifier=_identifier(progress.generation, f"event:{lane}"),
                enqueued_at_utc_ns=dependencies.utc_now_ns(),
            )
            if result.work_item_identifier != identifier:
                raise ValueError("Parallel lane identity changed during durable intake")
        return continuation(progress, context)

    async def lane_pages(
        progress: ParallelSearchProgress,
        rows: tuple[dict[str, JsonValue], ...],
        parent_work_identifier: str,
    ) -> dict[int, tuple[dict[str, JsonValue], str]]:
        pages: dict[int, tuple[dict[str, JsonValue], str]] = {}
        count = len(progress.lane_identifiers)
        for lane, row in enumerate(rows):
            result = row.get("result")
            reference = (
                cast("dict[str, JsonValue]", result).get("progress_record_identifier")
                if isinstance(result, dict)
                else None
            )
            if not isinstance(reference, str):
                continue
            kind, schema, saved = await database.get_record(reference)
            if kind != ("carl", "facebook", "search_stage_progress") or schema != 1:
                raise ValueError("Parallel lane has no valid search progress record")
            retained = SearchProgress.model_validate_json(encode_json(saved))
            expected_lane = LaneSearchPayload(
                search=progress.search,
                parent_work_identifier=parent_work_identifier,
                parent_generation=progress.generation,
                lane_index=lane,
                lane_count=count,
                parent_partitions=progress.traversal.partitions,
            )
            expected_partitions = expected_lane.local_partitions()
            if (
                retained.lane != expected_lane.identity()
                or retained.traversal.partitions != expected_partitions
            ):
                raise ValueError("Parallel lane progress belongs to a different parent plan")
            if not isinstance(saved, dict):
                raise ValueError("Parallel lane has no retained page references")
            saved = cast("dict[str, JsonValue]", saved)
            retained_pages = saved.get("pages")
            if not isinstance(retained_pages, list):
                raise ValueError("Parallel lane has no retained page references")
            for index, page in enumerate(cast("list[JsonValue]", retained_pages), start=1):
                if not isinstance(page, dict):
                    raise ValueError("Parallel lane page reference is malformed")
                page = cast("dict[str, JsonValue]", page)
                local_ordinal = page.get("page_ordinal")
                if type(local_ordinal) is not int or local_ordinal != index:
                    raise ValueError("Parallel lane page ordinals must be contiguous")
                ordinal = page.get("original_partition_ordinal")
                if type(ordinal) is not int:
                    raise ValueError("Parallel lane page has no valid original ordinal")
                if (
                    not 1 <= ordinal <= len(progress.traversal.partitions)
                    or (ordinal - 1) % count != lane
                    or ordinal != (index - 1) * count + lane + 1
                ):
                    raise ValueError("Retained page belongs to a different search lane")
                if page.get("price_partition") != expected_partitions[index - 1].model_dump(
                    mode="json"
                ):
                    raise ValueError("Parallel lane page price bounds changed")
                if ordinal in pages:
                    raise ValueError("Parallel lane has repeated a bucket result")
                pages[ordinal] = (page, retained.traversal.search_run_identifier)
        return pages

    async def clone_page(
        progress: ParallelSearchProgress,
        page: dict[str, JsonValue],
        ordinal: int,
        source_run_identifier: str,
    ) -> tuple[
        dict[str, JsonValue],
        tuple[RecordDraft, ...],
        tuple[NamedInput, ...],
        tuple[NamedOutput, ...],
    ]:
        identifiers = page.get("listing_occurrence_records")
        if not isinstance(identifiers, list):
            raise ValueError("Parallel page has malformed occurrence references")
        identifiers = cast("list[JsonValue]", identifiers)
        if any(not isinstance(value, str) for value in identifiers):
            raise ValueError("Parallel page has malformed occurrence references")
        records: list[RecordDraft] = []
        inputs: list[NamedInput] = []
        outputs: list[NamedOutput] = []
        cloned: list[JsonValue] = []
        listing_identifiers: list[str] = []
        scoped_identifiers = cast("list[str]", identifiers)
        retained_records: list[tuple[str, tuple[str, ...], int, JsonValue]] = []
        for offset in range(0, len(scoped_identifiers), 1000):
            retained_records.extend(
                await database.records_by_identifiers(scoped_identifiers[offset : offset + 1000])
            )
        for index, (source, kind, version, value) in enumerate(retained_records):
            if kind != _OCCURRENCE_KIND or version != 1 or not isinstance(value, dict):
                raise ValueError("Parallel page occurrence is malformed")
            value = cast("dict[str, JsonValue]", value)
            if (
                value.get("search_run_identifier") != source_run_identifier
                or value.get("page_ordinal") != page.get("page_ordinal")
                or value.get("price_partition") != page.get("price_partition")
            ):
                raise ValueError("Parallel page occurrence belongs to another bucket")
            listing = value.get("listing_identifier")
            if not isinstance(listing, str):
                raise ValueError("Parallel page occurrence has no listing identifier")
            listing_identifiers.append(listing)
            identifier = _identifier(progress.generation, f"occurrence:{source}")
            records.append(
                RecordDraft(
                    identifier=identifier,
                    kind=kind,
                    schema_version=version,
                    value={
                        **value,
                        "search_run_identifier": progress.traversal.search_run_identifier,
                        "page_ordinal": ordinal,
                        "price_partition": progress.traversal.partitions[ordinal - 1].model_dump(
                            mode="json"
                        ),
                    },
                )
            )
            cloned.append(identifier)
            inputs.append(
                NamedInput(
                    name=("search", "lane_occurrence", str(ordinal), str(index)),
                    object_identifier=source,
                )
            )
            outputs.append(
                NamedOutput(
                    name=("search", "page", str(ordinal), "listing", str(index)),
                    object_identifier=identifier,
                )
            )
        facts = SearchPageFacts.model_validate_json(encode_json(page.get("page_facts")))
        if tuple(listing_identifiers) != facts.listing_identifiers:
            raise ValueError("Parallel page facts do not match its retained occurrences")
        return (
            {
                **page,
                "page_ordinal": ordinal,
                "price_partition": progress.traversal.partitions[ordinal - 1].model_dump(
                    mode="json"
                ),
                "listing_occurrence_records": cloned,
            },
            tuple(records),
            tuple(inputs),
            tuple(outputs),
        )

    async def final(
        progress: ParallelSearchProgress,
        context: StageAttemptContext,
        reference: str,
        cleanup_failure: JsonValue = None,
        lane_rows: tuple[dict[str, JsonValue], ...] = (),
    ) -> CompletedWork | TerminalFailureWork:
        # Sparse sibling pages are salvaged only into the immutable final run.
        # The durable progress record remains a contiguous frontier: its state
        # must never be resumed as though a failed partition had succeeded.
        state = progress.traversal
        pages = list(progress.pages)
        saturated_ordinals = list(state.saturated_partition_ordinals)
        records: list[RecordDraft] = []
        inputs: list[NamedInput] = []
        outputs: list[NamedOutput] = []
        if progress.failure is not None:
            available = await lane_pages(progress, lane_rows, context.work_item_identifier)
            for ordinal in sorted(available):
                if (
                    ordinal <= progress.traversal.partitions_processed
                    or ordinal not in progress.grants
                ):
                    continue
                if state.stopping_reason is not None:
                    break
                page, source_run_identifier = available[ordinal]
                facts = SearchPageFacts.model_validate_json(encode_json(page.get("page_facts")))
                # Apply the same count/result/byte budgets to each recovered
                # page. The accounting ordinal is not a claimed successful
                # price bucket; final coverage keeps the real sparse ordinals.
                state = advance_price_partition_search_traversal(
                    state=state,
                    partition=state.partitions[state.partitions_processed],
                    page=facts.model_copy(update={"interval_elapsed_duration_ns": 0}),
                ).state
                copied, page_records, page_inputs, page_outputs = await clone_page(
                    progress, page, ordinal, source_run_identifier
                )
                pages.append(copied)
                if facts.has_next_page:
                    saturated_ordinals.append(ordinal)
                records.extend(page_records)
                inputs.extend(page_inputs)
                outputs.extend(page_outputs)
        accepted_ordinals = [cast(int, page["page_ordinal"]) for page in pages]
        accepted = set(accepted_ordinals)
        partial = progress.failure is not None and bool(pages)
        coverage: dict[str, JsonValue] = {
            "complete": progress.failure is None
            and state.partitions_processed == len(state.partitions)
            and not saturated_ordinals,
            "accepted_partition_count": state.partitions_processed,
            "planned_partition_count": len(state.partitions),
            "saturated_partition_count": len(saturated_ordinals),
            "accepted_partition_ordinals": cast(list[JsonValue], accepted_ordinals),
            "missing_partition_ordinals": [
                partition.ordinal
                for partition in state.partitions
                if partition.ordinal not in accepted
            ],
        }
        traversal = state.model_dump(mode="json")
        traversal["saturated_partition_ordinals"] = saturated_ordinals
        if progress.failure is not None:
            # This is final accounting, not a sequential retry checkpoint.
            traversal["resumable"] = False
            traversal["accepted_partition_ordinals"] = accepted_ordinals
        warnings: list[JsonValue] = ["partial_search_results"] if partial else []
        result = _result(progress, reference)
        result.update(
            {
                "state": "partial" if partial else "failed" if progress.failure else "complete",
                "search_run_identifier": state.search_run_identifier,
                "pages_processed": state.partitions_processed,
                "listing_observations": state.listing_observations,
                "unique_listings": len(state.unique_listing_identifiers),
                "stopping_reason": state.stopping_reason,
                "saturated_price_partitions": saturated_ordinals,
                "session_cleanup_failure": cleanup_failure,
                "partial_failure": progress.failure,
                "search_coverage": coverage,
                "warnings": warnings,
            }
        )
        if progress.failure and not partial:
            return TerminalFailureWork(error=progress.failure, result=result)
        session = dependencies.new_identifier()
        run = dependencies.new_identifier()
        result["search_run_record_identifier"] = run
        return CompletedWork(
            records=(
                *records,
                RecordDraft(
                    identifier=session,
                    kind=("carl", "network", "session_observation"),
                    schema_version=1,
                    value={
                        "state": "stopped",
                        "lane_work_identifiers": list(progress.lane_identifiers),
                    },
                ),
                RecordDraft(
                    identifier=run,
                    kind=("carl", "facebook", "search_run"),
                    schema_version=1,
                    value={
                        "search_run_identifier": state.search_run_identifier,
                        "work_item_identifier": context.work_item_identifier,
                        "attempt": context.attempt,
                        "request": progress.search.request.model_dump(mode="json"),
                        "traversal_strategy": progress.search.traversal_strategy.model_dump(
                            mode="json"
                        ),
                        "traversal": traversal,
                        "applied_configuration": None,
                        "price_partition_plan": {
                            "planner": {
                                "component_parts": list(
                                    PLAN_FACEBOOK_OVERLAPPING_PRICE_PARTITIONS.parts
                                ),
                                "output_schema_version": 1,
                            },
                            "partitions": [p.model_dump(mode="json") for p in state.partitions],
                        },
                        "network_session_record_identifier": session,
                        "pages": pages,
                        "session_cleanup_failure": cleanup_failure,
                        "partial_failure": progress.failure,
                        "search_coverage": coverage,
                        "warnings": warnings,
                    },
                ),
            ),
            outputs=(
                *outputs,
                NamedOutput(name=("search", "network_session"), object_identifier=session),
                NamedOutput(name=("search", "run"), object_identifier=run),
            ),
            inputs=tuple(inputs),
            result=result,
        )

    async def collect(payload: ParallelSearchPhase, context: StageAttemptContext) -> StageOutcome:
        progress = await load(payload)
        baseline = await database.work_progress_watermark()
        rows = await database.work_progress(progress.lane_identifiers)
        if progress.stopped:
            # A transport/challenge retry may be parked at a distant eligible
            # time rather than subscribed to parent progress. Cancel such queued
            # work explicitly so stopping a search never waits for that timer.
            # A concurrent claim is still safe: cancel_work requests cancellation
            # and the execution owner drains any physically active handler.
            queued = tuple(
                cast(str, row["identifier"]) for row in rows if row["state"] == "pending"
            )
            for identifier in queued:
                _ = await database.cancel_work(
                    identifier,
                    reason="parallel_search_stopped",
                    caller=context.work_item_identifier,
                    requested_at_utc_ns=dependencies.utc_now_ns(),
                )
            if queued:
                rows = await database.work_progress(progress.lane_identifiers)
            remaining = tuple(
                cast(str, row["identifier"]) for row in rows if row["state"] not in _TERMINAL
            )
            if remaining:
                return continuation(progress, context, baseline=baseline, watch=remaining)
            cleanup = [
                {
                    "lane_work_identifier": row["identifier"],
                    "failure": cast("dict[str, JsonValue]", row["result"]).get(
                        "session_cleanup_failure"
                    ),
                }
                for row in rows
                if isinstance(row.get("result"), dict)
                and cast("dict[str, JsonValue]", row["result"]).get("session_cleanup_failure")
                is not None
            ]
            cleanup_failure: JsonValue = None
            if cleanup:
                cleanup_failure = {
                    "kind": "parallel_search_lane_cleanup_failure",
                    "lanes": cast("list[JsonValue]", cleanup),
                }
            return await final(
                progress, context, payload.progress_identifier, cleanup_failure, rows
            )
        failure = next(
            (row for row in rows if row["state"] in {"terminal_failure", "cancelled"}), None
        )
        error: dict[str, JsonValue] | None = (
            None
            if failure is None
            else {
                "kind": "parallel_search_lane_failed",
                "lane_work_identifier": failure["identifier"],
                "error": failure.get("error"),
            }
        )
        now = dependencies.utc_now_ns()
        state = account_search_elapsed_interval(
            progress.traversal,
            interval_elapsed_duration_ns=max(0, now - progress.accounted_at_utc_ns),
        )
        progress = progress.model_copy(update={"traversal": state, "accounted_at_utc_ns": now})
        available = await lane_pages(progress, rows, context.work_item_identifier)
        accepted = list(progress.pages)
        records: list[RecordDraft] = []
        inputs: list[NamedInput] = []
        outputs: list[NamedOutput] = []
        while state.stopping_reason is None:
            ordinal = state.partitions_processed + 1
            if ordinal not in progress.grants:
                break
            retained_page = available.get(ordinal)
            if retained_page is None:
                lane = (ordinal - 1) % len(progress.lane_identifiers)
                if rows[lane]["state"] == "completed":
                    error = {
                        "kind": "parallel_search_lane_missing_page",
                        "lane_work_identifier": rows[lane]["identifier"],
                        "partition_ordinal": ordinal,
                    }
                break
            page, source_run_identifier = retained_page
            facts = SearchPageFacts.model_validate_json(encode_json(page.get("page_facts")))
            # Concurrent lane intervals overlap. The parent accounts elapsed wall
            # time above exactly once and only sums byte/page facts here.
            facts = facts.model_copy(update={"interval_elapsed_duration_ns": 0})
            state = advance_price_partition_search_traversal(
                state=state, partition=state.partitions[ordinal - 1], page=facts
            ).state
            copied, page_records, page_inputs, page_outputs = await clone_page(
                progress, page, ordinal, source_run_identifier
            )
            accepted.append(copied)
            records.extend(page_records)
            inputs.extend(page_inputs)
            outputs.extend(page_outputs)
        progress = progress.model_copy(update={"traversal": state, "pages": tuple(accepted)})
        if state.stopping_reason is not None:
            # Publish stopped before waiting for idle lanes to finalize. Waiting
            # for child terminal while they await another grant would deadlock.
            progress = progress.model_copy(update={"stopped": True})
            return continuation(
                progress,
                context,
                records=tuple(records),
                inputs=tuple(inputs),
                outputs=tuple(outputs),
            )
        if error is not None:
            return continuation(
                progress.model_copy(update={"stopped": True, "failure": error}),
                context,
                records=tuple(records),
                inputs=tuple(inputs),
                outputs=tuple(outputs),
            )
        frontier = max(value for value in progress.grants if value is not None)
        if state.partitions_processed >= frontier:
            progress = progress.model_copy(
                update={"grants": _wave(state, len(progress.lane_identifiers))}
            )
            return continuation(
                progress,
                context,
                records=tuple(records),
                inputs=tuple(inputs),
                outputs=tuple(outputs),
            )
        watch = tuple(
            progress.lane_identifiers[(ordinal - 1) % len(progress.lane_identifiers)]
            for ordinal in progress.grants
            if ordinal is not None
            and ordinal > state.partitions_processed
            and ordinal not in available
        )
        return continuation(
            progress,
            context,
            records=tuple(records),
            inputs=tuple(inputs),
            outputs=tuple(outputs),
            baseline=baseline,
            watch=watch,
        )

    return StageHandlerRegistry(
        adapters=tuple(
            replace(adapter, initial_stage=initial, initial_resources=())
            if adapter.capability.kind == COLLECT_SEARCH_WORK_KIND
            and adapter.capability.payload_schema_version == COLLECT_SEARCH_PAYLOAD_SCHEMA_VERSION
            else adapter
            for adapter in serial.adapters
        ),
        handlers=(
            *serial.handlers,
            TypedStageHandler(
                kind=_PREPARE, schema_version=1, payload_type=RetainedWorkPayload, handler=prepare
            ),
            TypedStageHandler(
                kind=_LAUNCH, schema_version=1, payload_type=ParallelSearchPhase, handler=launch
            ),
            TypedStageHandler(
                kind=_COLLECT, schema_version=1, payload_type=ParallelSearchPhase, handler=collect
            ),
        ),
    )
