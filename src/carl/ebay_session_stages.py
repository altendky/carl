"""eBay searches and item pages on pooled sessions, with durable HTTP/CPU continuations.

Each request borrows a session and returns it. Later pages ask for the same one back.
"""

# The legacy adapters provide the same pure publication and retry policies.
# pyright: reportPrivateUsage=false

import logging
import sqlite3
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from time import perf_counter_ns, time_ns
from typing import Literal, cast

from pydantic import Field, model_validator

from carl.core.configuration import EbayItemConfiguration, EbaySearchConfiguration
from carl.core.ebay import (
    COLLECT_EBAY_SEARCH_PAYLOAD_SCHEMA_VERSION,
    COLLECT_EBAY_SEARCH_WORK_KIND,
    EBAY_SEARCH_FAILURE_KINDS,
    LEGACY_COLLECT_EBAY_SEARCH_PAYLOAD_SCHEMA_VERSION,
    CollectEbaySearchPayload,
    EbaySearchRequest,
    ebay_homepage_plan,
    ebay_search_plan,
)
from carl.core.ebay_items import (
    COLLECT_EBAY_ITEM_WORK_KIND,
    CollectEbayItemPayload,
    EbayItemRequest,
    EbayItemResponseKind,
    ebay_item_plan,
)
from carl.core.ebay_navigation import ebay_fetch_plan, ebay_pagination_token, is_ebay_search_url
from carl.core.ebay_search_support import (
    UnsupportedEbaySearchMode,
    require_supported_ebay_search_acquisition,
)
from carl.core.http import RequestPlan
from carl.core.json import encode_json
from carl.core.models import JsonValue, NamedInput, NamedOutput, RecordDraft, StrictModel
from carl.core.resources import ResourceRequest
from carl.core.session_pool import ExchangeRef, LeasePriority, LeaseRequest
from carl.core.site_profiles import Assessment, PageKind, Verdict
from carl.core.stages import (
    StageAttemptContext,
    StageDefinition,
    StageWaitKind,
    WaitWork,
    initial_work_stage,
)
from carl.core.work import WorkCapability, WorkDefinition
from carl.core.worker import RetryWork, TerminalFailureWork
from carl.ebay import (
    COLLECT_EBAY_SEARCH,
    RUN_EBAY_SEARCH_WORK,
    _attempt_summary,
    _terminal_response,
    build_ebay_component_registry,
    build_search_document_draft,
    build_search_extraction_draft,
    build_search_finalization_draft,
)
from carl.ebay_item_workers import (
    EbayItemWorkerDependencies,
    _failure,
    _item_response,
    build_ebay_item_worker_registry,
    complete_item_collection,
    prepare_item_collection,
)
from carl.ebay_workers import (
    EbaySearchWorkerDependencies,
    search_acquisition_failure_work,
    search_result_work,
)
from carl.io.configuration import ConfigurationFailure
from carl.io.decodo_pool import PooledStacks
from carl.io.http_checkpoints import HttpCheckpoint, checkpoint_acquisition, restore_acquisition
from carl.io.httpx import (
    Acquisition,
    AcquisitionFailure,
    RouteConfigurationFailure,
    completed_capture_after_close_failure,
)
from carl.io.network_activity import acquire_for_network_activity, network_activity_definition
from carl.io.paths import CarlDirectories
from carl.io.proton import ProtonSessionManager
from carl.io.resource_permits import run_cpu
from carl.io.session_pool import (
    ChannelMemo,
    Exchange,
    PreparedRequest,
    SessionPool,
    SessionUnavailable,
)
from carl.io.session_screening import EXIT_SCREENING, homepage_setup
from carl.io.sqlite import Database
from carl.io.stage_publication import ChildOperationDraft, StageHandlerResult, StagePublication
from carl.io.stage_workers import StageHandlerRegistry, TypedStageHandler, WorkStageAdapter

_PREPARE = ("carl", "ebay", "stage", "resident", "prepare")
_CAPTURE = ("carl", "ebay", "stage", "resident", "capture")
_PROCESS = ("carl", "ebay", "stage", "resident", "process")
_PROGRESS = ("carl", "ebay", "session_stage_progress")
# The stage kinds keep their recorded names. Nothing here owns a resident any more.
EBAY_CAPTURE_STAGE_KIND = _CAPTURE
EBAY_PAGE_WORK_KINDS = frozenset({COLLECT_EBAY_SEARCH_WORK_KIND, COLLECT_EBAY_ITEM_WORK_KIND})
# Each one already tried many exits, with a pause between.
_MAXIMUM_FAILED_HUNTS = 3
_LOGGER = logging.getLogger(__name__)


@dataclass(slots=True)
class _Pagination:
    """Private to one session: lets it fetch the next page as eBay's own script does."""

    token: str
    previous_url: str


@dataclass(frozen=True, slots=True)
class EbaySessionStageDependencies:
    database: Database
    directories: CarlDirectories
    new_identifier: Callable[[], str]
    proton_manager: ProtonSessionManager
    stacks: PooledStacks
    # Replace the configured policies, for tests.
    search_policy: EbaySearchConfiguration | None = None
    item_policy: EbayItemConfiguration | None = None
    fetch_pagination: bool | None = None
    maximum_wait_seconds: float = 120
    utc_now_ns: Callable[[], int] = time_ns


class SessionProgress(StrictModel):
    search: CollectEbaySearchPayload | None = None
    item: CollectEbayItemPayload | None = None
    network_path: tuple[str, ...]
    search_policy: EbaySearchConfiguration
    item_policy: EbayItemConfiguration
    retry_scope: Literal["stack", "independent_session"]
    fetch_pagination: bool = False
    run_identifier: str
    phase: Literal["homepage", "page", "item"]
    homepage_attempt: int = Field(default=0, ge=0, le=20)
    page_attempt: int = Field(default=0, ge=0, le=20)
    page_number: int = Field(default=1, ge=1, le=20)
    homepage: dict[str, JsonValue] | None = None
    home_attempts: tuple[dict[str, JsonValue], ...] = ()
    pages: tuple[dict[str, JsonValue], ...] = ()
    page_attempts: tuple[dict[str, JsonValue], ...] = ()
    item_acquisitions: tuple[str, ...] = ()
    previous_item_acquisitions: tuple[str, ...] = ()
    previous_item_request_attempts: int = Field(default=0, ge=0, le=20)
    acquisition_identifier: str | None = None
    acquisition_summary: dict[str, JsonValue] | None = None
    pagination: dict[str, JsonValue] | None = None
    # Retained so that work recorded before sessions were pooled can still be read.
    bootstrap: bool = False
    # The pool's opaque name for the session and request that supplied the last page.
    channel: str | None = None
    exchange: int | None = None
    # Wall-clock seconds. Keeps the job's place in line across separate waits.
    waiting_since: float | None = None
    failed_hunts: int = Field(default=0, ge=0)

    @model_validator(mode="after")
    def bounds(self) -> "SessionProgress":
        if (self.search is None) == (self.item is None):
            raise ValueError("eBay progress requires exactly one work payload")
        if (self.item is not None) != (self.phase == "item"):
            raise ValueError("eBay phase and work payload disagree")
        if any(
            len(values) > 20
            for values in (
                self.pages,
                self.page_attempts,
                self.home_attempts,
                self.item_acquisitions,
            )
        ):
            raise ValueError("eBay session progress exceeds its request bound")
        if len(self.model_dump_json().encode()) > 16 * 1024 * 1024:
            raise ValueError("eBay session progress exceeds its record bound")
        return self


class SessionPhasePayload(StrictModel):
    progress_identifier: str
    checkpoint_identifier: str | None = None


class _Envelope(StrictModel):
    work_kind: tuple[str, ...]
    payload_schema_version: int
    payload: JsonValue


async def _load(
    deps: EbaySessionStageDependencies, payload: SessionPhasePayload
) -> SessionProgress:
    kind, schema, value = await deps.database.get_record(payload.progress_identifier)
    if kind != _PROGRESS or schema != 1:
        raise ValueError("Not an eBay session progress record")
    return SessionProgress.model_validate_json(encode_json(value))


def _item_dependencies(deps: EbaySessionStageDependencies) -> EbayItemWorkerDependencies:
    return EbayItemWorkerDependencies(
        database=deps.database,
        directories=deps.directories,
        new_identifier=deps.new_identifier,
        proton_manager=deps.proton_manager,
        item_policy=deps.item_policy,
    )


def _search_dependencies(deps: EbaySessionStageDependencies) -> EbaySearchWorkerDependencies:
    return EbaySearchWorkerDependencies(
        deps.database, deps.directories, deps.new_identifier, utc_now_ns=deps.utc_now_ns
    )


def _work_request(progress: SessionProgress) -> EbaySearchRequest | EbayItemRequest:
    if progress.search is not None:
        return progress.search.request
    assert progress.item is not None
    return progress.item.request


def _pagination_key(progress: SessionProgress) -> str:
    return f"ebay_pagination:{progress.run_identifier}"


_SEARCH_VERDICTS = {
    "usable_results": Verdict.TYPICAL,
    "empty_results": Verdict.TYPICAL,
    "challenge": Verdict.CHALLENGED,
}
_ITEM_VERDICTS = {
    EbayItemResponseKind.DETAIL: Verdict.TYPICAL,
    EbayItemResponseKind.UNAVAILABLE: Verdict.TYPICAL,
    EbayItemResponseKind.CHALLENGE: Verdict.CHALLENGED,
}


async def _report(
    deps: EbaySessionStageDependencies, progress: SessionProgress, verdict: Verdict | None
) -> SessionPool | None:
    """Tell the pool what full parsing found, which its quick look could not always say."""

    if progress.channel is None or progress.exchange is None:
        return None
    try:
        stack = await deps.stacks.stack(_work_request(progress).stack_identifier)
        if verdict is not None:
            await stack.pool.report(
                ExchangeRef(progress.channel, progress.exchange),
                Assessment(verdict=verdict, assessor="ebay_stages"),
            )
    except (sqlite3.Error, ConfigurationFailure) as error:
        # The page is already paid for. A lost opinion must not cost it.
        _LOGGER.warning("Reporting an eBay response failed: %s", type(error).__name__)
        return None
    return stack.pool


def _next(
    deps: EbaySessionStageDependencies,
    context: StageAttemptContext,
    progress: SessionProgress,
    phase: tuple[str, ...],
    *,
    checkpoint: HttpCheckpoint | None = None,
    records: tuple[RecordDraft, ...] = (),
    outputs: tuple[NamedOutput, ...] = (),
    child_bodies: bool = False,
    not_before_utc_ns: int = 0,
) -> WaitWork:
    progress = SessionProgress.model_validate_json(progress.model_dump_json())
    identifier = deps.new_identifier()
    activity = None
    if phase == _CAPTURE:
        activity = network_activity_definition(
            identifier=deps.new_identifier(),
            kind=(
                "carl",
                "ebay",
                "network_activity",
                "item_page" if progress.phase == "item" else "search_page",
            ),
            operation_identifier=context.operation_identifier,
            network_session_identifier=progress.run_identifier,
            network_path=progress.network_path,
            ordinal=progress.page_attempt + 1 if progress.item else len(progress.pages) + 1,
            attempt=progress.page_attempt + 1,
        )
    return WaitWork(
        continuation=StageDefinition(
            identifier=deps.new_identifier(),
            work_item_identifier=context.work_item_identifier,
            operation_identifier=context.operation_identifier,
            kind=phase,
            payload=SessionPhasePayload(
                progress_identifier=identifier,
                checkpoint_identifier=None if checkpoint is None else checkpoint.record_identifier,
            ).model_dump(mode="json"),
            resources=(ResourceRequest(name="http" if phase == _CAPTURE else "cpu"),),
            not_before_utc_ns=not_before_utc_ns,
            # Set only on work that started before sessions were pooled.
            resident_session_identifier=context.resident_session_identifier,
            network_activity=activity,
            checkpoint_inputs=(NamedInput(name=("progress",), object_identifier=identifier),)
            + (
                ()
                if checkpoint is None
                else (
                    NamedInput(
                        name=("http_checkpoint",), object_identifier=checkpoint.record_identifier
                    ),
                )
            ),
        ),
        wait_kind=StageWaitKind.TIME if not_before_utc_ns else StageWaitKind.RESOURCE,
        records=(
            *records,
            *(() if checkpoint is None else checkpoint.records),
            RecordDraft(
                identifier=identifier,
                kind=_PROGRESS,
                schema_version=1,
                value=progress.model_dump(mode="json"),
            ),
        ),
        artifacts=() if checkpoint is None or child_bodies else checkpoint.artifacts,
        outputs=(
            *outputs,
            *(
                ()
                if checkpoint is None
                else tuple(
                    output
                    for output in checkpoint.outputs
                    if not child_bodies or output.object_identifier == checkpoint.record_identifier
                )
            ),
            NamedOutput(name=("session_progress", identifier), object_identifier=identifier),
        ),
        result={"state": "collecting", "progress_record_identifier": identifier},
    )


def _checkpoint_failure(error: Exception) -> TerminalFailureWork:
    return TerminalFailureWork(
        error={"kind": "ebay_checkpoint_failure", "exception_type": type(error).__name__},
        result={"state": "checkpoint_failed"},
    )


def _plan(progress: SessionProgress, pagination: _Pagination | None) -> RequestPlan:
    if progress.item is not None:
        return ebay_item_plan(progress.item.request, network_path=progress.network_path)
    assert progress.search is not None
    if progress.page_number > 1 and pagination is not None:
        return ebay_fetch_plan(
            progress.search.request,
            network_path=progress.network_path,
            page_number=progress.page_number,
            token=pagination.token,
            referer=pagination.previous_url,
        )
    return ebay_search_plan(
        progress.search.request,
        network_path=progress.network_path,
        page_number=progress.page_number,
    )


class _SpendNextAttempt(Exception):
    """An interrupted dispatch used this attempt. Continue with the next one."""


async def _capture_page(
    deps: EbaySessionStageDependencies,
    context: StageAttemptContext,
    progress: SessionProgress,
    charge: Callable[[], Awaitable[None]],
    planned: Callable[[RequestPlan], None],
) -> tuple[Exchange, dict[str, JsonValue]]:
    """Borrow a session for one page. `charge` runs just before the page is requested."""

    stack = await deps.stacks.stack(_work_request(progress).stack_identifier)

    def build(memo: ChannelMemo) -> PreparedRequest:
        plan = _plan(progress, memo.get(_pagination_key(progress)))
        planned(plan)
        return PreparedRequest(plan)

    async with stack.pool.lease(
        LeaseRequest(
            site="ebay",
            page=PageKind.ITEM if progress.item is not None else PageKind.SEARCH,
            exits=stack.exits,
            transport=stack.transport,
            work="pages",
            # Item pages usually fill in history. Someone may be waiting for a search.
            priority=(
                LeasePriority.BACKGROUND if progress.item is not None else LeasePriority.INTERACTIVE
            ),
            prefer=progress.channel,
        ),
        setup=homepage_setup(
            ebay_homepage_plan(network_path=progress.network_path), screening=EXIT_SCREENING
        ),
        maximum_wait_seconds=deps.maximum_wait_seconds,
        waiting_since=progress.waiting_since,
    ) as lease:
        exchange: Exchange | None = None

        async def send() -> Acquisition:
            nonlocal exchange
            exchange = await lease.capture(build, deps.new_identifier, before_send=charge)
            return exchange.acquisition

        assert context.network_admission is not None
        try:
            acquisition = await acquire_for_network_activity(send(), context.network_admission)
        except AcquisitionFailure as error:
            error.result["session_pool"] = lease.provenance()
            raise
        assert exchange is not None
        provenance = {
            **lease.provenance(),
            "exchange": exchange.ref.ordinal,
            "verdict": exchange.assessment.verdict.value,
            "assessor": exchange.assessment.assessor,
        }
        acquisition.record["session_pool"] = provenance
        return exchange, provenance


def _wait_for_session(
    deps: EbaySessionStageDependencies,
    context: StageAttemptContext,
    progress: SessionProgress,
    error: SessionUnavailable,
) -> WaitWork:
    """Give the wait back to the scheduler, or give up when the site refuses every exit."""

    hunting = "screening_limit" in error.reasons
    failed_hunts = progress.failed_hunts + hunting
    if failed_hunts >= _MAXIMUM_FAILED_HUNTS:
        raise AcquisitionFailure(
            "No usable eBay session could be found",
            result={
                "stopping_condition": "session_unavailable",
                "failure_phase": "session_selection",
                "session_pool": {
                    "reasons": list(error.reasons),
                    "hunt": error.hunt,
                    "failed_hunts": failed_hunts,
                },
            },
        )
    return _next(
        deps,
        context,
        progress.model_copy(update={"failed_hunts": failed_hunts}),
        _CAPTURE,
        not_before_utc_ns=0 if error.retry_at is None else int(error.retry_at * 1_000_000_000),
    )


def build_ebay_session_stage_registry(deps: EbaySessionStageDependencies) -> StageHandlerRegistry:
    async def prepare(payload: _Envelope, context: StageAttemptContext) -> StageHandlerResult:
        try:
            search = (
                CollectEbaySearchPayload.model_validate_json(encode_json(payload.payload))
                if payload.work_kind == COLLECT_EBAY_SEARCH_WORK_KIND
                else None
            )
            item = (
                CollectEbayItemPayload.model_validate_json(encode_json(payload.payload))
                if payload.work_kind == COLLECT_EBAY_ITEM_WORK_KIND
                else None
            )
            if search is not None:
                require_supported_ebay_search_acquisition(search.request)
                if context.retry_attempt(search.retry_attempt_offset) < 1:
                    return TerminalFailureWork(
                        error={"kind": "invalid_retry_attempt_offset"},
                        result={"state": "configuration_failed"},
                    )
            previous: tuple[str, ...] = ()
            previous_requests = 0
            if item is not None:
                prepared = await prepare_item_collection(item, context, _item_dependencies(deps))
                if not isinstance(prepared, tuple):
                    return prepared
                previous = prepared
                previous_requests = await deps.database.retained_ebay_item_request_attempts(
                    context.work_item_identifier,
                    before_attempt=context.attempt,
                    retry_budget_start_attempt=context.retry_budget_start_attempt,
                )
            request = search.request if search else item.request if item else None
            if request is None:
                raise ValueError("Unknown eBay work kind")
            stack = await deps.stacks.stack(request.stack_identifier)
            fetch = (
                stack.fetch_pagination if deps.fetch_pagination is None else deps.fetch_pagination
            )
            search_policy = deps.search_policy or stack.ebay_search
            item_policy = deps.item_policy or stack.ebay_item
            if item is not None and previous_requests >= item_policy.maximum_page_attempts:
                return TerminalFailureWork(
                    error={
                        "kind": "ebay_item_attempts_exhausted",
                        "maximum_attempts": item_policy.maximum_page_attempts,
                    },
                    result={
                        "state": "terminal_failure",
                        "acquisition_record_identifiers": list(previous),
                        "request_attempts": previous_requests,
                    },
                )
            progress = SessionProgress(
                search=search,
                item=item,
                network_path=stack.network_path,
                search_policy=search_policy,
                item_policy=item_policy,
                retry_scope=stack.retry_scope,
                fetch_pagination=fetch,
                run_identifier=deps.new_identifier(),
                phase="page" if search else "item",
                waiting_since=deps.utc_now_ns() / 1_000_000_000,
                item_acquisitions=previous,
                previous_item_acquisitions=previous,
                previous_item_request_attempts=previous_requests,
                page_attempt=previous_requests if item else 0,
                pagination={"mode": "document", "fetch_pages": 0} if fetch and search else None,
            )
            records: tuple[RecordDraft, ...] = ()
            outputs: tuple[NamedOutput, ...] = ()
            if search is not None:
                binding = deps.new_identifier()
                records = (
                    RecordDraft(
                        identifier=binding,
                        kind=("carl", "ebay", "search_attempt"),
                        schema_version=1,
                        value={
                            "work_identifier": context.work_item_identifier,
                            "attempt": context.attempt,
                            "search_run_record_identifier": progress.run_identifier,
                        },
                    ),
                )
                outputs = (NamedOutput(name=("search", "attempt"), object_identifier=binding),)
            return _next(deps, context, progress, _CAPTURE, records=records, outputs=outputs)
        except (
            ConfigurationFailure,
            RouteConfigurationFailure,
            UnsupportedEbaySearchMode,
        ) as error:
            return TerminalFailureWork(
                error={"kind": "configuration_failure", "type": type(error).__name__},
                result={"state": "configuration_failed"},
            )

    async def capture(
        payload: SessionPhasePayload, context: StageAttemptContext
    ) -> StageHandlerResult:
        # `plan` is set once the request may have been sent.
        plan: RequestPlan | None = None
        prepared_plan: RequestPlan | None = None
        started, started_utc = perf_counter_ns(), datetime.now(UTC).isoformat()
        try:
            progress = await _load(deps, payload)
        except (KeyError, ValueError, OSError) as error:
            return _checkpoint_failure(error)
        try:
            if progress.phase == "homepage":
                # Recorded before pooled sessions visited the homepage themselves.
                progress = progress.model_copy(update={"phase": "page"})
            offset = progress.previous_item_request_attempts if progress.item else 0
            maximum = (
                progress.item_policy.maximum_page_attempts - offset
                if progress.item
                else progress.search_policy.maximum_page_attempts
            )
            identity = (
                ("ebay", "item") if progress.item else ("ebay", "page", str(progress.page_number))
            )

            async def charge_page() -> None:
                nonlocal plan, progress, started, started_utc
                charge = (
                    await deps.database.charge_stage_request(
                        context,
                        request_identity=identity,
                        maximum_attempts=maximum,
                        now_utc_ns=deps.utc_now_ns(),
                    )
                    if maximum > 0
                    else None
                )
                progress = progress.model_copy(
                    update={
                        "page_attempt": offset + (maximum if charge is None else charge.ordinal)
                    }
                )
                started, started_utc = perf_counter_ns(), datetime.now(UTC).isoformat()
                if charge is not None and not charge.newly_charged and charge.ordinal < maximum:
                    # Recovery conservatively consumes the interrupted dispatch.
                    # A new phase can spend the next recorded policy attempt; it
                    # must retain this operation and never reset the page budget.
                    raise _SpendNextAttempt
                if charge is None or not charge.newly_charged:
                    raise AcquisitionFailure(
                        "A previous dispatch has exhausted this request's durable budget",
                        result={
                            "stopping_condition": "transport_failure",
                            "failure_phase": "uncertain_previous_dispatch",
                            "request_identity": list(identity),
                        },
                    )
                plan = prepared_plan

            def planned(value: RequestPlan) -> None:
                nonlocal prepared_plan
                prepared_plan = value

            try:
                exchange, _ = await _capture_page(deps, context, progress, charge_page, planned)
                acquisition = exchange.acquisition
                progress = progress.model_copy(
                    update={
                        "channel": exchange.ref.channel,
                        "exchange": exchange.ref.ordinal,
                        "failed_hunts": 0,
                    }
                )
            except _SpendNextAttempt:
                return _next(deps, context, progress, _CAPTURE)
            except SessionUnavailable as error:
                if error.permanent:
                    raise RouteConfigurationFailure("no_permitted_exit_group") from error
                return _wait_for_session(deps, context, progress, error)
            except AcquisitionFailure as error:
                retained = (
                    None
                    if plan is None
                    else completed_capture_after_close_failure(error, plan=plan)
                )
                if retained is None:
                    raise
                acquisition = retained
            assert plan is not None
        except (
            AcquisitionFailure,
            ConfigurationFailure,
            RouteConfigurationFailure,
            TimeoutError,
        ) as error:
            if isinstance(error, TimeoutError):
                error = AcquisitionFailure(
                    "eBay transport timed out",
                    result={
                        "stopping_condition": "transport_failure",
                        "exception_type": "TimeoutError",
                    },
                )
            if progress.search is None:
                outcome = _failure(
                    error,
                    context,
                    inputs=tuple(
                        NamedInput(name=("previous_acquisition", str(i)), object_identifier=value)
                        for i, value in enumerate(progress.item_acquisitions)
                    ),
                )
                if not isinstance(error, AcquisitionFailure):
                    return outcome
                try:
                    checkpoint = await checkpoint_acquisition(
                        Acquisition(error.result, error.bodies),
                        data_directory=deps.database.path.parent,
                        new_identifier=deps.new_identifier,
                    )
                except (OSError, ValueError) as failure:
                    return _checkpoint_failure(failure)
                assert isinstance(outcome.result, dict)
                return outcome.model_copy(
                    update={
                        "records": checkpoint.records,
                        "artifacts": checkpoint.artifacts,
                        "outputs": checkpoint.outputs,
                        "result": {
                            **outcome.result,
                            "acquisition_record_identifiers": list(progress.item_acquisitions),
                            "request_attempts": progress.page_attempt,
                        },
                    }
                )
            if not isinstance(error, AcquisitionFailure):
                return TerminalFailureWork(
                    error={"kind": "configuration_failure", "type": type(error).__name__},
                    result={"state": "configuration_failed"},
                )
            error.result.update(
                {
                    "retry_scope": progress.retry_scope,
                    "homepage_acquisition": progress.homepage,
                    "homepage_attempts": [] if progress.homepage else list(progress.home_attempts),
                    "search_page_attempts": [
                        *[
                            attempt
                            for page in progress.pages
                            for attempt in cast(list[JsonValue], page["attempts"])
                        ],
                        *progress.page_attempts,
                    ],
                }
            )
            outcome = search_acquisition_failure_work(
                progress.search, context, _search_dependencies(deps), error
            )
            if plan is None:
                return outcome
            try:
                checkpoint = await checkpoint_acquisition(
                    Acquisition(error.result, error.bodies),
                    data_directory=deps.database.path.parent,
                    new_identifier=deps.new_identifier,
                )
            except (OSError, ValueError) as failure:
                return _checkpoint_failure(failure)
            operation_identifier, acquisition_identifier = (
                deps.new_identifier(),
                deps.new_identifier(),
            )
            failed_record = RecordDraft(
                identifier=acquisition_identifier,
                kind=("carl", "http", "acquisition"),
                schema_version=1,
                value={
                    **error.result,
                    "operation_identifier": operation_identifier,
                    "purpose": "ebay_search_page",
                    "ebay_search_request": progress.search.request.model_dump(mode="json"),
                    "acquisition_stack_identifier": progress.search.request.stack_identifier,
                    "page_number": progress.page_number,
                    "page_ordinal": len(progress.pages) + 1,
                    "request_attempt": progress.page_attempt,
                    "search_run_record_identifier": progress.run_identifier,
                },
            )
            child = ChildOperationDraft(
                identifier=operation_identifier,
                component=build_ebay_component_registry().require(COLLECT_EBAY_SEARCH),
                configuration={"request_plan": plan.as_json()},
                inputs=(),
                records=(failed_record,),
                artifacts=checkpoint.artifacts,
                outputs=(
                    NamedOutput(name=("acquisition",), object_identifier=acquisition_identifier),
                    *(
                        output
                        for output in checkpoint.outputs
                        if output.object_identifier != checkpoint.record_identifier
                    ),
                ),
                result={
                    "acquisition_record_identifier": acquisition_identifier,
                    "acquisition": error.result,
                },
                started_at_utc=started_utc,
                ended_at_utc=datetime.now(UTC).isoformat(),
                duration_ns=perf_counter_ns() - started,
                error={
                    "type": "AcquisitionFailure",
                    "failure_phase": error.result.get("failure_phase"),
                },
            )
            return StagePublication(
                outcome.model_copy(
                    update={
                        "records": checkpoint.records,
                        "artifacts": (),
                        "outputs": tuple(
                            output
                            for output in checkpoint.outputs
                            if output.object_identifier == checkpoint.record_identifier
                        ),
                        "inputs": (
                            *outcome.inputs,
                            NamedInput(
                                name=("failed_acquisition",),
                                object_identifier=acquisition_identifier,
                            ),
                        ),
                    }
                ),
                (child,),
            )
        try:
            checkpoint = await checkpoint_acquisition(
                acquisition,
                data_directory=deps.database.path.parent,
                new_identifier=deps.new_identifier,
            )
            if progress.search is not None:
                child, summary = build_search_document_draft(
                    acquisition=acquisition,
                    request=progress.search.request,
                    plan=plan,
                    page_number=progress.page_number,
                    page_ordinal=len(progress.pages) + 1,
                    search_run_identifier=progress.run_identifier,
                    operation_identifier=deps.new_identifier(),
                    new_identifier=deps.new_identifier,
                    started_at_utc=started_utc,
                    ended_at_utc=datetime.now(UTC).isoformat(),
                    duration_ns=perf_counter_ns() - started,
                    artifacts=checkpoint.artifacts,
                    request_attempt=progress.page_attempt,
                )
                updated = {
                    "acquisition_identifier": summary["acquisition_record_identifier"],
                    "acquisition_summary": summary,
                }
                if progress.pagination is not None and any(
                    header.name.lower() == b"x-pl-config" for header in plan.headers
                ):
                    updated["pagination"] = {
                        **progress.pagination,
                        "mode": "fetch",
                        "fetch_pages": int(progress.pagination["fetch_pages"]) + 1,
                    }
                elif progress.fetch_pagination and progress.page_number > 1:
                    updated["pagination"] = {
                        "fallback_reason": "session_changed",
                        **(progress.pagination or {}),
                    }
                outcome = _next(
                    deps,
                    context,
                    progress.model_copy(update=updated),
                    _PROCESS,
                    checkpoint=checkpoint,
                    child_bodies=True,
                )
                return StagePublication(outcome, (child,))
            assert progress.item is not None
            identifier = deps.new_identifier()
            identifiers = (*progress.item_acquisitions, identifier)
            record = RecordDraft(
                identifier=identifier,
                kind=("carl", "http", "acquisition"),
                schema_version=1,
                value={
                    **acquisition.record,
                    "purpose": "ebay_item",
                    "ebay_item_request": progress.item.request.model_dump(mode="json"),
                    "request_attempt": progress.page_attempt,
                    "collection_policy": progress.item_policy.model_dump(mode="json"),
                },
            )
            return _next(
                deps,
                context,
                progress.model_copy(
                    update={"item_acquisitions": identifiers, "acquisition_identifier": identifier}
                ),
                _PROCESS,
                checkpoint=checkpoint,
                records=(record,),
                outputs=(
                    NamedOutput(
                        name=("request_attempt", str(progress.page_attempt), "acquisition"),
                        object_identifier=identifier,
                    ),
                ),
            )
        except (ValueError, OSError) as error:
            # Retrying this local failure would buy an already-completed body.
            return _checkpoint_failure(error)

    async def process(
        payload: SessionPhasePayload, context: StageAttemptContext
    ) -> StageHandlerResult:
        try:
            progress = await _load(deps, payload)
            if payload.checkpoint_identifier is None:
                raise ValueError("Missing HTTP checkpoint")
            acquisition = await restore_acquisition(deps.database, payload.checkpoint_identifier)
            if progress.item is not None:
                extracted = await run_cpu(_item_response, acquisition, progress.item.request)
                blocked = (
                    extracted is not None
                    and extracted.classification == EbayItemResponseKind.CHALLENGE
                )
                await _report(
                    deps,
                    progress,
                    None if extracted is None else _ITEM_VERDICTS.get(extracted.classification),
                )
                if blocked and progress.page_attempt < progress.item_policy.maximum_page_attempts:
                    return _next(deps, context, progress, _CAPTURE)
                outcome = complete_item_collection(
                    progress.item,
                    context,
                    _item_dependencies(deps),
                    list(progress.item_acquisitions),
                    extracted,
                    blocked,
                    progress.item_policy,
                    inputs=tuple(
                        NamedInput(name=("previous_acquisition", str(i)), object_identifier=value)
                        for i, value in enumerate(progress.previous_item_acquisitions)
                    ),
                )
                result = outcome.result
                assert isinstance(result, dict)
                result = {**result, "request_attempts": progress.page_attempt}
                if (
                    isinstance(outcome, RetryWork)
                    and progress.page_attempt >= progress.item_policy.maximum_page_attempts
                ):
                    reason = outcome.reason
                    assert isinstance(reason, dict)
                    return TerminalFailureWork(
                        inputs=outcome.inputs,
                        error={**reason, "policy_attempt": progress.page_attempt},
                        result={**result, "state": "terminal_failure"},
                    )
                return outcome.model_copy(update={"result": result})
            assert progress.search is not None and progress.acquisition_summary is not None
            summary = progress.acquisition_summary
            if progress.phase == "homepage":
                attempts = (
                    *progress.home_attempts,
                    _attempt_summary(summary, progress.homepage_attempt),
                )
                progress = progress.model_copy(
                    update={
                        "home_attempts": attempts,
                        "homepage": {**summary, "attempts": list(attempts)},
                    }
                )
                return _next(
                    deps,
                    context,
                    progress.model_copy(update={"phase": "page", "bootstrap": False}),
                    _CAPTURE,
                )
            response = _terminal_response(acquisition.record)
            body = response.get("body")
            body_identifier = body.get("artifact_id") if isinstance(body, dict) else None
            retained_body = next(
                (body for body in acquisition.bodies if body.identifier == body_identifier), None
            )
            if retained_body is None or not isinstance(progress.acquisition_identifier, str):
                raise ValueError("Missing terminal search body")
            metadata = await deps.database.get_external_artifact_metadata(retained_body.identifier)
            if metadata is None:
                raise ValueError("Missing external search body metadata")
            _, _, acquisition_value = await deps.database.get_record(
                progress.acquisition_identifier
            )
            if not isinstance(acquisition_value, dict):
                raise ValueError("Malformed search acquisition")
            child, extracted, html = await build_search_extraction_draft(
                acquisition_value=acquisition_value,
                acquisition_identifier=progress.acquisition_identifier,
                body_identifier=retained_body.identifier,
                body_metadata=metadata,
                stored_body=retained_body.content,
                request=progress.search.request,
                search_run_identifier=progress.run_identifier,
                page_number=progress.page_number,
                page_ordinal=len(progress.pages) + 1,
                operation_identifier=deps.new_identifier(),
                new_identifier=deps.new_identifier,
                started_at_utc=datetime.now(UTC).isoformat(),
                started_monotonic_ns=perf_counter_ns(),
            )
            page = {**summary, **extracted}
            attempts = (*progress.page_attempts, _attempt_summary(page, progress.page_attempt))
            classification = page.get("response_classification")
            kind = classification.get("kind") if isinstance(classification, dict) else None
            pool = await _report(deps, progress, _SEARCH_VERDICTS.get(str(kind)))
            memo = None if pool is None or progress.channel is None else pool.memo(progress.channel)
            if (
                kind == "challenge" or page.get("http_status") in {403, 429}
            ) and progress.page_attempt < progress.search_policy.maximum_page_attempts:
                return StagePublication(
                    _next(
                        deps,
                        context,
                        progress.model_copy(update={"page_attempts": attempts}),
                        _CAPTURE,
                    ),
                    (child,),
                )
            page["attempts"] = list(attempts)
            pages = (*progress.pages, page)
            next_page = page.get("next_page_number")
            stop: str | None = None
            if kind in {"empty_results", "challenge", "error_page", "http_error"}:
                stop = str(kind)
            elif kind != "usable_results":
                stop = "unrecognized_response"
            elif len(pages) >= progress.search.request.maximum_pages:
                stop = "maximum_pages"
            elif next_page is None:
                stop = "no_next_page"
            elif type(next_page) is not int or next_page != progress.page_number + 1:
                stop = "invalid_next_page"
            if stop is None:
                pagination = progress.pagination
                if progress.fetch_pagination and memo is not None:
                    assert pagination is not None
                    key = _pagination_key(progress)
                    current: _Pagination | None = memo.pop(key, None)
                    url = acquisition.record.get("effective_url")
                    if not isinstance(url, str) or not is_ebay_search_url(url):
                        pagination = {
                            **pagination,
                            "fallback_reason": "previous_page_not_ebay_search",
                        }
                    elif current is not None:
                        memo[key] = _Pagination(current.token, url)
                    elif len(pages) == 1:
                        try:
                            memo[key] = _Pagination(ebay_pagination_token(html), url)
                        except ValueError as error:
                            pagination = {**pagination, "fallback_reason": str(error)}
                return StagePublication(
                    _next(
                        deps,
                        context,
                        progress.model_copy(
                            update={
                                "pages": pages,
                                "page_number": next_page,
                                "page_attempt": 0,
                                "page_attempts": (),
                                "pagination": pagination,
                            }
                        ),
                        _CAPTURE,
                    ),
                    (child,),
                )
            if memo is not None:
                memo.pop(_pagination_key(progress), None)
            finalized, final_summary = build_search_finalization_draft(
                request=progress.search.request,
                search_run_identifier=progress.run_identifier,
                pages=pages,
                stopping_reason=stop,
                new_identifier=deps.new_identifier,
                policy=progress.search_policy,
                homepage_acquisition=progress.homepage,
                pagination=progress.pagination,
            )
            first = pages[0]
            result: dict[str, JsonValue] = {
                "state": "response_failed"
                if kind in EBAY_SEARCH_FAILURE_KINDS or stop == "invalid_next_page"
                else "completed",
                "acquisition_operation_identifier": first["acquisition_operation_identifier"],
                "acquisition_record_identifier": first["acquisition_record_identifier"],
                "acquisition_record_identifiers": [
                    page["acquisition_record_identifier"] for page in pages
                ],
                "extraction_record_identifier": first["extraction_record_identifier"],
                "extraction_record_identifiers": [
                    page["extraction_record_identifier"] for page in pages
                ],
                "response_classification": pages[-1]["response_classification"],
                "homepage_acquisition": progress.homepage,
                "retry_scope": progress.retry_scope,
                **final_summary,
            }
            return StagePublication(
                search_result_work(progress.search, context, _search_dependencies(deps), result),
                (child, finalized),
            )
        except (ValueError, KeyError, OSError) as error:
            return _checkpoint_failure(error)

    def initial(work: WorkDefinition, identifier: str, operation: str) -> StageDefinition:
        return initial_work_stage(
            work,
            identifier=identifier,
            operation_identifier=operation,
            kind=_PREPARE,
            resources=(ResourceRequest(name="cpu"),),
        )

    item_component = build_ebay_item_worker_registry(_item_dependencies(deps)).handlers[0].component
    return StageHandlerRegistry(
        adapters=(
            *tuple(
                WorkStageAdapter(
                    WorkCapability(
                        kind=COLLECT_EBAY_SEARCH_WORK_KIND, payload_schema_version=schema
                    ),
                    build_ebay_component_registry().require(RUN_EBAY_SEARCH_WORK),
                    initial,
                )
                for schema in (
                    LEGACY_COLLECT_EBAY_SEARCH_PAYLOAD_SCHEMA_VERSION,
                    COLLECT_EBAY_SEARCH_PAYLOAD_SCHEMA_VERSION,
                )
            ),
            WorkStageAdapter(
                WorkCapability(kind=COLLECT_EBAY_ITEM_WORK_KIND, payload_schema_version=1),
                item_component,
                initial,
            ),
        ),
        handlers=(
            TypedStageHandler(_PREPARE, 1, _Envelope, prepare),
            TypedStageHandler(_CAPTURE, 1, SessionPhasePayload, capture),
            TypedStageHandler(_PROCESS, 1, SessionPhasePayload, process),
        ),
    )
