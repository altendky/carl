"""Prepare bounded route inputs before atomically queuing independent route jobs."""

# The mutation adapter owns snapshot, provenance and queue publication boundaries.
# pyright: reportPrivateUsage=false

from collections.abc import Callable
from datetime import UTC, datetime
from hashlib import sha256
from time import monotonic
from typing import Protocol, cast
from uuid import NAMESPACE_URL, UUID, uuid5

import anyio
import apsw

from carl.core.fair_scheduling import SchedulingContext, SchedulingServiceClass
from carl.core.json import encode_json
from carl.core.models import CodeProvenance, JsonValue, NamedInput, NamedOutput, RecordDraft
from carl.core.review_errors import ReviewInputError
from carl.core.review_workspace import ReviewBatch
from carl.core.travel import TravelService, travel_estimate_is_current
from carl.core.travel_refresh import (
    RequestListingRouteRefresh,
    TravelEstimateRecord,
    TravelRefreshPayload,
    refresh_listing_route_work,
    travel_destination_identity,
)
from carl.core.work import WorkRequester
from carl.core.workspace_route_refresh import (
    WORKSPACE_ROUTE_REFRESH_CURSOR_PREFIX,
    WORKSPACE_ROUTE_REFRESH_RECEIPT_KIND,
    RequestWorkspaceRouteRefresh,
    WorkspaceRouteRefreshReceipt,
    WorkspaceRouteRefreshResult,
    workspace_route_refresh_component,
    workspace_route_refresh_receipt_identifier,
)
from carl.io.provenance import process_invocation
from carl.io.selected_workspace_scope import expand_workspace_run_ancestry
from carl.io.sqlite import Database
from carl.refresh_route_workers import (
    _route_inputs,
    workspace_refresh_route_deduplication_identity,
)
from carl.workspace_listing_evidence import workspace_listing_projections
from carl.workspace_listing_protocol import WorkspaceListingApplication


class WorkspaceRouteRefreshApplication(WorkspaceListingApplication, Protocol):
    @property
    def travel_service(self) -> TravelService | None: ...

    @property
    def new_identifier(self) -> Callable[[], str]: ...

    @property
    def utc_now_ns(self) -> Callable[[], int]: ...

    async def get_review_batch(self, record_identifier: str) -> ReviewBatch: ...

    async def _code_provenance(self) -> CodeProvenance: ...


async def _receipt(database: Database, identifier: str) -> WorkspaceRouteRefreshReceipt | None:
    try:
        kind, version, value = await database.get_record(identifier)
    except KeyError:
        return None
    if kind != WORKSPACE_ROUTE_REFRESH_RECEIPT_KIND or version != 1:
        raise ReviewInputError("The route refresh receipt identifier is occupied")
    return WorkspaceRouteRefreshReceipt.model_validate_json(encode_json(value))


async def _members(
    database: Database, runs: tuple[str, ...], *, boundary: int, after: str, limit: int
) -> tuple[str, ...]:
    """Seek a bounded membership page across every retained ancestor run."""
    async with database._connections.reader() as connection:
        rows = await (
            await connection.execute(
                """WITH requested_runs AS MATERIALIZED (
                    SELECT run.id,run.kind_parts_json,
                           json_extract(record.value_json,'$.search_run_identifier') AS internal_id
                    FROM json_each(?) AS requested
                    CROSS JOIN objects AS run INDEXED BY sqlite_autoindex_objects_1
                      ON run.id=requested.value AND run.rowid<=?
                    CROSS JOIN records AS record INDEXED BY sqlite_autoindex_records_1
                      ON record.object_id=run.id
                ), members AS (
                    SELECT CAST(json_extract(occurrence.value_json,'$.listing_identifier') AS TEXT) AS id
                    FROM requested_runs AS run
                    CROSS JOIN records AS occurrence INDEXED BY records_search_occurrence_run_position
                      ON json_extract(occurrence.value_json,'$.search_run_identifier')=+run.internal_id
                    CROSS JOIN objects AS object INDEXED BY sqlite_autoindex_objects_1
                      ON object.id=occurrence.object_id AND object.rowid<=?
                    WHERE run.kind_parts_json='["carl","facebook","search_run"]'
                      AND json_extract(occurrence.value_json,'$.listing_identifier') IS NOT NULL
                      AND json_extract(occurrence.value_json,'$.search_run_identifier') IS NOT NULL
                      AND object.kind_parts_json='["carl","facebook","search_listing_occurrence"]'
                      AND CAST(json_extract(occurrence.value_json,'$.listing_identifier') AS TEXT)>?
                    UNION
                    SELECT 'ebay:' || json_extract(occurrence.value_json,'$.item_identifier')
                    FROM requested_runs AS run
                    CROSS JOIN records AS occurrence INDEXED BY records_marketplace_source_run
                      ON json_extract(occurrence.value_json,'$.search_run_record_identifier')=+run.id
                    CROSS JOIN objects AS object INDEXED BY sqlite_autoindex_objects_1
                      ON object.id=occurrence.object_id AND object.rowid<=?
                    WHERE run.kind_parts_json='["carl","ebay","search_run"]'
                      AND json_extract(occurrence.value_json,'$.item_identifier') IS NOT NULL
                      AND object.kind_parts_json='["carl","ebay","search_listing_occurrence"]'
                      AND ('ebay:' || json_extract(occurrence.value_json,'$.item_identifier'))>?
                ) SELECT id FROM members ORDER BY id LIMIT ?""",
                (encode_json(list(runs)), boundary, boundary, after, boundary, after, limit),
            )
        ).fetchall()
    return tuple(str(row[0]) for row in rows)


def _request_identity(
    request: RequestWorkspaceRouteRefresh, *, exclude: set[str] | None = None
) -> dict[str, JsonValue]:
    """Keep replay and cursor hashes stable for requests that leave newer fields at defaults."""
    value = request.model_dump(mode="json", exclude=exclude)
    if request.include_expired:
        del value["include_expired"]
    return value


def _utc(value: int) -> str:
    return datetime.fromtimestamp(value / 1_000_000_000, UTC).isoformat()


async def request_workspace_route_refresh(
    application: WorkspaceRouteRefreshApplication,
    request: RequestWorkspaceRouteRefresh,
    *,
    service_class: SchedulingServiceClass = SchedulingServiceClass.INTERACTIVE,
    share_search_refresh_routes: bool = False,
) -> WorkspaceRouteRefreshResult:
    """Queue one resumable page, without provider calls or review/claim mutations."""
    database = application.database
    receipt_identifier = workspace_route_refresh_receipt_identifier(request.request_identifier)
    request_sha = sha256(encode_json(_request_identity(request)).encode()).hexdigest()

    def replay(stored: WorkspaceRouteRefreshReceipt) -> WorkspaceRouteRefreshResult:
        if stored.request_sha256 != request_sha:
            raise ReviewInputError(
                "Route refresh request identifier was already used for different inputs"
            )
        return stored.result

    existing = await _receipt(database, receipt_identifier)
    if existing is not None:
        return replay(existing)
    if application.travel_service is None:
        raise ReviewInputError("Routing service is not configured")
    scope_sha = sha256(
        encode_json(
            _request_identity(
                request,
                exclude={"request_identifier", "cursor", "page_size", "maximum_scan_seconds"},
            )
        ).encode()
    ).hexdigest()
    previous = None
    if request.cursor is not None:
        if not request.cursor.startswith(WORKSPACE_ROUTE_REFRESH_CURSOR_PREFIX):
            raise ReviewInputError("Invalid workspace route refresh cursor")
        identifier = request.cursor.removeprefix(WORKSPACE_ROUTE_REFRESH_CURSOR_PREFIX)
        try:
            _ = UUID(identifier)
        except ValueError as error:
            raise ReviewInputError("Invalid workspace route refresh cursor") from error
        previous = await _receipt(database, identifier)
        if previous is None or not previous.result.has_more:
            raise ReviewInputError("Workspace route refresh cursor is missing or exhausted")
        if previous.scope_sha256 != scope_sha:
            raise ReviewInputError("Workspace route refresh cursor belongs to a different scope")
    started = monotonic()
    started_ns = application.utc_now_ns()
    deadline = started + request.maximum_scan_seconds
    try:
        with anyio.fail_after(request.maximum_scan_seconds):
            async with database._connections.reader_with_deadline(deadline) as connection:
                workspace = await application.get_review_workspace(
                    request.workspace_record_identifier, include_work_history=False
                )
                now_as_of = await database.current_completion_boundary()
                row = await (
                    await connection.execute("SELECT coalesce(max(rowid),0) FROM objects")
                ).fetchone()
                assert row is not None
                now_boundary = cast(int, row[0])
                as_of = now_as_of if previous is None else previous.as_of_completion_sequence
                boundary = now_boundary if previous is None else previous.maximum_object_rowid
                roots = application._workspace_current_search_runs(workspace)
                runs = (
                    await expand_workspace_run_ancestry(
                        database, roots, as_of=as_of, boundary=boundary
                    )
                    if previous is None and request.batch_record_identifier is None
                    else ()
                    if previous is None
                    else previous.search_run_record_identifiers
                )
                after = "" if previous is None else previous.after_listing_identifier
                if request.batch_record_identifier is not None:
                    batch = await application.get_review_batch(request.batch_record_identifier)
                    if batch.workspace_record_identifier != request.workspace_record_identifier:
                        raise ReviewInputError("Review batch belongs to a different workspace")
                    candidates = tuple(
                        sorted(
                            item.projection.listing_identifier
                            for item in batch.items
                            if item.projection.listing_identifier > after
                        )
                    )[: request.page_size + 1]
                else:
                    if not runs:
                        raise ReviewInputError("The workspace has no completed active search track")
                    candidates = await _members(
                        database, runs, boundary=boundary, after=after, limit=request.page_size + 1
                    )
                more = len(candidates) > request.page_size
                candidates = candidates[: request.page_size]
                matching: list[str] = []
                for offset in range(0, len(candidates), 20):
                    for projection in await workspace_listing_projections(
                        application,
                        candidates[offset : offset + 20],
                        runs=runs,
                        as_of_completion_sequence=now_as_of,
                        maximum_object_rowid=now_boundary,
                        product_guide_record_identifier=workspace.product_guide_record_identifier,
                    ):
                        if projection.status.value in request.statuses:
                            matching.append(projection.listing_identifier)
                inputs = {}
                for offset in range(0, len(matching), 32):
                    inputs.update(
                        await _route_inputs(database, tuple(matching[offset : offset + 32]))
                    )
                origin = await application.travel_service.cached_origin_identity()
                retained = (
                    await database.latest_travel_estimate_records(
                        matching,
                        origin_identity=origin,
                        destination_identities={
                            identifier: travel_destination_identity(value[0])
                            for identifier, value in inputs.items()
                        },
                        as_of_completion_sequence=now_as_of,
                    )
                    if origin is not None and request.only_missing_or_expired
                    else {}
                )
                selected = tuple(
                    identifier
                    for identifier in matching
                    if identifier not in retained
                    or (
                        request.include_expired
                        and not travel_estimate_is_current(
                            TravelEstimateRecord.model_validate(retained[identifier][1]).estimate,
                            now_utc_ns=application.utc_now_ns(),
                        )
                    )
                )
    except (TimeoutError, apsw.InterruptError, apsw.BusyError) as error:
        if isinstance(error, TimeoutError) or monotonic() >= deadline:
            raise ReviewInputError(
                "Workspace route scan time limit reached; no work queued. Increase maximum_scan_seconds (at most 30)."
            ) from error
        raise
    payloads = tuple(
        TravelRefreshPayload(
            request=RequestListingRouteRefresh(
                request_identifier=str(
                    uuid5(
                        NAMESPACE_URL,
                        f"carl:workspace-route:{request.request_identifier}:{identifier}",
                    )
                ),
                listing_identifier=identifier,
                workspace_record_identifier=request.workspace_record_identifier,
            ),
            destination=inputs[identifier][0],
            destination_identity=travel_destination_identity(inputs[identifier][0]),
            source_record_identifiers=inputs[identifier][1],
        )
        for identifier in selected
    )
    provenance = await application._code_provenance()
    invocation = process_invocation()
    async with database.transaction():
        existing = await _receipt(database, receipt_identifier)
        if existing is not None:
            return replay(existing)
        work = tuple(
            [
                await database.enqueue_work(
                    # A background backfill shares an active search refresh route job.
                    refresh_listing_route_work(payload).model_copy(
                        update={
                            "deduplication_identity": workspace_refresh_route_deduplication_identity(
                                request.workspace_record_identifier,
                                payload.request.listing_identifier,
                                payload.destination_identity,
                            )
                        }
                    )
                    if share_search_refresh_routes
                    else refresh_listing_route_work(payload),
                    WorkRequester(
                        request_identifier=application.new_identifier(),
                        kind=("carl", "workspace", "route_refresh"),
                        identifier=request.workspace_record_identifier,
                        scheduling=SchedulingContext(
                            root_request_identifier=receipt_identifier,
                            workspace_identifier=request.workspace_record_identifier,
                            service_class=service_class,
                        ),
                        context={
                            "request_identifier": request.request_identifier,
                            "listing_identifier": payload.request.listing_identifier,
                        },
                    ),
                    event_identifier=application.new_identifier(),
                    enqueued_at_utc_ns=application.utc_now_ns(),
                )
                for payload in payloads
            ]
        )
        result = WorkspaceRouteRefreshResult(
            workspace_record_identifier=request.workspace_record_identifier,
            batch_record_identifier=request.batch_record_identifier,
            examined_listing_count=len(candidates),
            matching_status_count=len(matching),
            skipped_status_count=len(candidates) - len(matching),
            skipped_current_estimate_count=len(matching) - len(selected),
            requested_listing_count=len(selected),
            created_work_count=sum(item.created for item in work),
            work_identifiers=tuple(item.work_item_identifier for item in work),
            listing_identifiers=selected,
            next_cursor=WORKSPACE_ROUTE_REFRESH_CURSOR_PREFIX + receipt_identifier
            if more
            else None,
            cached_origin_available=origin is not None,
        )
        receipt = WorkspaceRouteRefreshReceipt(
            request_sha256=request_sha,
            scope_sha256=scope_sha,
            as_of_completion_sequence=as_of,
            maximum_object_rowid=boundary,
            search_run_record_identifiers=runs,
            after_listing_identifier=candidates[-1] if candidates else after,
            result=result,
        )
        sources = tuple(
            dict.fromkeys(
                source for payload in payloads for source in payload.source_record_identifiers
            )
        )
        ended_ns = application.utc_now_ns()
        await database.publish_records_operation(
            component=workspace_route_refresh_component(),
            operation_identifier=application.new_identifier(),
            records=(
                RecordDraft(
                    identifier=receipt_identifier,
                    kind=WORKSPACE_ROUTE_REFRESH_RECEIPT_KIND,
                    schema_version=1,
                    value=receipt.model_dump(mode="json"),
                ),
            ),
            inputs=(
                NamedInput(
                    name=("workspace",), object_identifier=request.workspace_record_identifier
                ),
                *(
                    (
                        NamedInput(
                            name=("review_batch",),
                            object_identifier=request.batch_record_identifier,
                        ),
                    )
                    if request.batch_record_identifier is not None
                    else ()
                ),
                *(
                    NamedInput(name=("location", str(index)), object_identifier=source)
                    for index, source in enumerate(sources)
                ),
            ),
            outputs=(
                NamedOutput(name=("route_refresh_receipt",), object_identifier=receipt_identifier),
            ),
            provenance=provenance,
            invocation=invocation,
            started_at_utc=_utc(started_ns),
            ended_at_utc=_utc(ended_ns),
            duration_ns=max(0, int((monotonic() - started) * 1_000_000_000)),
            result=result.model_dump(mode="json"),
        )
    return result
