"""Bounded, restart-safe route followups for workspace search refreshes."""

# Reuse the exact read-path travel inputs without changing their evidence identity.
# pyright: reportPrivateUsage=false

from collections.abc import Callable
from typing import cast
from uuid import NAMESPACE_URL, uuid5

from carl.core.composed_projection import (
    ListingObservationCandidate,
    SearchCardCandidate,
    select_composed_field,
)
from carl.core.json import encode_json
from carl.core.models import JsonValue
from carl.core.travel import TravelDestination
from carl.core.travel_locations import listing_travel_destination
from carl.core.travel_refresh import (
    RequestListingRouteRefresh,
    TravelRefreshPayload,
    refresh_listing_route_work,
    travel_destination_identity,
)
from carl.core.work import WorkRequester
from carl.core.worker import AttemptContext, RetryWork
from carl.core.workspace_route_refresh import (
    WORKSPACE_ROUTE_BACKFILL_DELAY_NS,
    WorkspaceRouteBackfillPayload,
    workspace_route_backfill_work,
)
from carl.io.sqlite import Database
from carl.marketplace_projection import _boundary, _records

_BATCH_SIZE = 32
_SAMPLE_SIZE = 20
_REQUESTER_KIND = ("carl", "workspace_refresh", "route")
_BACKFILL_REQUESTER_KIND = ("carl", "workspace_refresh", "route_backfill")


def _identifier(*parts: str) -> str:
    return str(uuid5(NAMESPACE_URL, "\x1f".join(parts)))


def workspace_refresh_route_deduplication_identity(
    workspace_identifier: str, listing_identifier: str, destination_identity: str
) -> tuple[str, ...]:
    """Let concurrent workspace route requests share one active job per destination."""
    return ("workspace_refresh", workspace_identifier, listing_identifier, destination_identity)


type RouteInputs = tuple[TravelDestination, tuple[str, ...]]


async def _route_inputs(
    database: Database, listing_identifiers: tuple[str, ...]
) -> dict[str, RouteInputs]:
    """Read location evidence once per batch, without composing unrelated fields.

    Match the public composed read's history bounds, scalar location policy and
    route provenance. Galleries, analyses and search membership do not determine
    a listing's destination and must not delay route or image intake.
    """
    if not listing_identifiers:
        return {}
    if len(listing_identifiers) > _BATCH_SIZE:
        raise ValueError("Refresh route input batch exceeds its bound")
    facebook = tuple(item for item in listing_identifiers if not item.startswith("ebay:"))
    ebay = tuple(
        item.removeprefix("ebay:") for item in listing_identifiers if item.startswith("ebay:")
    )
    result: dict[str, RouteInputs] = {}
    async with database._connections.reader():
        as_of = await database.current_completion_boundary()
        observations: dict[str, list[ListingObservationCandidate]] = {}
        search_cards: dict[str, list[SearchCardCandidate]] = {}
        if facebook:
            for candidate in await database.facebook_projection_item_observations(
                facebook, as_of_completion_sequence=as_of, maximum_per_listing=100
            ):
                observations.setdefault(candidate.listing_identifier, []).append(candidate)
            for candidate in await database.facebook_projection_search_cards(
                facebook, as_of_completion_sequence=as_of, maximum_per_listing=100
            ):
                search_cards.setdefault(candidate.listing_identifier, []).append(candidate)
        for identifier in facebook:
            items = tuple(observations.get(identifier, ()))
            cards = tuple(search_cards.get(identifier, ()))
            location = select_composed_field(
                "location_text", items, cards, as_of_completion_sequence=as_of
            )
            destination = listing_travel_destination(
                observations=items,
                search_cards=cards,
                label=None if location is None else location.value,
            )
            evidence = [candidate.evidence for candidate in (*items, *cards)]
            if location is not None:
                evidence.append(location.evidence)
            result[identifier] = (
                destination,
                tuple(dict.fromkeys(source.evidence_record_identifier for source in evidence)),
            )
        if ebay:
            result.update(await _ebay_route_inputs(database, ebay, as_of=as_of))
    return result


async def _ebay_route_inputs(
    database: Database, items: tuple[str, ...], *, as_of: int
) -> dict[str, RouteInputs]:
    """Use the eBay projection's acquisition ordering and location-only scalar policy."""
    boundary = await _boundary(database)
    item_field = "json_extract(record.value_json, '$.item_identifier')"
    order = (
        "COALESCE((SELECT acquisition.rowid FROM objects AS acquisition "
        "WHERE acquisition.id=json_extract(record.value_json,'$.acquisition_record_identifier')),"
        "object.rowid) DESC, object.rowid DESC"
    )
    histories = tuple(
        [
            await _records(
                database,
                ("carl", "ebay", kind),
                boundary=boundary,
                as_of=as_of,
                where=f"{item_field} IN (SELECT value FROM json_each(?))",
                parameters=(encode_json(list(items)),),
                limit=101,
                order_by=order,
                partition_by=item_field,
            )
            for kind in ("listing_observation", "search_listing_occurrence")
        ]
    )
    acquisitions = tuple(
        dict.fromkeys(
            acquisition
            for records in histories
            for record in records
            if isinstance(acquisition := record.value.get("acquisition_record_identifier"), str)
        )
    )
    acquisition_rows: dict[str, int] = {}
    if acquisitions:
        async with database._connections.reader() as connection:
            rows = await (
                await connection.execute(
                    "SELECT id,rowid FROM objects WHERE id IN (SELECT value FROM json_each(?))",
                    (encode_json(list(acquisitions)),),
                )
            ).fetchall()
        acquisition_rows = {cast(str, row[0]): cast(int, row[1]) for row in rows}
    result: dict[str, RouteInputs] = {}
    for item in items:
        observations, cards = tuple(
            tuple(
                sorted(
                    (record for record in records if record.value.get("item_identifier") == item),
                    key=lambda record: (
                        acquisition_rows.get(
                            str(record.value.get("acquisition_record_identifier")), record.rowid
                        ),
                        record.rowid,
                    ),
                )
            )
            for records in histories
        )
        usable = tuple(
            record for record in observations if record.value.get("classification") == "detail"
        )
        card = cards[-1:] if cards else ()
        location = next(
            (
                record
                for record in (*reversed(usable), *card)
                if record.value.get("location_text") is not None
            ),
            None,
        )
        destination = listing_travel_destination(
            observations=(),
            search_cards=(),
            label=None if location is None else location.value["location_text"],
        )
        result[f"ebay:{item}"] = destination, (() if location is None else (location.identifier,))
    return result


async def _queue_workspace_route_backfill(
    *,
    database: Database,
    workspace_identifier: str,
    context: AttemptContext,
    new_identifier: Callable[[], str],
    utc_now_ns: Callable[[], int],
) -> str:
    """Route members outside the refreshed run that have no estimate, once per workspace."""
    identifier = _identifier(context.work_item_identifier, "route_backfill")
    # A retried attempt reuses its committed requester edge instead of re-inserting it.
    for _, work_identifier in await database.requested_work_for_requesters(
        requester_kind=_BACKFILL_REQUESTER_KIND, requester_identifiers=(identifier,)
    ):
        return work_identifier
    enqueued = await database.enqueue_work_with_requests(
        workspace_route_backfill_work(
            identifier=identifier,
            payload=WorkspaceRouteBackfillPayload(
                workspace_record_identifier=workspace_identifier,
                request_identifier=identifier,
            ),
            not_before_utc_ns=utc_now_ns() + WORKSPACE_ROUTE_BACKFILL_DELAY_NS,
        ),
        WorkRequester(
            request_identifier=_identifier(identifier, "request"),
            kind=_BACKFILL_REQUESTER_KIND,
            # Not the workspace: the backfill's own route jobs report workspace activity,
            # while its delayed coordinator must not hold workspace status non-idle.
            identifier=identifier,
            context={
                "workspace_record_identifier": workspace_identifier,
                "search_refresh_work_identifier": context.work_item_identifier,
            },
        ),
        event_identifier=new_identifier(),
        enqueued_at_utc_ns=utc_now_ns(),
    )
    return enqueued.work_item_identifier


async def queue_workspace_refresh_routes(
    *,
    database: Database,
    workspace_identifier: str,
    refreshed_search_run_identifier: str,
    listing_identifiers: tuple[str, ...],
    checkpoint: dict[str, JsonValue],
    context: AttemptContext,
    new_identifier: Callable[[], str],
    utc_now_ns: Callable[[], int],
    maximum_items: int | None = None,
) -> RetryWork:
    """Publish a short batch, leaving network work to independent route handlers.

    The selection and requester identities survive retries. Only active route
    jobs share work; a later refresh can retry failed or outdated estimates.
    """

    available_count = len(listing_identifiers)
    listing_identifiers = listing_identifiers[:maximum_items]
    offset = checkpoint.get("route_refresh_offset", 0)
    if not isinstance(offset, int) or not 0 <= offset <= len(listing_identifiers):
        raise ValueError("Invalid workspace refresh route cursor")
    saved_sample = checkpoint.get("route_refresh_work_identifier_sample", [])
    if not isinstance(saved_sample, list):
        raise ValueError("Invalid workspace refresh route work sample")
    sample_values = cast(list[JsonValue], saved_sample)
    if not all(isinstance(value, str) for value in sample_values):
        raise ValueError("Invalid workspace refresh route work sample")
    sample: list[JsonValue] = sample_values[:_SAMPLE_SIZE]
    end = min(offset + _BATCH_SIZE, len(listing_identifiers))
    batch = listing_identifiers[offset:end]
    selections = {
        listing: _identifier(context.work_item_identifier, "route", listing) for listing in batch
    }
    requested: dict[str, list[str]] = {}
    for selection, work in await database.requested_work_for_requesters(
        requester_kind=_REQUESTER_KIND, requester_identifiers=tuple(selections.values())
    ):
        requested.setdefault(selection, []).append(work)
    if any(len(works) > 1 for works in requested.values()):
        raise ValueError("A refresh route selection has multiple work items")
    inputs = await _route_inputs(
        database,
        tuple(listing for listing, selection in selections.items() if selection not in requested),
    )
    for listing_identifier in batch:
        selection = selections[listing_identifier]
        existing = requested.get(selection, ())
        if existing:
            work_identifier = existing[0]
        else:
            destination, sources = inputs[listing_identifier]
            payload = TravelRefreshPayload(
                request=RequestListingRouteRefresh(
                    request_identifier=selection,
                    listing_identifier=listing_identifier,
                    workspace_record_identifier=workspace_identifier,
                ),
                destination=destination,
                destination_identity=travel_destination_identity(destination),
                source_record_identifiers=sources,
            )
            definition = refresh_listing_route_work(payload).model_copy(
                update={
                    "deduplication_identity": workspace_refresh_route_deduplication_identity(
                        workspace_identifier, listing_identifier, payload.destination_identity
                    )
                }
            )
            requester = WorkRequester(
                request_identifier=_identifier(selection, "request"),
                kind=_REQUESTER_KIND,
                identifier=selection,
                parent_work_identifier=context.work_item_identifier,
                context={
                    "search_refresh_work_identifier": context.work_item_identifier,
                    "listing_identifier": listing_identifier,
                },
            )
            # Keep both the selection replay edge and the workspace status edge
            # atomic. Both belong to the refresh for cancellation ownership.
            enqueued = await database.enqueue_work_with_requests(
                definition,
                requester,
                event_identifier=new_identifier(),
                enqueued_at_utc_ns=utc_now_ns(),
                additional_requests=(
                    (
                        requester.model_copy(
                            update={
                                "request_identifier": _identifier(selection, "workspace_request"),
                                "identifier": workspace_identifier,
                            }
                        ),
                        new_identifier(),
                    ),
                ),
            )
            work_identifier = enqueued.work_item_identifier
        if len(sample) < _SAMPLE_SIZE:
            sample.append(work_identifier)
    complete = end == len(listing_identifiers)
    backfill_work_identifier = checkpoint.get("route_backfill_work_identifier")
    if complete and backfill_work_identifier is None:
        backfill_work_identifier = await _queue_workspace_route_backfill(
            database=database,
            workspace_identifier=workspace_identifier,
            context=context,
            new_identifier=new_identifier,
            utc_now_ns=utc_now_ns,
        )
    return RetryWork(
        delay_ns=0,
        reason={"kind": "continue_refresh", "next_stage": "images" if complete else "routes"},
        result={
            **checkpoint,
            "stage": "items_complete" if complete else "queueing_routes",
            "route_refresh_offset": end,
            "route_refresh_queue_complete": complete,
            "route_refresh_work_count": end,
            "route_refresh_available_listing_count": available_count,
            "route_refresh_selected_listing_count": len(listing_identifiers),
            "route_refresh_skipped_listing_count": available_count - len(listing_identifiers),
            "route_refresh_coverage": (
                "Only listings in the refreshed run within maximum_items are queued; "
                "historical-only listings are excluded."
            ),
            "route_refresh_work_identifier_sample": sample,
            "route_backfill_work_identifier": backfill_work_identifier,
            "route_refresh_followup": (
                "Routes run asynchronously as workspace work. Wait for route work to finish "
                "and acquire a fresh review batch before applying travel filters."
            ),
        },
    )
