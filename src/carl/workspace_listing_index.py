"""Deadline- and byte-bounded workspace browsing over retained scalar evidence."""

# This adapter owns the shared snapshot and the application composition boundary.
# pyright: reportPrivateUsage=false

from __future__ import annotations

import base64
import hashlib
import json
from time import monotonic
from typing import Literal, cast

import anyio
import apsw

from carl.core.composed_projection import AnalysisPresenceFilter, composed_listing_matches_filters
from carl.core.json import encode_json
from carl.core.listing_identity import is_listing_identifier
from carl.core.marketplace_search import Marketplace
from carl.core.models import JsonValue
from carl.core.review_errors import ReviewInputError
from carl.core.review_workspace import ListWorkspaceListingsRequest, WorkspaceListingPage
from carl.core.workspace_listing_filters import (
    WorkspaceListingIndexSummary,
    bounded_workspace_listing_scalar,
    workspace_listing_index_summary,
    workspace_listing_matches_text,
)
from carl.core.workspace_price_scope import workspace_price_eligibility, workspace_price_scope
from carl.io.workspace_listing_scan import listing_candidates, listing_parent_runs
from carl.workspace_listing_evidence import workspace_listing_projections
from carl.workspace_listing_protocol import WorkspaceListingApplication

_PREFIX = "workspace-index:"
_CANDIDATE_LIMIT = 500
type _StopReason = Literal[
    "page_full", "candidate_limit", "time_limit", "response_byte_limit", "exhausted"
]


def _decode(value: str | None) -> dict[str, JsonValue] | None:
    if value is None:
        return None
    if not value.startswith(_PREFIX) or len(value) > 2048:
        raise ReviewInputError("Start a fresh workspace scan; this is not a bounded listing cursor")
    try:
        raw = value.removeprefix(_PREFIX)
        result = json.loads(
            base64.b64decode(raw + "=" * (-len(raw) % 4), altchars=b"-_", validate=True)
        )
        if not isinstance(result, dict) or set(result) != {"scope", "as_of", "boundary", "after"}:
            raise ValueError("Invalid cursor fields")
        for key in ("as_of", "boundary"):
            if type(result[key]) is not int or result[key] < 0:
                raise ValueError("Invalid cursor boundary")
        if not isinstance(result["scope"], str) or not isinstance(result["after"], str):
            raise ValueError("Invalid cursor scope")
        if result["after"] and not is_listing_identifier(result["after"]):
            raise ValueError("Invalid cursor listing position")
        return cast("dict[str, JsonValue]", result)
    except (ValueError, UnicodeError) as error:
        raise ReviewInputError("Malformed workspace listing cursor") from error


def _cursor(scope: str, as_of: int, boundary: int, after: str) -> str:
    content = encode_json({"scope": scope, "as_of": as_of, "boundary": boundary, "after": after})
    return _PREFIX + base64.urlsafe_b64encode(content.encode()).decode().rstrip("=")


def _measure(page: WorkspaceListingPage) -> WorkspaceListingPage:
    for _ in range(5):
        size = len(page.model_dump_json().encode())
        if size == page.response_bytes:
            return page
        page = page.model_copy(update={"response_bytes": size})
    return page


async def list_workspace_index(
    application: WorkspaceListingApplication, request: ListWorkspaceListingsRequest
) -> WorkspaceListingPage:
    started = monotonic()
    deadline = started + request.maximum_scan_seconds
    previous = _decode(request.cursor)
    effective_limit = min(_CANDIDATE_LIMIT, request.maximum_candidate_listings_examined)
    selected: list[WorkspaceListingIndexSummary] = []
    examined = 0
    after = "" if previous is None else cast(str, previous["after"])
    reason: _StopReason = "exhausted"
    more = False
    ready = False
    timed_out = False
    scope = ""
    as_of = boundary = 0
    roots: tuple[str, ...] = ()
    runs: tuple[str, ...] = ()
    truncated = False

    def page() -> WorkspaceListingPage:
        return _measure(
            WorkspaceListingPage(
                as_of_completion_sequence=as_of,
                selected_search_run_record_identifier=roots[0],
                included_ancestry_run_count=len(runs),
                older_ancestry_truncated=truncated,
                examined_candidate_listing_count=examined,
                candidate_examination_limit_reached=reason == "candidate_limit",
                listings=tuple(selected),
                next_cursor=_cursor(scope, as_of, boundary, after) if more else None,
                scan_stop_reason=reason,
                elapsed_seconds=round(monotonic() - started, 4),
            )
        )

    with anyio.move_on_after(request.maximum_scan_seconds) as timeout:
        try:
            async with application.database._connections.reader_with_deadline(
                deadline
            ) as connection:
                workspace = await application.get_review_workspace(
                    request.workspace_record_identifier, include_work_history=False
                )
                roots = application._workspace_current_search_runs(workspace)
                if not roots:
                    raise ReviewInputError("The workspace has no completed search track")
                guide = workspace.product_guide_record_identifier
                if request.filters.product_guide_record_identifier not in (None, guide):
                    raise ReviewInputError(
                        "Workspace listing filters cannot select a different guide"
                    )
                filters = request.filters.model_copy(
                    update={"product_guide_record_identifier": guide}
                )
                price_scope = workspace_price_scope(workspace.search_tracks)
                travel_enabled = request.include_travel or filters.travel.active
                origin = await application._travel_origin_identity(enabled=travel_enabled)
                scope = hashlib.sha256(
                    encode_json(
                        {
                            "workspace": workspace.record_identifier,
                            "roots": list(roots),
                            "guide": guide,
                            "filters": filters.model_dump(mode="json"),
                            "price_scope": None
                            if price_scope is None
                            else price_scope.model_dump(mode="json"),
                            "text_query": request.text_query,
                            "location_query": request.location_query,
                            "include_travel": request.include_travel,
                            "origin": origin,
                            "maximum_search_runs": request.maximum_search_runs,
                        }
                    ).encode()
                ).hexdigest()
                if previous is not None and previous["scope"] != scope:
                    raise ReviewInputError(
                        "Workspace listing cursor belongs to different filters, routes or search tracks"
                    )
                current_as_of = await application.database.current_completion_boundary()
                row = await (
                    await connection.execute("SELECT coalesce(max(rowid),0) FROM objects")
                ).fetchone()
                assert row is not None
                current_boundary = cast(int, row[0])
                as_of = current_as_of if previous is None else cast(int, previous["as_of"])
                boundary = current_boundary if previous is None else cast(int, previous["boundary"])
                if as_of > current_as_of or boundary > current_boundary:
                    raise ReviewInputError("Workspace listing cursor lies beyond retained evidence")
                lineages: dict[str, tuple[str, ...]] = {}
                parents = await listing_parent_runs(
                    application.database, as_of=as_of, boundary=boundary
                )
                for root in roots:
                    chain: list[str] = []
                    current: str | None = root
                    while current is not None and current not in chain:
                        chain.append(current)
                        if len(chain) > request.maximum_search_runs:
                            truncated = True
                            break
                        current = parents.get(current)
                    lineages[root] = tuple(chain[: request.maximum_search_runs])
                # Admit every current track before spending the shared ancestry
                # budget on older runs from any one track.
                collected: dict[str, None] = {}
                for depth in range(max(len(ancestry) for ancestry in lineages.values())):
                    for ancestry in lineages.values():
                        if depth < len(ancestry):
                            collected[ancestry[depth]] = None
                truncated |= len(collected) > request.maximum_search_runs
                runs = tuple(collected)[: request.maximum_search_runs]
                if not runs:
                    raise ReviewInputError("Workspace has no retained search scope")
                price_lineages = {
                    track.track_identifier: lineages.get(
                        track.current_search_run_record_identifier or "", ()
                    )
                    for track in workspace.search_tracks
                }
                ready = True
                more = True
                candidates = await listing_candidates(
                    application.database,
                    runs,
                    boundary=boundary,
                    after_identifier=after,
                    limit=effective_limit + 1,
                    text_query=request.text_query,
                    location_query=request.location_query,
                )
                has_lookahead = len(candidates) > effective_limit
                more = has_lookahead
                candidates = candidates[:effective_limit]
                position = 0
                include_analysis = filters.analysis is not AnalysisPresenceFilter.ANY
                while position < len(candidates):
                    if monotonic() >= deadline:
                        reason, more = "time_limit", True
                        break
                    count = min(20, request.page_size - len(selected), len(candidates) - position)
                    chunk = candidates[position : position + count]
                    projections = await workspace_listing_projections(
                        application,
                        tuple(item[0] for item in chunk),
                        runs=runs,
                        as_of_completion_sequence=as_of,
                        maximum_object_rowid=boundary,
                        product_guide_record_identifier=guide,
                        include_analysis=include_analysis,
                        include_travel=travel_enabled,
                    )
                    examined += len(chunk)
                    stop = False
                    for projection, (identifier, membership) in zip(
                        projections, chunk, strict=True
                    ):
                        matches = workspace_listing_matches_text(
                            title=None if projection.title is None else projection.title.value,
                            location=None
                            if projection.location is None
                            else projection.location.value,
                            condition=None
                            if projection.condition is None
                            else projection.condition.value,
                            text_query=request.text_query,
                            location_query=request.location_query,
                        ) and composed_listing_matches_filters(
                            projection,
                            filters,
                            matching_analysis_present=bool(projection.analyses)
                            or projection.analyses_truncated,
                        )
                        allowed, warnings = workspace_price_eligibility(
                            None if projection.price is None else projection.price.value,
                            marketplace=Marketplace.EBAY
                            if identifier.startswith("ebay:")
                            else Marketplace.FACEBOOK,
                            membership_runs=membership,
                            scope=price_scope,
                            lineages=price_lineages,
                        )
                        if not matches or not allowed:
                            after = identifier
                            continue
                        summary = workspace_listing_index_summary(
                            projection, include_preview_images=request.include_preview_images
                        ).model_copy(
                            update={
                                "projection_revision_sha256": None,
                                "analysis_available": (
                                    bool(projection.analyses) or projection.analyses_truncated
                                )
                                if include_analysis
                                else None,
                                "referenced_image_count": None,
                                "saved_image_count": None,
                                "description_available": True
                                if projection.description is not None
                                else None,
                                "seller_available": True if projection.seller is not None else None,
                                "warnings": tuple(dict.fromkeys((*projection.warnings, *warnings)))[
                                    :3
                                ],
                            }
                        )
                        summary = WorkspaceListingIndexSummary.model_validate(
                            summary.model_dump(mode="python")
                        )
                        selected.append(summary)
                        old_after = after
                        after = identifier
                        reason, more = "response_byte_limit", True
                        if page().response_bytes > request.response_byte_budget - 128:
                            if len(selected) == 1:
                                compact = summary.model_dump(mode="python")
                                compact.update(
                                    preview_image_url=None,
                                    shipping=None,
                                    last_sale=None,
                                    condition=None,
                                    warnings=(),
                                )
                                compact["truncated_fields"] = tuple(
                                    dict.fromkeys(
                                        (
                                            *summary.truncated_fields,
                                            "preview_image_url",
                                            "shipping",
                                            "last_sale",
                                            "condition",
                                            "warnings",
                                        )
                                    )
                                )
                                for name in ("title", "price", "location"):
                                    compact[name], changed = bounded_workspace_listing_scalar(
                                        compact[name], byte_limit=128
                                    )
                                    if changed:
                                        compact["truncated_fields"] = (
                                            *compact["truncated_fields"],
                                            name,
                                        )
                                selected[-1] = WorkspaceListingIndexSummary.model_validate(compact)
                                if page().response_bytes > request.response_byte_budget:
                                    raise ReviewInputError(
                                        "Response byte budget is too small for one listing; increase response_byte_budget"
                                    )
                            else:
                                selected.pop()
                                after = old_after
                                stop = True
                                break
                        if len(selected) >= request.page_size:
                            more = has_lookahead or identifier != candidates[-1][0]
                            reason = "page_full" if more else "exhausted"
                            stop = True
                            break
                    position += len(chunk)
                    if stop:
                        break
                else:
                    more = has_lookahead
                    reason = "candidate_limit" if more else "exhausted"
        except (apsw.InterruptError, apsw.BusyError):
            if monotonic() < deadline:
                raise
            timed_out = True
    if timeout.cancel_called or timed_out:
        if not ready:
            raise ReviewInputError(
                "Workspace listing time limit reached before the scan was ready; retry with a larger maximum_scan_seconds (at most 30)"
            )
        reason, more = "time_limit", True
    return page()
