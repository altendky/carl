"""Resolve explicit workspace members without imposing a workspace-wide scan limit."""

# These reads join the caller's retained-evidence snapshot.
# pyright: reportPrivateUsage=false

from __future__ import annotations

from collections import deque

from carl.core.composed_projection import (
    SearchComparisonCoverage,
    SearchMembershipOccurrenceCandidate,
    SearchMembershipProjection,
    SearchRunCandidate,
    classify_search_comparison_coverage,
)
from carl.core.json import encode_json
from carl.io.sqlite import Database, _facebook_search_publication_event, _integer
from carl.io.workspace_listing_scan import listing_parent_runs


def _observed_time(
    retained: list[SearchMembershipOccurrenceCandidate], run_identifier: str, *, latest: bool
) -> str | None:
    matching = [
        item
        for item in retained
        if item.search_run_record_identifier == run_identifier and item.observed_at_utc is not None
    ]
    if not matching:
        return None
    occurrence = (max if latest else min)(
        matching,
        key=lambda item: (item.acquisition_completion_sequence, item.occurrence_record_identifier),
    )
    return occurrence.observed_at_utc


async def _selected_occurrences(
    database: Database,
    selected: tuple[str, ...],
    runs: tuple[tuple[str, str], ...],
    *,
    as_of: int,
) -> tuple[SearchMembershipOccurrenceCandidate, ...]:
    """Seek selected listing histories, rather than enumerating each run's cards."""
    requested_runs = [
        {"record_identifier": identifier, "internal_identifier": internal}
        for identifier, internal in runs
    ]
    async with database._connections.reader() as connection:
        rows = await (
            await connection.execute(
                f"""WITH requested_runs AS MATERIALIZED (
                    SELECT json_extract(value,'$.record_identifier') AS record_identifier,
                           json_extract(value,'$.internal_identifier') AS internal_identifier
                    FROM json_each(?)
                ), eligible_runs AS MATERIALIZED (
                    SELECT run.id,requested.internal_identifier,completed.sequence
                    FROM requested_runs AS requested
                    JOIN objects AS run ON run.id=requested.record_identifier
                    JOIN operations AS operation ON operation.id=run.created_by_operation_id
                    JOIN work_operations AS owner ON owner.operation_id=operation.id
                    JOIN work_events AS completed ON completed.work_item_id=owner.work_item_id
                      AND {_facebook_search_publication_event("operation", "completed", run_identifier="run.id")}
                      AND completed.sequence<=?
                    WHERE run.kind_parts_json='["carl","facebook","search_run"]'
                ), ranked AS (
                    SELECT CAST(listing.value AS TEXT) AS listing_identifier,
                           occurrence.object_id,run.id,run.sequence,
                           row_number() OVER (
                             PARTITION BY listing.value,run.id
                             ORDER BY CAST(json_extract(occurrence.value_json,'$.page_ordinal') AS INTEGER),
                                      CAST(json_extract(occurrence.value_json,'$.edge_index') AS INTEGER),
                                      occurrence.object_id
                           ) AS rank
                    FROM json_each(?) AS listing
                    CROSS JOIN records AS occurrence INDEXED BY records_search_occurrence_listing
                      ON json_extract(occurrence.value_json,'$.listing_identifier')=+listing.value
                    JOIN objects AS evidence ON evidence.id=occurrence.object_id
                    JOIN eligible_runs AS run ON run.internal_identifier=
                        json_extract(occurrence.value_json,'$.search_run_identifier')
                    WHERE json_extract(occurrence.value_json,'$.listing_identifier') IS NOT NULL
                      AND json_extract(occurrence.value_json,'$.search_run_identifier') IS NOT NULL
                      AND evidence.kind_parts_json='["carl","facebook","search_listing_occurrence"]'
                )
                SELECT listing_identifier,object_id,id,sequence FROM ranked WHERE rank=1""",
                (encode_json(requested_runs), as_of, encode_json(list(selected))),
            )
        ).fetchall()
    return tuple(
        SearchMembershipOccurrenceCandidate(
            listing_identifier=str(row[0]),
            occurrence_record_identifier=str(row[1]),
            search_run_record_identifier=str(row[2]),
            search_run_completion_sequence=_integer(row[3]),
            acquisition_completion_sequence=_integer(row[3]),
            observed_at_utc=None,
        )
        for row in rows
    )


async def partition_workspace_runs(
    database: Database, runs: tuple[str, ...]
) -> tuple[tuple[tuple[str, str], ...], tuple[str, ...]]:
    """Read source identities and internal Facebook IDs, never full run payloads."""
    if not runs:
        return (), ()
    async with database._connections.reader() as connection:
        rows = await (
            await connection.execute(
                """SELECT object.id,object.kind_parts_json,
                          json_extract(record.value_json,'$.search_run_identifier')
                   FROM json_each(?) AS requested
                   JOIN objects AS object ON object.id=requested.value
                   JOIN records AS record ON record.object_id=object.id""",
                (encode_json(list(runs)),),
            )
        ).fetchall()
    headers = {str(row[0]): (str(row[1]), row[2]) for row in rows}
    facebook: list[tuple[str, str]] = []
    ebay: list[str] = []
    for identifier in runs:
        if identifier not in headers:
            raise KeyError(identifier)
        kind, internal = headers[identifier]
        if kind == '["carl","facebook","search_run"]' and isinstance(internal, str):
            facebook.append((identifier, internal))
        elif kind == '["carl","ebay","search_run"]':
            ebay.append(identifier)
        else:
            raise ValueError("Workspace scope requires completed concrete search runs")
    return tuple(facebook), tuple(ebay)


async def expand_workspace_run_ancestry(
    database: Database,
    roots: tuple[str, ...],
    *,
    as_of: int,
    boundary: int,
    parents: dict[str, str] | None = None,
) -> tuple[str, ...]:
    """Expand concrete current roots breadth-first with one ancestry graph read.

    This expands run identities only. Callers must separately bound the number
    of listing IDs they enumerate or hydrate. Repeated ancestors are visited once.
    A supplied parent graph must have been read at these same evidence boundaries.
    """
    if as_of < 0 or boundary < 0:
        raise ValueError("Workspace ancestry boundaries must not be negative")
    if not roots:
        return ()
    await partition_workspace_runs(database, roots)
    async with database._connections.reader() as connection:
        invalid = await (
            await connection.execute(
                "SELECT id FROM objects WHERE id IN (SELECT value FROM json_each(?)) AND rowid>? LIMIT 1",
                (encode_json(list(roots)), boundary),
            )
        ).fetchone()
    if invalid is not None:
        raise ValueError("Search scope source lies after the cursor snapshot")
    if parents is None:
        parents = await listing_parent_runs(database, as_of=as_of, boundary=boundary)
    pending = deque(roots)
    seen: set[str] = set()
    runs: list[str] = []
    while pending:
        run = pending.popleft()
        if run in seen:
            continue
        seen.add(run)
        runs.append(run)
        if run in parents:
            pending.append(parents[run])
    return tuple(runs)


async def selected_facebook_memberships(
    database: Database,
    roots: tuple[str, ...],
    runs: tuple[tuple[str, str], ...],
    listing_identifiers: tuple[str, ...],
    *,
    as_of: int,
) -> dict[str, SearchMembershipProjection]:
    """Summarize full active ancestry for selected IDs in bounded source batches.

    Only a few run descriptors used by the scalar membership summary are loaded;
    no unbounded SearchAncestrySelection or workspace candidate set is composed.
    """
    if not listing_identifiers or not runs:
        return {}
    occurrences: dict[str, list[SearchMembershipOccurrenceCandidate]] = {}
    for first in range(0, len(listing_identifiers), 100):
        selected = listing_identifiers[first : first + 100]
        for start in range(0, len(runs), 100):
            for occurrence in await _selected_occurrences(
                database, selected, runs[start : start + 100], as_of=as_of
            ):
                occurrences.setdefault(occurrence.listing_identifier, []).append(occurrence)
    if not occurrences:
        return {}
    selected_run = await database.facebook_projection_search_run(
        runs[0][0], as_of_completion_sequence=as_of
    )
    descriptors: dict[str, SearchRunCandidate] = {selected_run.record_identifier: selected_run}
    coverage = classify_search_comparison_coverage(selected_run.stopping_reason)
    multiple_lineages = len(roots) > 1
    result: dict[str, SearchMembershipProjection] = {}
    for identifier, retained in occurrences.items():
        ordered = sorted(
            retained,
            key=lambda item: (
                item.search_run_completion_sequence,
                item.search_run_record_identifier,
            ),
        )
        first_seen, last_seen = ordered[0], ordered[-1]

        last_identifier = last_seen.search_run_record_identifier
        if last_identifier not in descriptors:
            descriptors[last_identifier] = await database.facebook_projection_search_run(
                last_identifier, as_of_completion_sequence=as_of
            )
        last_run = descriptors[last_identifier]
        scope_changed = (
            selected_run.search_scope_sha256 is not None
            and last_run.search_scope_sha256 is not None
            and selected_run.search_scope_sha256 != last_run.search_scope_sha256
        )
        result[identifier] = SearchMembershipProjection(
            lineage_root_search_run_record_identifier=None if multiple_lineages else runs[-1][0],
            selected_search_run_record_identifier=selected_run.record_identifier,
            oldest_included_search_run_record_identifier=runs[-1][0],
            included_ancestry_run_count=len(runs),
            older_ancestry_truncated=False,
            first_seen_search_run_record_identifier=first_seen.search_run_record_identifier,
            last_seen_search_run_record_identifier=last_identifier,
            first_seen_at_utc=_observed_time(
                retained, first_seen.search_run_record_identifier, latest=False
            ),
            last_seen_at_utc=_observed_time(retained, last_identifier, latest=True),
            seen_in_selected_run=any(
                item.search_run_record_identifier == selected_run.record_identifier
                for item in retained
            ),
            seen_run_count=len({item.search_run_record_identifier for item in retained}),
            selected_run_stopping_reason=None
            if selected_run.stopping_reason is None
            else selected_run.stopping_reason.value,
            comparison_coverage=coverage,
            absence_comparison_valid=coverage is SearchComparisonCoverage.COMPLETE
            and not scope_changed,
            warnings=tuple(
                warning
                for present, warning in (
                    (multiple_lineages, "multiple_search_lineages"),
                    (scope_changed, "search_scope_changed"),
                )
                if present
            ),
        )
    return result
