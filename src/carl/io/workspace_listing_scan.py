"""Bounded scalar membership reads for workspace browsing continuations."""

# The browsing query shares the task's snapshot and deadline-owned reader.
# pyright: reportPrivateUsage=false

from __future__ import annotations

import json
import re

from carl.core.json import encode_json
from carl.core.listing_identity import is_listing_identifier
from carl.io.sqlite import Database


def _tokens(query: str | None) -> tuple[str, ...]:
    # SQLite lower() does not implement Unicode case folding. Unicode queries
    # therefore receive only the final composed-value check in Python.
    if query is None:
        return ()
    if len(query) > 200:
        raise ValueError("Workspace browsing queries must not exceed two hundred characters")
    if not query.isascii():
        return ()
    return tuple(dict.fromkeys(re.findall(r"[a-z0-9]+", query.lower())))


def _preselection(tokens: tuple[str, ...]) -> tuple[str, tuple[str, ...]]:
    """Conservatively accept candidates whose evidence may contain every token.

    Match the broad JSON envelope rather than imposing field/extraction policy
    here. A source title and location may come from different records, so the
    two filters are separate predicates. Composed browsing values are always
    rechecked by the caller before a row is returned.
    """
    if not tokens:
        return "1", ()
    token_json = encode_json(list(tokens))

    def matching_value() -> str:
        return r"""(
            length(evidence.value_json) <> length(CAST(evidence.value_json AS BLOB))
            OR instr(evidence.value_json, '\u') > 0
            OR NOT EXISTS (
                SELECT 1 FROM json_each(?) AS token
                WHERE NOT EXISTS (
                    SELECT 1 FROM json_tree(evidence.value_json) AS leaf
                    WHERE leaf.type='text' AND instr(lower(leaf.atom),token.value)>0
                )
            )
        )"""

    predicate = f"""(
        (
            grouped.listing_identifier NOT GLOB 'ebay:*'
            AND (
                EXISTS (
                    SELECT 1
                    FROM records AS evidence INDEXED BY records_listing_observation_listing
                    CROSS JOIN objects AS evidence_object INDEXED BY sqlite_autoindex_objects_1
                      ON evidence_object.id=evidence.object_id
                    WHERE json_extract(evidence.value_json,'$.listing_id') IS NOT NULL
                      AND json_extract(evidence.value_json,'$.listing_id')=+grouped.listing_identifier
                      AND evidence_object.kind_parts_json='["carl","facebook","listing_observation"]'
                      AND evidence_object.rowid<=?
                      AND {matching_value()}
                )
                OR EXISTS (
                    SELECT 1
                    FROM records AS evidence INDEXED BY records_search_occurrence_listing
                    CROSS JOIN objects AS evidence_object INDEXED BY sqlite_autoindex_objects_1
                      ON evidence_object.id=evidence.object_id
                    WHERE json_extract(evidence.value_json,'$.listing_identifier') IS NOT NULL
                      AND json_extract(evidence.value_json,'$.search_run_identifier') IS NOT NULL
                      AND json_extract(evidence.value_json,'$.listing_identifier')=+grouped.listing_identifier
                      AND evidence_object.kind_parts_json='["carl","facebook","search_listing_occurrence"]'
                      AND evidence_object.rowid<=?
                      AND {matching_value()}
                )
            )
        )
        OR (
            grouped.listing_identifier GLOB 'ebay:*'
            AND EXISTS (
                SELECT 1
                FROM records AS evidence INDEXED BY records_marketplace_item_observation
                CROSS JOIN objects AS evidence_object INDEXED BY sqlite_autoindex_objects_1
                  ON evidence_object.id=evidence.object_id
                WHERE json_extract(evidence.value_json,'$.item_identifier')=
                    substr(grouped.listing_identifier,6)
                  AND evidence_object.kind_parts_json IN (
                      '["carl","ebay","listing_observation"]',
                      '["carl","ebay","search_listing_occurrence"]'
                  )
                  AND evidence_object.rowid<=?
                  AND {matching_value()}
            )
        )
    )"""
    # Boundary arguments are interleaved when the final query is assembled.
    return predicate, (token_json, token_json, token_json)


async def listing_candidates(
    database: Database,
    runs: tuple[str, ...],
    *,
    boundary: int,
    after_identifier: str,
    limit: int,
    text_query: str | None = None,
    location_query: str | None = None,
) -> tuple[tuple[str, tuple[str, ...]], ...]:
    """Return distinct ascending listing IDs and their actual run memberships.

    No retained record value is transferred to Python. Source records and filter
    evidence are restricted to the cursor's immutable object boundary. The
    caller owns the per-call SQL deadline and rechecks exact composed filters.
    """
    if (
        len(runs) > 100
        or len(set(runs)) != len(runs)
        or any(not run for run in runs)
        or boundary < 0
        or not 1 <= limit <= 501
        or (after_identifier and not is_listing_identifier(after_identifier))
    ):
        raise ValueError("Workspace browsing membership scope or bounds are invalid")
    if not runs:
        return ()
    predicates: list[str] = []
    filters: list[str | int] = []
    for query in (text_query, location_query):
        predicate, bindings = _preselection(_tokens(query))
        predicates.append(predicate)
        for value in bindings:
            filters.extend((boundary, value))
    statement = f"""
        WITH requested_runs AS MATERIALIZED (
            SELECT run.id,run.kind_parts_json,
                   json_extract(record.value_json,'$.search_run_identifier') AS internal_identifier
            FROM json_each(?) AS requested
            CROSS JOIN objects AS run INDEXED BY sqlite_autoindex_objects_1
              ON run.id=requested.value AND run.rowid<=?
            CROSS JOIN records AS record INDEXED BY sqlite_autoindex_records_1
              ON record.object_id=run.id
            WHERE run.kind_parts_json IN (
                '["carl","facebook","search_run"]',
                '["carl","ebay","search_run"]'
            )
        ), members AS MATERIALIZED (
            SELECT CAST(json_extract(occurrence.value_json,'$.listing_identifier') AS TEXT)
                       AS listing_identifier,
                   run.id AS run_identifier
            FROM requested_runs AS run
            CROSS JOIN records AS occurrence INDEXED BY records_search_occurrence_run_position
              ON json_extract(occurrence.value_json,'$.search_run_identifier')=run.internal_identifier
            CROSS JOIN objects AS occurrence_object INDEXED BY sqlite_autoindex_objects_1
              ON occurrence_object.id=occurrence.object_id
            WHERE run.kind_parts_json='["carl","facebook","search_run"]'
              AND json_extract(occurrence.value_json,'$.listing_identifier') IS NOT NULL
              AND json_extract(occurrence.value_json,'$.search_run_identifier') IS NOT NULL
              AND occurrence_object.kind_parts_json='["carl","facebook","search_listing_occurrence"]'
              AND occurrence_object.rowid<=?
              AND CAST(json_extract(occurrence.value_json,'$.listing_identifier') AS TEXT)>?
            UNION ALL
            SELECT 'ebay:' || json_extract(occurrence.value_json,'$.item_identifier'),run.id
            FROM requested_runs AS run
            CROSS JOIN records AS occurrence INDEXED BY records_marketplace_source_run
              ON json_extract(occurrence.value_json,'$.search_run_record_identifier')=+run.id
            CROSS JOIN objects AS occurrence_object INDEXED BY sqlite_autoindex_objects_1
              ON occurrence_object.id=occurrence.object_id
            WHERE run.kind_parts_json='["carl","ebay","search_run"]'
              AND json_extract(occurrence.value_json,'$.item_identifier') IS NOT NULL
              AND occurrence_object.kind_parts_json='["carl","ebay","search_listing_occurrence"]'
              AND occurrence_object.rowid<=?
              AND ('ebay:' || json_extract(occurrence.value_json,'$.item_identifier'))>?
        ), grouped AS MATERIALIZED (
            SELECT listing_identifier,json_group_array(DISTINCT run_identifier) AS memberships
            FROM members
            GROUP BY listing_identifier
        )
        SELECT listing_identifier,memberships FROM grouped
        WHERE ({predicates[0]}) AND ({predicates[1]})
        ORDER BY listing_identifier LIMIT ?
    """
    async with database._connections.reader() as connection:
        rows = await (
            await connection.execute(
                statement,
                (
                    encode_json(list(runs)),
                    boundary,
                    boundary,
                    after_identifier,
                    boundary,
                    after_identifier,
                    *filters,
                    limit,
                ),
            )
        ).fetchall()
    return tuple((str(row[0]), tuple(sorted(json.loads(str(row[1]))))) for row in rows)


async def listing_parent_runs(database: Database, *, as_of: int, boundary: int) -> dict[str, str]:
    """Read completed refresh ancestry once, newest completion winning conflicts."""
    if as_of < 0 or boundary < 0:
        raise ValueError("Workspace browsing ancestry boundaries must not be negative")
    async with database._connections.reader() as connection:
        rows = await (
            await connection.execute(
                """SELECT child.id,parent.id
                FROM work_items AS refresh INDEXED BY work_items_analysis_lookup
                CROSS JOIN work_events AS completed INDEXED BY work_events_work_item
                  ON completed.work_item_id=refresh.id AND completed.event_kind='completed'
                 AND completed.sequence<=?
                CROSS JOIN objects AS child INDEXED BY sqlite_autoindex_objects_1
                  ON child.id=json_extract(refresh.result_json,'$.refreshed_search_run_record_identifier')
                 AND child.rowid<=?
                CROSS JOIN objects AS parent INDEXED BY sqlite_autoindex_objects_1
                  ON parent.id=json_extract(refresh.payload_json,'$.base_search_run_record_identifier')
                 AND parent.rowid<=? AND parent.kind_parts_json=child.kind_parts_json
                WHERE refresh.kind_parts_json IN (
                    '["carl","facebook","work","refresh_search"]',
                    '["carl","ebay","work","refresh_search"]'
                )
                  AND refresh.state='completed'
                  AND json_type(refresh.result_json,'$.refreshed_search_run_record_identifier')='text'
                  AND json_type(refresh.payload_json,'$.base_search_run_record_identifier')='text'
                  AND (
                      (refresh.kind_parts_json='["carl","facebook","work","refresh_search"]'
                       AND child.kind_parts_json='["carl","facebook","search_run"]')
                      OR
                      (refresh.kind_parts_json='["carl","ebay","work","refresh_search"]'
                       AND child.kind_parts_json='["carl","ebay","search_run"]')
                  )
                ORDER BY completed.sequence DESC,refresh.id DESC""",
                (as_of, boundary, boundary),
            )
        ).fetchall()
    parents: dict[str, str] = {}
    for child, parent in rows:
        _ = parents.setdefault(str(child), str(parent))
    return parents
