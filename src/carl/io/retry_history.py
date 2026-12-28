"""Materialize retry-history metadata without importing the database facade."""

from __future__ import annotations

from contextlib import closing
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from apsw import Connection


def read_work_retry_budget(connection: Connection, identifier: str) -> tuple[tuple[int, ...], int]:
    with closing(
        connection.execute(
            """
            SELECT json_extract(data_json, '$.attempt'),
                   json_extract(data_json, '$.retry_budget_start_attempt')
            FROM work_events WHERE work_item_id = ? AND (
                json_extract(data_json, '$.reason.kind') = 'connectivity_outage'
                OR json_extract(data_json, '$.retry_budget_start_attempt') IS NOT NULL
            ) ORDER BY sequence
            """,
            (identifier,),
        )
    ) as cursor:
        rows = cursor.fetchall()
    return (
        tuple(row[0] for row in rows if isinstance(row[0], int)),
        max((row[1] for row in rows if isinstance(row[1], int)), default=0),
    )
