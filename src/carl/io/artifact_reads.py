"""Materialize artifact rows inside the caller's existing read snapshot."""

from __future__ import annotations

from contextlib import closing
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from apsw import Connection, SQLiteValue

type ArtifactRow = tuple[SQLiteValue, ...]


def _row(connection: Connection, statement: str, bindings: tuple[str, ...]) -> ArtifactRow | None:
    # Close on SQL errors as well as exhaustion: a retained exception traceback
    # must not keep a pooled reader's cursor and old WAL snapshot alive.
    with closing(connection.execute(statement, bindings)) as cursor:
        rows = cursor.fetchall()
    return tuple(rows[0]) if rows else None


def _integer(value: SQLiteValue) -> int:
    assert isinstance(value, int)
    return value


def read_artifact_rows(
    connection: Connection, identifier: str, maximum_bytes: int | None
) -> tuple[ArtifactRow | None, ArtifactRow | None]:
    """Read bounds before inline bytes, preserving inline storage precedence."""
    row = external_row = None
    if maximum_bytes is not None:
        metadata = _row(
            connection,
            """
            SELECT artifacts.sha256, artifacts.size, artifacts.media_type,
                   artifacts.representation_json, NULL,
                   length(content.inline_bytes), 0 AS is_external
            FROM artifacts JOIN content USING (sha256, size)
            WHERE artifacts.object_id = ?
            UNION ALL
            SELECT sha256, size, media_type, representation_json,
                   locator, NULL, 1 AS is_external
            FROM external_artifacts WHERE object_id = ?
            ORDER BY is_external
            LIMIT 1
            """,
            (identifier, identifier),
        )
        if metadata is None:
            raise KeyError(identifier)
        if metadata[6] == 0:
            if any(_integer(size) > maximum_bytes for size in (metadata[1], metadata[5])):
                raise ValueError("Artifact exceeds maximum_bytes")
        else:
            external_row = metadata[:5]
    if external_row is None:
        row = _row(
            connection,
            """
            SELECT artifacts.sha256, artifacts.size, artifacts.media_type,
                   artifacts.representation_json, content.inline_bytes
            FROM artifacts
            JOIN content USING (sha256, size)
            WHERE artifacts.object_id = ?
            """,
            (identifier,),
        )
        if row is None:
            external_row = _row(
                connection,
                """
                SELECT sha256, size, media_type, representation_json, locator
                FROM external_artifacts WHERE object_id = ?
                """,
                (identifier,),
            )
    return row, external_row
