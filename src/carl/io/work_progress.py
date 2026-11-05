"""Durable bounded progress fanout; callers own the short SQLite transaction."""

from __future__ import annotations

import hashlib
from typing import TYPE_CHECKING, cast

from carl.core.json import decode_json, encode_json
from carl.core.work_progress import ProgressWait
from carl.io import work_progress_native

if TYPE_CHECKING:
    from apsw import AsyncConnection, Connection


_MARK_SQL = """
UPDATE work_progress_clock SET revision=revision+1 WHERE singleton=1;
INSERT INTO work_progress_revisions(work_id,revision)
VALUES ({work},(SELECT revision FROM work_progress_clock WHERE singleton=1))
ON CONFLICT(work_id) DO UPDATE SET revision=excluded.revision;
UPDATE progress_notification_clock SET ticket=ticket+1 WHERE singleton=1
    AND NOT EXISTS(SELECT 1 FROM progress_notifications WHERE child_work_id={work});
INSERT INTO progress_notifications(child_work_id,latest_revision,ticket)
VALUES ({work},(SELECT revision FROM work_progress_clock WHERE singleton=1),
    (SELECT ticket FROM progress_notification_clock WHERE singleton=1))
ON CONFLICT(child_work_id) DO UPDATE SET latest_revision=excluded.latest_revision;
"""

MARK_STATEMENTS = tuple(
    statement for statement in _MARK_SQL.format(work="?").split(";") if statement.strip()
)

PROGRESS_SCHEMA = (
    """
CREATE TABLE IF NOT EXISTS work_progress_clock(singleton INTEGER PRIMARY KEY CHECK(singleton=1),revision INTEGER NOT NULL) STRICT;
INSERT OR IGNORE INTO work_progress_clock VALUES(1,0);
CREATE TABLE IF NOT EXISTS progress_notification_clock(singleton INTEGER PRIMARY KEY CHECK(singleton=1),ticket INTEGER NOT NULL) STRICT;
INSERT OR IGNORE INTO progress_notification_clock VALUES(1,0);
CREATE TABLE IF NOT EXISTS work_progress_revisions(work_id TEXT PRIMARY KEY REFERENCES work_items(id),revision INTEGER NOT NULL) STRICT;
CREATE TABLE IF NOT EXISTS work_consumer_edges(
    parent_work_id TEXT NOT NULL REFERENCES work_items(id),kind_json TEXT NOT NULL CHECK(json_valid(kind_json)),
    child_work_id TEXT NOT NULL REFERENCES work_items(id),PRIMARY KEY(parent_work_id,kind_json,child_work_id)
) STRICT, WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS work_consumer_edges_child ON work_consumer_edges(child_work_id,parent_work_id,kind_json);
CREATE TABLE IF NOT EXISTS consumer_group_progress(
    parent_work_id TEXT NOT NULL REFERENCES work_items(id),kind_json TEXT NOT NULL,revision INTEGER NOT NULL,
    PRIMARY KEY(parent_work_id,kind_json)
) STRICT, WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS progress_wait_builds(
    id TEXT PRIMARY KEY,work_id TEXT NOT NULL REFERENCES work_items(id),operation_id TEXT NOT NULL,
    source_stage_id TEXT NOT NULL REFERENCES work_stages(id),source_token TEXT NOT NULL,
    continuation_id TEXT NOT NULL,stage_id TEXT UNIQUE REFERENCES work_stages(id),
    baseline INTEGER NOT NULL,digest TEXT NOT NULL,groups_json TEXT NOT NULL CHECK(json_valid(groups_json)),
    state TEXT NOT NULL CHECK(state IN ('source','prepared','building','armed','inactive')),
    chunk_count INTEGER NOT NULL DEFAULT 0,next_chunk INTEGER NOT NULL DEFAULT 0,chunk_offset INTEGER NOT NULL DEFAULT 0,
    max_revision INTEGER NOT NULL DEFAULT 0,reconcile_after TEXT NOT NULL DEFAULT '',ticket INTEGER NOT NULL DEFAULT 0
) STRICT;
CREATE INDEX IF NOT EXISTS progress_wait_builds_ready ON progress_wait_builds(state,ticket,id);
CREATE INDEX IF NOT EXISTS progress_wait_builds_source ON progress_wait_builds(source_stage_id,source_token);
CREATE TABLE IF NOT EXISTS progress_wait_source_chunks(
    build_id TEXT NOT NULL REFERENCES progress_wait_builds(id),ordinal INTEGER NOT NULL,
    identifiers_json TEXT NOT NULL CHECK(json_valid(identifiers_json)),PRIMARY KEY(build_id,ordinal)
) STRICT, WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS progress_wait_members(
    build_id TEXT NOT NULL REFERENCES progress_wait_builds(id),child_work_id TEXT NOT NULL REFERENCES work_items(id),
    PRIMARY KEY(build_id,child_work_id)
) STRICT, WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS progress_wait_members_child ON progress_wait_members(child_work_id,build_id);
CREATE TABLE IF NOT EXISTS progress_wait_groups(
    build_id TEXT NOT NULL REFERENCES progress_wait_builds(id),parent_work_id TEXT NOT NULL REFERENCES work_items(id),
    kind_json TEXT NOT NULL,PRIMARY KEY(build_id,kind_json)
) STRICT, WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS progress_wait_groups_parent ON progress_wait_groups(parent_work_id,kind_json,build_id);
CREATE TABLE IF NOT EXISTS progress_notifications(
    child_work_id TEXT PRIMARY KEY REFERENCES work_items(id),latest_revision INTEGER NOT NULL,
    pass_revision INTEGER NOT NULL DEFAULT 0,phase INTEGER NOT NULL DEFAULT 0,
    after_parent TEXT NOT NULL DEFAULT '',after_kind TEXT NOT NULL DEFAULT '',after_build TEXT NOT NULL DEFAULT '',
    ticket INTEGER NOT NULL
) STRICT;
CREATE INDEX IF NOT EXISTS progress_notifications_turn ON progress_notifications(ticket,child_work_id);
CREATE INDEX IF NOT EXISTS work_stages_progress_ready ON work_stages(state,eligible_at_utc_ns,created_at_utc_ns,id)
    WHERE progress_waiting=0;
CREATE INDEX IF NOT EXISTS work_stages_progress_sleep ON work_stages(id) WHERE state='pending' AND progress_waiting=1;
CREATE TRIGGER IF NOT EXISTS progress_work_changed AFTER UPDATE ON work_items
WHEN NEW.result_json IS NOT OLD.result_json OR NEW.error_json IS NOT OLD.error_json
    OR NEW.eligible_at_utc_ns!=OLD.eligible_at_utc_ns
    OR (NEW.state!=OLD.state AND (NEW.state IN ('completed','terminal_failure','cancelled','cancelling')
        OR (NEW.state='pending' AND OLD.state IN ('leased','completed','terminal_failure','cancelled','cancelling'))))
BEGIN
"""
    + _MARK_SQL.format(work="NEW.id")
    + """
END;
CREATE TRIGGER IF NOT EXISTS progress_stage_inactive AFTER UPDATE OF state ON work_stages
WHEN NEW.state!='pending'
BEGIN
    UPDATE progress_wait_builds SET state='inactive' WHERE stage_id=NEW.id AND state IN ('building','armed');
END;
"""
)


def build_identifier(source_token: str, continuation_id: str) -> str:
    return hashlib.sha256(encode_json([source_token, continuation_id]).encode()).hexdigest()


def wait_digest(wait: ProgressWait) -> str:
    return wait.fingerprint


async def watermark(connection: AsyncConnection) -> int:
    row = await (
        await connection.execute("SELECT revision FROM work_progress_clock WHERE singleton=1")
    ).fetchone()
    assert row is not None
    return cast(int, row[0])


async def ticket(connection: AsyncConnection) -> int:
    return await connection.async_run(
        work_progress_native.ticket, cast("Connection", cast(object, connection))
    )


async def mark(connection: AsyncConnection, work: str) -> None:
    # A single bound parameter is reused across this short semantic publication.
    for statement in MARK_STATEMENTS:
        await connection.execute(statement, (work,) if "?" in statement else ())


async def wake(connection: AsyncConnection, build: str, now: int) -> int:
    return await connection.async_run(
        work_progress_native.wake, cast("Connection", cast(object, connection)), build, now
    )


async def observe(connection: AsyncConnection, build: str, revision: int, now: int) -> int:
    return await connection.async_run(
        work_progress_native.observe,
        cast("Connection", cast(object, connection)),
        build,
        revision,
        now,
    )


async def group_progress(
    connection: AsyncConnection, parent: str, kind: str, revision: int, now: int
) -> int:
    return await connection.async_run(
        work_progress_native.group_progress,
        cast("Connection", cast(object, connection)),
        parent,
        kind,
        revision,
        now,
    )


async def arm(connection: AsyncConnection, build: str, now: int) -> int:
    return await connection.async_run(
        work_progress_native.arm, cast("Connection", cast(object, connection)), build, now
    )


async def build_batch(
    connection: AsyncConnection, build: str, limit: int, now: int
) -> tuple[int, int]:
    return await connection.async_run(
        work_progress_native.build_batch,
        cast("Connection", cast(object, connection)),
        build,
        limit,
        now,
    )


async def drain_source(
    connection: AsyncConnection, child: str, limit: int, now: int
) -> tuple[int, int]:
    return await connection.async_run(
        work_progress_native.drain_source,
        cast("Connection", cast(object, connection)),
        child,
        limit,
        now,
    )


async def publish_consumer_edge(connection: AsyncConnection, request: str, now: int) -> None:
    row = await (
        await connection.execute(
            "SELECT work_item_id,requester_kind_parts_json,requester_identifier,context_json,parent_work_identifier FROM work_requests WHERE id=?",
            (request,),
        )
    ).fetchone()
    if row is None:
        return
    child, kind_json, identifier = str(row[0]), str(row[1]), str(row[2])
    kind = tuple(cast(list[str], decode_json(kind_json)))
    context = decode_json(str(row[3]))
    context = context if isinstance(context, dict) else {}
    parent = None if row[4] is None else str(row[4])
    if parent is None and kind == ("carl", "http", "acquisition"):
        operation = context.get("operation_identifier")
        if isinstance(operation, str):
            owner = await (
                await connection.execute(
                    "SELECT work_item_id FROM work_operations WHERE operation_id=?", (operation,)
                )
            ).fetchone()
            parent = None if owner is None else str(owner[0])
    known = kind[:3] in {
        ("carl", "facebook", "search_refresh"),
        ("carl", "ebay", "search_refresh"),
        ("carl", "facebook", "listing_details"),
        ("carl", "marketplace", "pipeline_listing"),
    } or kind in {
        ("carl", "facebook", "analysis_batch"),
        ("carl", "ebay", "followup"),
        ("carl", "marketplace", "pipeline_details"),
        ("carl", "marketplace", "pipeline_analysis"),
    }
    if parent is None and known:
        candidates = [
            context.get("listing_details_work_identifier"),
            context.get("search_refresh_work_identifier"),
            identifier,
            context.get("root_work_identifier"),
        ]
        for candidate in candidates:
            if (
                isinstance(candidate, str)
                and candidate != child
                and await (
                    await connection.execute("SELECT 1 FROM work_items WHERE id=?", (candidate,))
                ).fetchone()
                is not None
            ):
                parent = candidate
                break
    if parent is None and kind == ("carl", "facebook", "gallery_image_reference"):
        # A retained reference can have a different producer. Only its known
        # immediate consumer context is authority for this legacy edge.
        for key in ("listing_details_work_identifier", "search_refresh_work_identifier"):
            candidate = context.get(key)
            if (
                isinstance(candidate, str)
                and candidate != child
                and await (
                    await connection.execute("SELECT 1 FROM work_items WHERE id=?", (candidate,))
                ).fetchone()
                is not None
            ):
                parent = candidate
                break
    if parent is None or parent == child:
        return
    await connection.execute(
        "INSERT OR IGNORE INTO work_consumer_edges VALUES(?,?,?)", (parent, kind_json, child)
    )
    if await connection.changes():
        await connection.execute(
            "UPDATE work_progress_clock SET revision=revision+1 WHERE singleton=1"
        )
        await group_progress(connection, parent, kind_json, await watermark(connection), now)
