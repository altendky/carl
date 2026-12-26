"""Bounded progress mutations on the caller's existing SQLite writer thread."""

from __future__ import annotations

from typing import TYPE_CHECKING, cast

from carl.core.json import decode_json, encode_json
from carl.core.models import JsonValue

if TYPE_CHECKING:
    from apsw import Connection


def ticket(connection: Connection) -> int:
    row = (
        connection.execute(
            "UPDATE progress_notification_clock SET ticket=ticket+1 WHERE singleton=1 RETURNING ticket"
        )
    ).fetchone()
    assert row is not None
    return cast(int, row[0])


def wake(connection: Connection, build: str, now: int) -> int:
    row = (
        connection.execute(
            "SELECT stage_id,work_id FROM progress_wait_builds WHERE id=? AND state IN ('building','armed')",
            (build,),
        )
    ).fetchone()
    if row is None or row[0] is None:
        return 0
    stage = str(row[0])
    connection.execute(
        """UPDATE work_stages SET progress_waiting=0,wait_kind=NULL
        WHERE id=? AND state='pending' AND progress_waiting=1
          AND EXISTS(SELECT 1 FROM stage_attempts a WHERE a.operation_id=work_stages.operation_id AND a.state='active')""",
        (stage,),
    )
    changed = connection.changes()
    if changed:
        connection.execute(
            "UPDATE fair_ready SET ready_since_utc_ns=max(?,coalesce((SELECT json_extract(definition_json,'$.not_before_utc_ns') FROM work_stages WHERE id=?),0)) WHERE work_item_id=? AND stage_id=?",
            (now, stage, str(row[1]), stage),
        )
    connection.execute(
        "UPDATE progress_wait_builds SET state='inactive',stage_id=NULL WHERE id=?", (build,)
    )
    return int(changed)


def observe(connection: Connection, build: str, revision: int, now: int) -> int:
    connection.execute(
        "UPDATE progress_wait_builds SET max_revision=max(max_revision,?) WHERE id=? AND state IN ('building','armed')",
        (revision, build),
    )
    if not connection.changes():
        return 0
    row = (
        connection.execute(
            "SELECT state,baseline,max_revision FROM progress_wait_builds WHERE id=?", (build,)
        )
    ).fetchone()
    return (
        wake(connection, build, now)
        if row is not None and row[0] == "armed" and cast(int, row[2]) > cast(int, row[1])
        else 0
    )


def group_progress(connection: Connection, parent: str, kind: str, revision: int, now: int) -> int:
    connection.execute(
        "INSERT INTO consumer_group_progress VALUES(?,?,?) ON CONFLICT(parent_work_id,kind_json) DO UPDATE SET revision=max(revision,excluded.revision)",
        (parent, kind, revision),
    )
    # One current continuation per logical consumer; historical builds do not
    # enlarge the group fanout query's output or its scan.
    # Spell out active-index membership: SQLite does not infer that the single
    # pending state implies the partial index's pending/running predicate.
    rows = (
        connection.execute(
            """SELECT b.id FROM work_stages s JOIN progress_wait_builds b ON b.stage_id=s.id
        JOIN progress_wait_groups g ON g.build_id=b.id AND g.kind_json=?
        WHERE s.work_item_id=? AND s.state IN ('pending','running') AND s.state='pending'
          AND b.state IN ('building','armed')""",
            (kind, parent),
        )
    ).fetchall()
    woke = 0
    for row in rows:
        woke += observe(connection, str(row[0]), revision, now)
    return woke


def arm(connection: Connection, build: str, now: int) -> int:
    row = (
        connection.execute(
            "SELECT work_id,max_revision FROM progress_wait_builds WHERE id=? AND state='building'",
            (build,),
        )
    ).fetchone()
    if row is None:
        return 0
    revisions = (
        connection.execute(
            """SELECT coalesce(max(p.revision),0) FROM progress_wait_groups g
        LEFT JOIN consumer_group_progress p ON p.parent_work_id=g.parent_work_id AND p.kind_json=g.kind_json WHERE g.build_id=?""",
            (build,),
        )
    ).fetchone()
    assert revisions is not None
    connection.execute(
        "UPDATE progress_wait_builds SET state='armed',max_revision=max(max_revision,?) WHERE id=?",
        (revisions[0], build),
    )
    return observe(connection, build, 0, now)


def build_batch(connection: Connection, build: str, limit: int, now: int) -> tuple[int, int]:
    row = (
        connection.execute(
            "SELECT next_chunk,chunk_offset,chunk_count FROM progress_wait_builds WHERE id=? AND state='building'",
            (build,),
        )
    ).fetchone()
    if row is None:
        return 0, 0
    ordinal, offset, count = (cast(int, value) for value in row)
    if ordinal >= count:
        return 0, arm(connection, build, now)
    chunk = (
        connection.execute(
            "SELECT identifiers_json FROM progress_wait_source_chunks WHERE build_id=? AND ordinal=?",
            (build, ordinal),
        )
    ).fetchone()
    assert chunk is not None
    identifiers = cast(list[str], decode_json(str(chunk[0])))
    selected = identifiers[offset : offset + limit]
    if selected:
        connection.executemany(
            "INSERT OR IGNORE INTO progress_wait_members VALUES(?,?)",
            ((build, identifier) for identifier in selected),
        )
    revision = (
        connection.execute(
            "SELECT coalesce(max(p.revision),0) FROM json_each(?) ids LEFT JOIN work_progress_revisions p ON p.work_id=ids.value",
            (encode_json(selected),),
        )
    ).fetchone()
    assert revision is not None
    offset += len(selected)
    if offset == len(identifiers):
        ordinal, offset = ordinal + 1, 0
    connection.execute(
        "UPDATE progress_wait_builds SET next_chunk=?,chunk_offset=?,max_revision=max(max_revision,?),ticket=? WHERE id=?",
        (ordinal, offset, revision[0], ticket(connection), build),
    )
    return len(selected), arm(connection, build, now) if ordinal >= count else 0


def drain_source(connection: Connection, child: str, limit: int, now: int) -> tuple[int, int]:
    row = (
        connection.execute(
            "SELECT latest_revision,pass_revision,phase,after_parent,after_kind,after_build FROM progress_notifications WHERE child_work_id=?",
            (child,),
        )
    ).fetchone()
    if row is None:
        return 0, 0
    latest, revision, phase = cast(int, row[0]), cast(int, row[1]), cast(int, row[2])
    revision = latest if revision == 0 else revision
    woke = 0
    used = 0
    if phase == 0:
        edges = (
            connection.execute(
                "SELECT parent_work_id,kind_json FROM work_consumer_edges WHERE child_work_id=? AND (parent_work_id,kind_json)>(?,?) ORDER BY parent_work_id,kind_json LIMIT ?",
                (child, row[3], row[4], limit),
            )
        ).fetchall()
        for parent, kind in edges:
            woke += group_progress(connection, str(parent), str(kind), revision, now)
        used = len(edges)
        if edges:
            connection.execute(
                "UPDATE progress_notifications SET after_parent=?,after_kind=? WHERE child_work_id=?",
                (*edges[-1], child),
            )
        if used < limit:
            phase = 1
    if phase == 1 and used < limit:
        members = (
            connection.execute(
                "SELECT build_id FROM progress_wait_members WHERE child_work_id=? AND build_id>? ORDER BY build_id LIMIT ?",
                (child, row[5], limit - used),
            )
        ).fetchall()
        for member in members:
            woke += observe(connection, str(member[0]), revision, now)
        if members:
            connection.execute(
                "UPDATE progress_notifications SET after_build=? WHERE child_work_id=?",
                (members[-1][0], child),
            )
        finished = len(members) < limit - used
        used += len(members)
        if finished:
            if latest > revision:
                connection.execute(
                    "UPDATE progress_notifications SET pass_revision=0,phase=0,after_parent='',after_kind='',after_build='',ticket=? WHERE child_work_id=?",
                    (ticket(connection), child),
                )
            else:
                connection.execute(
                    "DELETE FROM progress_notifications WHERE child_work_id=?", (child,)
                )
            return used, woke
    connection.execute(
        "UPDATE progress_notifications SET pass_revision=?,phase=?,ticket=? WHERE child_work_id=?",
        (revision, phase, ticket(connection), child),
    )
    return used, woke


def _watermark(connection: Connection) -> int:
    row = connection.execute(
        "SELECT revision FROM work_progress_clock WHERE singleton=1"
    ).fetchone()
    assert row is not None
    return cast(int, row[0])


def publish_consumer_edge(connection: Connection, request: str, now: int) -> None:
    row = connection.execute(
        "SELECT work_item_id,requester_kind_parts_json,requester_identifier,context_json,parent_work_identifier FROM work_requests WHERE id=?",
        (request,),
    ).fetchone()
    if row is None:
        return
    child, kind_json, identifier = (str(row[0]), str(row[1]), str(row[2]))
    kind = tuple(cast(list[str], decode_json(kind_json)))
    context = decode_json(str(row[3]))
    context = cast(dict[str, JsonValue], context) if isinstance(context, dict) else {}
    parent = None if row[4] is None else str(row[4])
    if parent is None and kind == ("carl", "http", "acquisition"):
        operation = context.get("operation_identifier")
        if isinstance(operation, str):
            owner = connection.execute(
                "SELECT work_item_id FROM work_operations WHERE operation_id=?", (operation,)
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
                and (
                    connection.execute(
                        "SELECT 1 FROM work_items WHERE id=?", (candidate,)
                    ).fetchone()
                    is not None
                )
            ):
                parent = candidate
                break
    if parent is None and kind == ("carl", "facebook", "gallery_image_reference"):
        for key in ("listing_details_work_identifier", "search_refresh_work_identifier"):
            candidate = context.get(key)
            if (
                isinstance(candidate, str)
                and candidate != child
                and (
                    connection.execute(
                        "SELECT 1 FROM work_items WHERE id=?", (candidate,)
                    ).fetchone()
                    is not None
                )
            ):
                parent = candidate
                break
    if parent is None or parent == child:
        return
    _ = connection.execute(
        "INSERT OR IGNORE INTO work_consumer_edges VALUES(?,?,?)", (parent, kind_json, child)
    )
    if connection.changes():
        _ = connection.execute(
            "UPDATE work_progress_clock SET revision=revision+1 WHERE singleton=1"
        )
        _ = group_progress(connection, parent, kind_json, _watermark(connection), now)
