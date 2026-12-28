"""Sparse dependency headers, updated only at durable logical milestones."""

from __future__ import annotations

from typing import TYPE_CHECKING

from carl.io import fair_scheduling

if TYPE_CHECKING:
    from apsw import Connection


_READY = """NOT EXISTS(
    SELECT 1 FROM logical_wait_members member
    LEFT JOIN work_items child ON child.id=member.child_work_id
    WHERE member.work_item_id=logical_waits.work_item_id AND member.role='terminal'
      AND (child.state IS NULL OR child.state NOT IN ('completed','terminal_failure','cancelled')))
AND (baseline IS NULL
    OR EXISTS(SELECT 1 FROM logical_wait_members member
        JOIN work_progress_revisions revision ON revision.work_id=member.child_work_id
        WHERE member.work_item_id=logical_waits.work_item_id AND member.role='progress'
          AND revision.revision>logical_waits.baseline)
    OR EXISTS(SELECT 1 FROM logical_wait_groups watched
        JOIN consumer_group_progress progress ON progress.parent_work_id=watched.work_item_id
          AND progress.kind_json=watched.kind_json
        WHERE watched.work_item_id=logical_waits.work_item_id AND progress.revision>logical_waits.baseline)
    OR EXISTS(SELECT 1 FROM logical_wait_groups watched
        JOIN work_consumer_edges edge ON edge.parent_work_id=watched.work_item_id AND edge.kind_json=watched.kind_json
        JOIN work_progress_revisions revision ON revision.work_id=edge.child_work_id
        WHERE watched.work_item_id=logical_waits.work_item_id AND revision.revision>logical_waits.baseline))"""

_schema = """
CREATE TABLE IF NOT EXISTS logical_waits(
    work_item_id TEXT PRIMARY KEY REFERENCES logical_executions(work_item_id),
    baseline INTEGER,
    ready INTEGER NOT NULL DEFAULT 0 CHECK(ready IN (0,1))
) STRICT;
CREATE TABLE IF NOT EXISTS logical_wait_members(
    work_item_id TEXT NOT NULL REFERENCES logical_waits(work_item_id) ON DELETE CASCADE,
    child_work_id TEXT NOT NULL,
    role TEXT NOT NULL CHECK(role IN ('progress','terminal')),
    PRIMARY KEY(work_item_id,role,child_work_id)
) STRICT, WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS logical_wait_members_child ON logical_wait_members(child_work_id,work_item_id);
CREATE TABLE IF NOT EXISTS logical_wait_groups(
    work_item_id TEXT NOT NULL REFERENCES logical_waits(work_item_id) ON DELETE CASCADE,
    kind_json TEXT NOT NULL CHECK(json_valid(kind_json)),
    PRIMARY KEY(work_item_id,kind_json)
) STRICT, WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS logical_executions_cancelled
ON logical_executions(work_item_id) WHERE state='active' AND cancel_requested=1;
CREATE TRIGGER IF NOT EXISTS logical_wait_ready AFTER UPDATE OF ready ON logical_waits
WHEN NEW.ready=1 AND OLD.ready=0 BEGIN
    UPDATE fair_ready SET active=1 WHERE work_item_id=NEW.work_item_id
      AND EXISTS(SELECT 1 FROM logical_executions execution WHERE execution.work_item_id=NEW.work_item_id AND execution.state='active');
END;
CREATE TRIGGER IF NOT EXISTS logical_wait_cancelled AFTER UPDATE OF cancel_requested ON logical_executions
WHEN NEW.state='active' AND NEW.cancel_requested=1 BEGIN
    UPDATE fair_ready SET active=1 WHERE work_item_id=NEW.work_item_id;
END;
"""

for _event in ("INSERT", "UPDATE"):
    for _source, _candidates in (
        (
            "work_progress_revisions",
            """SELECT work_item_id FROM logical_wait_members WHERE child_work_id=NEW.work_id
            UNION SELECT watched.work_item_id FROM work_consumer_edges edge INDEXED BY work_consumer_edges_child
            JOIN logical_wait_groups watched ON watched.work_item_id=edge.parent_work_id AND watched.kind_json=edge.kind_json
            WHERE edge.child_work_id=NEW.work_id""",
        ),
        (
            "consumer_group_progress",
            """SELECT work_item_id FROM logical_wait_groups
            WHERE work_item_id=NEW.parent_work_id AND kind_json=NEW.kind_json""",
        ),
    ):
        _schema += f"""
CREATE TRIGGER IF NOT EXISTS logical_wait_{_source}_{_event.lower()} AFTER {_event} ON {_source}
BEGIN UPDATE logical_waits SET ready=1 WHERE ready=0 AND work_item_id IN({_candidates}) AND {_READY}; END;
"""

# Compute the correct header in the original refresh statement. A later masking
# trigger would depend on trigger order relative to ready-count maintenance.
for _name, _trigger in fair_scheduling._REFRESH_TRIGGERS.items():  # pyright: ignore[reportPrivateUsage]
    _active_case = "CASE WHEN w.state IN ('pending','leased') AND"
    assert _trigger.count(_active_case) == 1
    _logical_case = """CASE WHEN EXISTS(SELECT 1 FROM logical_waits wait
        JOIN logical_executions execution USING(work_item_id)
        WHERE wait.work_item_id=w.id AND wait.ready=0
          AND execution.state='active' AND execution.cancel_requested=0)
        THEN 0 WHEN w.state IN ('pending','leased') AND"""
    _lane_case = "CASE WHEN s.id IS NULL THEN"
    assert _trigger.count(_lane_case) == 1
    _logical_lane = """CASE WHEN EXISTS(SELECT 1 FROM logical_executions execution
        WHERE execution.work_item_id=w.id AND execution.state='active'
          AND json_type(execution.resume_json,'$.stage')='object')
        THEN (SELECT CASE
            WHEN EXISTS(SELECT 1 FROM json_each(execution.resume_json,'$.stage.resources') WHERE json_extract(value,'$.name')='analysis') THEN 'analysis'
            WHEN EXISTS(SELECT 1 FROM json_each(execution.resume_json,'$.stage.resources') WHERE json_extract(value,'$.name')='http') THEN 'http'
            WHEN EXISTS(SELECT 1 FROM json_each(execution.resume_json,'$.stage.resources') WHERE json_extract(value,'$.name')='cpu') THEN 'cpu'
            ELSE 'metadata' END FROM logical_executions execution
            WHERE execution.work_item_id=w.id AND execution.state='active')
        WHEN s.id IS NULL THEN"""
    _logical_deadline = """(SELECT json_extract(execution.resume_json,'$.stage.not_before_utc_ns')
        FROM logical_executions execution WHERE execution.work_item_id=w.id AND execution.state='active')"""
    _stage_deadline = "coalesce(json_extract(s.definition_json,'$.not_before_utc_ns'),0)"
    assert _trigger.count(_stage_deadline) == 1
    _stage_eligible = "coalesce(s.eligible_at_utc_ns,0)"
    assert _trigger.count(_stage_eligible) == 1
    _schema += f"DROP TRIGGER IF EXISTS {_name};\n" + (
        _trigger.replace(_active_case, _logical_case, 1)
        .replace(_lane_case, _logical_lane, 1)
        .replace(
            _stage_deadline,
            f"coalesce({_logical_deadline},json_extract(s.definition_json,'$.not_before_utc_ns'),0)",
            1,
        )
        .replace(_stage_eligible, f"coalesce({_logical_deadline},s.eligible_at_utc_ns,0)", 1)
    )

SCHEMA = _schema


def clear(connection: Connection, work: str) -> None:
    _ = connection.execute("DELETE FROM logical_waits WHERE work_item_id=?", (work,))


def project(connection: Connection, work: str, resume_json: str) -> None:
    """Install indexed watches before the same-transaction lost-wake check."""
    clear(connection, work)
    waiting = connection.execute(
        """SELECT EXISTS(SELECT 1 FROM json_each(?,'$.stage.dependency_work_identifiers'))
          OR (json_extract(?,'$.wait_kind')='dependency' AND json_type(?,'$.progress_wait')='object')""",
        (resume_json, resume_json, resume_json),
    ).fetchone()
    assert waiting is not None
    if not waiting[0]:
        _refresh_active(connection, work)
        return
    _ = connection.execute(
        """INSERT INTO logical_waits(work_item_id,baseline)
        SELECT ?,CASE WHEN json_extract(?,'$.wait_kind')='dependency'
            AND json_type(?,'$.progress_wait')='object'
            THEN json_extract(?,'$.progress_wait.observed_through_revision') END
        WHERE EXISTS(SELECT 1 FROM json_each(?,'$.stage.dependency_work_identifiers'))
          OR (json_extract(?,'$.wait_kind')='dependency' AND json_type(?,'$.progress_wait')='object')""",
        (work, resume_json, resume_json, resume_json, resume_json, resume_json, resume_json),
    )
    _ = connection.execute(
        """INSERT OR IGNORE INTO logical_wait_members
        SELECT ?,value,'terminal' FROM json_each(?,'$.stage.dependency_work_identifiers')
        WHERE EXISTS(SELECT 1 FROM logical_waits WHERE work_item_id=?)
        UNION SELECT ?,value,'progress' FROM json_each(?,'$.progress_wait.watch.work_identifiers')
        WHERE EXISTS(SELECT 1 FROM logical_waits WHERE work_item_id=? AND baseline IS NOT NULL)""",
        (work, resume_json, work, work, resume_json, work),
    )
    _ = connection.execute(
        """INSERT OR IGNORE INTO logical_wait_groups
        SELECT ?,value FROM json_each(?,'$.progress_wait.watch.consumer_requester_kinds')
        WHERE EXISTS(SELECT 1 FROM logical_waits WHERE work_item_id=? AND baseline IS NOT NULL)""",
        (work, resume_json, work),
    )
    _ = connection.execute(
        f"UPDATE logical_waits SET ready=1 WHERE work_item_id=? AND {_READY}", (work,)
    )
    _refresh_active(connection, work)


def _refresh_active(connection: Connection, work: str) -> None:
    _ = connection.execute(
        """UPDATE fair_ready SET active=CASE WHEN EXISTS(
            SELECT 1 FROM logical_waits WHERE work_item_id=? AND ready=0)
            AND NOT EXISTS(SELECT 1 FROM logical_executions WHERE work_item_id=? AND cancel_requested=1)
            THEN 0 ELSE 1 END WHERE work_item_id=?""",
        (work, work, work),
    )
