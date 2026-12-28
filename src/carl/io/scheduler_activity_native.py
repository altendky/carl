"""Scheduler transition accounting in the caller's existing writer transaction."""

from __future__ import annotations

from typing import TYPE_CHECKING, cast

if TYPE_CHECKING:
    from apsw import Connection


def started(connection: Connection, now: int) -> None:
    connection.execute(
        "UPDATE scheduler_meta SET value=? WHERE key='started' AND (value=0 OR value>?)", (now, now)
    )


def rollup(
    connection: Connection,
    scope: str,
    now: int,
    metric: str,
    *,
    duration: int | None = None,
    method: str = "observed_transitions",
    count: int = 1,
    censored: bool = False,
    minute_ns: int,
    duration_buckets_ns: tuple[int, ...],
    rollup_row_cap: int,
) -> None:
    started(connection, now)
    bucket = -1
    if duration is not None and duration >= 0 and not censored:
        bucket = next(
            (index for index, upper in enumerate(duration_buckets_ns) if duration <= upper),
            len(duration_buckets_ns),
        )
    valid = duration is not None and duration >= 0 and not censored
    connection.execute(
        """INSERT INTO scheduler_rollups VALUES(?,?,?,?,?,?,?,?,?)
        ON CONFLICT(scope,minute_ns,metric,method,bucket) DO UPDATE SET
        count=count+excluded.count,total_ns=total_ns+excluded.total_ns,maximum_ns=max(maximum_ns,excluded.maximum_ns),censored=censored+excluded.censored""",
        (
            scope,
            now // minute_ns * minute_ns,
            metric,
            method,
            bucket,
            0 if censored else count,
            duration if valid else 0,
            duration if valid else 0,
            int(censored),
        ),
    )
    size = (
        connection.execute("SELECT value FROM scheduler_meta WHERE key='rollup_rows'")
    ).fetchone()
    if size is not None and cast(int, size[0]) > rollup_row_cap:
        evicted = (
            connection.execute(
                "SELECT minute_ns FROM scheduler_rollups ORDER BY minute_ns,scope,metric,method,bucket LIMIT 64"
            )
        ).fetchall()
        if evicted:
            connection.execute(
                "UPDATE scheduler_meta SET value=max(value,?) WHERE key='retained_since'",
                (max(cast(int, row[0]) for row in evicted) + minute_ns,),
            )
        connection.execute(
            "DELETE FROM scheduler_rollups WHERE (scope,minute_ns,metric,method,bucket) IN (SELECT scope,minute_ns,metric,method,bucket FROM scheduler_rollups ORDER BY minute_ns,scope,metric,method,bucket LIMIT 64)"
        )


def close_wait(
    connection: Connection,
    scope: str,
    work: str,
    now: int,
    *,
    admitted: bool = False,
    minute_ns: int,
    duration_buckets_ns: tuple[int, ...],
    rollup_row_cap: int,
) -> None:
    row = connection.execute(
        "SELECT reason,started_ns,last_seen_ns,expires_ns FROM scheduler_waits WHERE scope=? AND work_id=?",
        (scope, work),
    ).fetchone()
    if row is None:
        return
    if row[0] == "resource":
        duration = now - cast(int, row[1])
        rollup(
            connection,
            scope,
            now,
            "observed_resource_wait",
            duration=duration,
            method="observed_lower_bound",
            censored=not admitted or cast(int, row[3]) < now or duration < 0,
            minute_ns=minute_ns,
            duration_buckets_ns=duration_buckets_ns,
            rollup_row_cap=rollup_row_cap,
        )
    _ = connection.execute("DELETE FROM scheduler_waits WHERE scope=? AND work_id=?", (scope, work))


def claimed(
    connection: Connection,
    *,
    stage: str,
    execution: int,
    scope: str,
    work: str,
    now: int,
    minute_ns: int,
    duration_buckets_ns: tuple[int, ...],
    rollup_row_cap: int,
    sample_row_cap: int,
) -> None:
    close_wait(
        connection,
        scope,
        work,
        now,
        admitted=True,
        minute_ns=minute_ns,
        duration_buckets_ns=duration_buckets_ns,
        rollup_row_cap=rollup_row_cap,
    )
    others = connection.execute(
        "SELECT scope FROM scheduler_waits WHERE work_id=? LIMIT 32", (work,)
    ).fetchall()
    for other in others:
        close_wait(
            connection,
            str(other[0]),
            work,
            now,
            minute_ns=minute_ns,
            duration_buckets_ns=duration_buckets_ns,
            rollup_row_cap=rollup_row_cap,
        )
    _ = connection.execute(
        "INSERT OR IGNORE INTO scheduler_executions(stage_id,execution,scope,work_id,started_ns) VALUES(?,?,?,?,?)",
        (stage, execution, scope, work, now),
    )
    if not connection.changes():
        return
    rollup(
        connection,
        scope,
        now,
        "admissions",
        minute_ns=minute_ns,
        duration_buckets_ns=duration_buckets_ns,
        rollup_row_cap=rollup_row_cap,
    )
    ready = connection.execute(
        "SELECT ready_since_utc_ns FROM fair_ready WHERE work_item_id=?", (work,)
    ).fetchone()
    if ready is not None:
        duration = now - cast(int, ready[0])
        rollup(
            connection,
            scope,
            now,
            "queue_delay",
            duration=duration,
            method="utc_estimate",
            censored=duration < 0,
            minute_ns=minute_ns,
            duration_buckets_ns=duration_buckets_ns,
            rollup_row_cap=rollup_row_cap,
        )
    size = connection.execute("SELECT value FROM scheduler_meta WHERE key='sample_rows'").fetchone()
    if size is not None and cast(int, size[0]) > sample_row_cap:
        _ = connection.execute(
            "DELETE FROM scheduler_executions WHERE (stage_id,execution) IN (SELECT stage_id,execution FROM scheduler_executions WHERE ended_ns IS NOT NULL ORDER BY ended_ns,stage_id,execution LIMIT 32)"
        )
        size = connection.execute(
            "SELECT value FROM scheduler_meta WHERE key='sample_rows'"
        ).fetchone()
        if size is not None and cast(int, size[0]) > sample_row_cap:
            _ = connection.execute(
                "DELETE FROM scheduler_executions WHERE (stage_id,execution) IN (SELECT stage_id,execution FROM scheduler_executions ORDER BY started_ns,stage_id,execution LIMIT 32)"
            )
            _ = connection.execute(
                "UPDATE scheduler_meta SET value=value+? WHERE key='dropped_samples'",
                (connection.changes(),),
            )
            _ = connection.execute(
                "UPDATE scheduler_meta SET value=max(value,?) WHERE key='active_loss_at'", (now,)
            )


def after_transition(connection: Connection, now: int, *, minute_ns: int) -> None:
    """End a censored interval only after potentially missing executions stop."""
    row = connection.execute(
        "SELECT value FROM scheduler_meta WHERE key='active_loss_at' AND value>0"
    ).fetchone()
    if row is None:
        return
    running = connection.execute(
        "SELECT value FROM scheduler_gauges WHERE subject='stage' AND state='running'"
    ).fetchone()
    if running is not None and running[0] == 0:
        connection.execute(
            "UPDATE scheduler_meta SET value=max(value,?) WHERE key='retained_since'",
            ((max(now, cast(int, row[0])) // minute_ns + 1) * minute_ns,),
        )
        connection.execute("UPDATE scheduler_meta SET value=0 WHERE key='active_loss_at'")


def finished(
    connection: Connection,
    *,
    stage: str,
    execution: int,
    now: int,
    duration: int | None,
    outcome: str,
    minute_ns: int,
    duration_buckets_ns: tuple[int, ...],
    rollup_row_cap: int,
) -> None:
    row = (
        connection.execute(
            "SELECT scope,ended_ns,work_id FROM scheduler_executions WHERE stage_id=? AND execution=?",
            (stage, execution),
        )
    ).fetchone()
    if row is None or row[1] is not None:
        return
    connection.execute(
        "UPDATE scheduler_executions SET ended_ns=?,outcome=? WHERE stage_id=? AND execution=?",
        (now, outcome, stage, execution),
    )
    scope = str(row[0])
    rollup(
        connection,
        scope,
        now,
        "phase_runtime",
        duration=duration,
        method="monotonic",
        censored=duration is None or duration < 0,
        minute_ns=minute_ns,
        duration_buckets_ns=duration_buckets_ns,
        rollup_row_cap=rollup_row_cap,
    )
    kind = (
        "stage_completed"
        if outcome in ("completed", "suspended")
        else "stage_cancelled"
        if outcome == "cancelled"
        else "stage_failed"
    )
    rollup(
        connection,
        scope,
        now,
        kind,
        minute_ns=minute_ns,
        duration_buckets_ns=duration_buckets_ns,
        rollup_row_cap=rollup_row_cap,
    )
