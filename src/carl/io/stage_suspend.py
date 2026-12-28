"""Apply a prepared suspension on the caller's existing SQLite writer thread."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING
from uuid import uuid4

from carl.core.json import encode_json
from carl.core.scheduler_activity import SCHEDULER_DURATION_BUCKETS_NS
from carl.core.stages import StageLease, WaitWork
from carl.io import scheduler_activity, scheduler_activity_native, work_progress_native

if TYPE_CHECKING:
    from apsw import Connection, SQLiteValue


@dataclass(frozen=True, slots=True)
class PreparedSuspension:
    definition_json: str
    input_rows: tuple[tuple[str, str, str], ...]
    registered_event: tuple[str, str, str]
    suspended_event: tuple[str, str, str]
    network_event_identifier: str
    progress_identifier: str | None
    progress_digest: str | None


def prepare(lease: StageLease, wait: WaitWork) -> PreparedSuspension | None:
    """Speculate pure serialization; invalid values retain the original lazy path."""
    try:
        continuation = wait.continuation
        return PreparedSuspension(
            definition_json=continuation.model_dump_json(),
            input_rows=tuple(
                (continuation.identifier, encode_json(list(item.name)), item.object_identifier)
                for item in continuation.checkpoint_inputs
            ),
            registered_event=(
                str(uuid4()),
                continuation.identifier,
                encode_json({"definition": continuation.model_dump(mode="json")}),
            ),
            suspended_event=(
                str(uuid4()),
                lease.definition.identifier,
                encode_json(
                    {
                        "token": lease.token,
                        "execution": lease.execution,
                        "continuation": continuation.identifier,
                        "wait_kind": wait.wait_kind.value,
                    }
                ),
            ),
            network_event_identifier=str(uuid4()),
            progress_identifier=(
                work_progress_identifier(lease, wait) if wait.progress_wait is not None else None
            ),
            progress_digest=None if wait.progress_wait is None else wait.progress_wait.fingerprint,
        )
    except Exception:
        # The existing fenced path preserves lease/constraint error precedence
        # if a model contains a value that cannot be serialized.
        return None


def work_progress_identifier(lease: StageLease, wait: WaitWork) -> str:
    # Importing the pure helper avoids a second implementation of its identity.
    from carl.io.work_progress import build_identifier

    return build_identifier(lease.token, wait.continuation.identifier)


def _integer(value: SQLiteValue) -> int:
    if not isinstance(value, int):
        raise ValueError("Expected SQLite integer value")
    return value


def _event(connection: Connection, row: tuple[str, str, str], kind: str, now: int) -> None:
    identifier, stage, data = row
    connection.execute(
        "INSERT INTO stage_events(id, stage_id, event_kind, recorded_at_utc_ns, data_json) VALUES (?, ?, ?, ?, ?)",
        (identifier, stage, kind, now, data),
    )


def _register_continuation(
    connection: Connection, wait: WaitWork, prepared: PreparedSuspension, now: int
) -> None:
    definition = wait.continuation
    existing = connection.execute(
        "SELECT definition_json FROM work_stages WHERE id = ?", (definition.identifier,)
    ).fetchone()
    if existing is not None:
        if existing[0] != prepared.definition_json:
            raise ValueError("A stage identifier cannot be reused for another definition")
        return
    work = connection.execute(
        "SELECT state FROM work_items WHERE id = ?", (definition.work_item_identifier,)
    ).fetchone()
    if work is None:
        raise KeyError(definition.work_item_identifier)
    if work[0] not in {"pending", "leased"}:
        raise ValueError("Only pending or suspended work can receive a stage")
    attempt = connection.execute(
        "SELECT work_item_id, state FROM stage_attempts WHERE operation_id = ?",
        (definition.operation_identifier,),
    ).fetchone()
    if attempt is None:
        raise ValueError("An initial stage requires pending logical work")
    if attempt[0] != definition.work_item_identifier or attempt[1] != "active":
        raise ValueError("A continuation must belong to the current logical stage attempt")
    if (
        connection.execute(
            "SELECT 1 FROM work_stages WHERE work_item_id = ? AND state IN ('pending', 'running')",
            (definition.work_item_identifier,),
        ).fetchone()
        is not None
    ):
        raise ValueError("Logical work already has a pending or running stage")
    connection.execute(
        """INSERT INTO work_stages(
            id, work_item_id, operation_id, definition_json, state,
            eligible_at_utc_ns, created_at_utc_ns
        ) VALUES (?, ?, ?, ?, 'pending', ?, ?)""",
        (
            definition.identifier,
            definition.work_item_identifier,
            definition.operation_identifier,
            prepared.definition_json,
            definition.not_before_utc_ns,
            now,
        ),
    )
    if definition.dependency_work_identifiers:
        connection.executemany(
            "INSERT INTO stage_dependencies VALUES (?, ?)",
            [(definition.identifier, item) for item in definition.dependency_work_identifiers],
        )
    if prepared.input_rows:
        connection.executemany("INSERT INTO stage_inputs VALUES (?, ?, ?)", prepared.input_rows)
    _event(connection, prepared.registered_event, "registered", now)


def suspend(
    connection: Connection,
    *,
    lease: StageLease,
    wait: WaitWork,
    prepared: PreparedSuspension,
    now: int,
) -> None:
    """Finish the checkpoint's transition without a new transaction or handoffs.

    The caller has validated ownership and published its checkpoint in this same
    writer transaction. Every mutation below must roll back with that publication.
    Physical permits remain occupied until the existing execution cleanup.
    """
    if lease.network_admission is not None:
        identifier = lease.network_admission.activity_identifier
        row = connection.execute(
            "SELECT state, admission_token FROM network_activities WHERE id = ?", (identifier,)
        ).fetchone()
        if row is not None and row[0] == "admitted" and row[1] == lease.token:
            data = '{"kind":"stage_suspended"}'
            connection.execute(
                """UPDATE network_activities
                SET state = ?, admission_token = NULL, permit_expires_at_utc_ns = NULL,
                    ended_at_utc_ns = ?, result_json = ? WHERE id = ?""",
                ("completed", now, data, identifier),
            )
            connection.execute(
                "INSERT INTO network_activity_events(id,network_activity_id,event_kind,recorded_at_utc_ns,data_json) VALUES (?,?,?,?,?)",
                (prepared.network_event_identifier, identifier, "completed", now, data),
            )
    same_stage = wait.continuation.identifier == lease.definition.identifier
    eligible = max(now, wait.continuation.not_before_utc_ns)
    previous = connection.execute(
        "SELECT execution FROM work_stages WHERE id=? AND state='running'",
        (lease.definition.identifier,),
    ).fetchone()
    if previous is not None:
        scheduler_activity_native.finished(
            connection,
            stage=lease.definition.identifier,
            execution=_integer(previous[0]),
            now=eligible,
            duration=None,
            outcome="released",
            minute_ns=scheduler_activity.MINUTE_NS,
            duration_buckets_ns=SCHEDULER_DURATION_BUCKETS_NS,
            rollup_row_cap=scheduler_activity.ROLLUP_ROW_CAP,
        )
    connection.execute(
        "UPDATE resident_sessions SET active_stage_token = NULL WHERE active_stage_token = (SELECT token FROM work_stages WHERE id = ?)",
        (lease.definition.identifier,),
    )
    connection.execute(
        """UPDATE work_stages SET state = ?, token = NULL, worker_identifier = NULL,
            coordination_scope = NULL, lease_expires_at_utc_ns = NULL, lease_json = NULL,
            eligible_at_utc_ns = ?, wait_kind = ?, wait_entered_at_utc_ns=? WHERE id = ?""",
        (
            "pending" if same_stage else "completed",
            eligible,
            wait.wait_kind.value if same_stage else None,
            eligible if same_stage else None,
            lease.definition.identifier,
        ),
    )
    scheduler_activity_native.after_transition(
        connection, eligible, minute_ns=scheduler_activity.MINUTE_NS
    )
    connection.execute(
        "UPDATE work_items SET lease_expires_at_utc_ns = ? WHERE id = ? AND lease_token = ?",
        (now, lease.definition.work_item_identifier, lease.token),
    )
    if not same_stage:
        _register_continuation(connection, wait, prepared, now)
        connection.execute(
            "UPDATE work_stages SET wait_kind = ?,wait_entered_at_utc_ns=? WHERE id = ?",
            (wait.wait_kind.value, now, wait.continuation.identifier),
        )
    if wait.progress_wait is not None:
        identifier = prepared.progress_identifier
        assert identifier is not None
        row = connection.execute(
            "SELECT digest,chunk_count FROM progress_wait_builds WHERE id=? AND source_token=? AND state='prepared'",
            (identifier, lease.token),
        ).fetchone()
        if row is None or row[0] != prepared.progress_digest:
            raise ValueError("Progress registration requires its exact prepared descriptor")
        connection.execute(
            "UPDATE progress_wait_builds SET stage_id=?,state='building',ticket=? WHERE id=?",
            (wait.continuation.identifier, work_progress_native.ticket(connection), identifier),
        )
        connection.execute(
            "UPDATE work_stages SET progress_waiting=1 WHERE id=? AND state='pending'",
            (wait.continuation.identifier,),
        )
        if _integer(row[1]) <= 1:
            work_progress_native.build_batch(connection, identifier, 128, now)
    _event(connection, prepared.suspended_event, "suspended", now)
