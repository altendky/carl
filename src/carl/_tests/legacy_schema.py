"""Keep synthetic historical fixtures free of later coordination schemas."""

# pyright: reportPrivateUsage=false

import sqlite3

from carl.io.fair_scheduling import FAIR_SCHEMA
from carl.io.logical_execution_storage import LOGICAL_EXECUTION_SCHEMA
from carl.io.scheduler_activity import SCHEDULER_SCHEMA
from carl.io.sqlite import (
    _ACTIVITY_NETWORK_INDEXES,
    _HISTORY_QUERY_INDEXES,
    _LOGICAL_PUBLIC_WORK_SCHEMA,
    _REFRESH_CONTEXT_INDEXES,
    _REVIEW_CLAIM_RECEIPT_INDEXES,
    _REVIEW_RETRACTION_SCHEMA,
)
from carl.io.work_progress import PROGRESS_SCHEMA

_REQUESTER_COLUMNS = (
    "    scheduling_json TEXT CHECK(scheduling_json IS NULL OR json_valid(scheduling_json)),\n",
    "    parent_work_identifier TEXT REFERENCES work_items(id),\n",
)


def without_fair_schema(schema: str) -> str:
    """Strip appended fairness DDL before executing a historical schema slice."""
    schema = (
        schema.removesuffix(_LOGICAL_PUBLIC_WORK_SCHEMA)
        .removesuffix(LOGICAL_EXECUTION_SCHEMA)
        .removesuffix(_REVIEW_RETRACTION_SCHEMA)
        .removesuffix(_REVIEW_CLAIM_RECEIPT_INDEXES)
        .removesuffix(_ACTIVITY_NETWORK_INDEXES)
        .removesuffix(_REFRESH_CONTEXT_INDEXES)
        .removesuffix(_HISTORY_QUERY_INDEXES)
        .removesuffix(SCHEDULER_SCHEMA)
        .removesuffix(PROGRESS_SCHEMA)
    )
    if not schema.endswith(FAIR_SCHEMA):
        raise ValueError("Historical schema fixture must contain the current fairness suffix")
    schema = schema.removesuffix(FAIR_SCHEMA)
    for definition in _REQUESTER_COLUMNS:
        schema = schema.replace(definition, "")
    schema = schema.replace(
        "    progress_waiting INTEGER NOT NULL DEFAULT 0 CHECK(progress_waiting IN (0,1)),\n", ""
    )
    schema = schema.replace("    wait_entered_at_utc_ns INTEGER,\n", "")
    schema = schema.replace(
        "    logical_cancel_pending INTEGER NOT NULL DEFAULT 0 CHECK(logical_cancel_pending IN (0,1)),\n",
        "",
    )
    schema = schema.replace(" AND logical_cancel_pending=0;", ";")
    return schema


def remove_fair_schema(connection: sqlite3.Connection) -> None:
    """Remove later coordination additions before a fixture emulates an older DB.

    Drop dependent objects first, preserving foreign-key enforcement, evidence,
    requester history and the fixture's historical metadata/upgrade assertions.
    """
    _ = connection.execute("DROP VIEW IF EXISTS logical_work_public_state")
    triggers = connection.execute(
        "SELECT name FROM sqlite_schema WHERE type='trigger' AND (name GLOB 'fair_*' OR name GLOB 'progress_*' OR name GLOB 'scheduler_*' OR name GLOB 'logical_*')"
    ).fetchall()
    for (name,) in triggers:
        escaped = str(name).replace('"', '""')
        connection.execute(f'DROP TRIGGER "{escaped}"')
    for name in (
        "review_listing_retractions",
        "logical_wait_members",
        "logical_wait_groups",
        "logical_waits",
        "logical_request_authorizations",
        "logical_request_budgets",
        "logical_execution_commands",
        "logical_executions",
        "execution_coordinator",
        "logical_runtime_status",
        "scheduler_waits",
        "scheduler_executions",
        "scheduler_rollups",
        "scheduler_cooldowns",
        "scheduler_gauges",
        "scheduler_meta",
        "progress_wait_members",
        "progress_wait_groups",
        "progress_wait_source_chunks",
        "progress_wait_builds",
        "progress_notifications",
        "consumer_group_progress",
        "work_consumer_edges",
        "work_progress_revisions",
        "progress_notification_clock",
        "work_progress_clock",
        "fair_cpu_drains",
        "fair_admissions",
        "fair_offers",
        "fair_ready",
        "fair_unowned",
        "work_scheduling",
        "fair_root_service",
        "fair_workspace_service",
        "fair_lanes",
        "fair_scopes",
        "fair_roots",
        "fair_initial_resources",
    ):
        connection.execute(f'DROP TABLE IF EXISTS "{name}"')
    for name in (
        "work_stages_progress_ready",
        "work_stages_progress_sleep",
        "work_items_completed_acquisition",
        "work_events_terminal_time",
        "work_requests_refresh_work",
        "work_requests_refresh_run",
        "work_items_completed_facebook_image_extraction",
        "network_activities_status",
        "review_mutation_requests_acquired_claim",
    ):
        connection.execute(f'DROP INDEX IF EXISTS "{name}"')
    work_columns = {row[1] for row in connection.execute("PRAGMA table_info(work_items)")}
    if "logical_cancel_pending" in work_columns:
        _ = connection.execute("DROP INDEX IF EXISTS work_items_active_deduplication")
        _ = connection.execute("ALTER TABLE work_items DROP COLUMN logical_cancel_pending")
        _ = connection.execute(
            "CREATE UNIQUE INDEX work_items_active_deduplication ON work_items(kind_parts_json,deduplication_identity_json) WHERE state IN ('pending','leased')"
        )
    stages = {row[1] for row in connection.execute("PRAGMA table_info(work_stages)")}
    if "progress_waiting" in stages:
        connection.execute("ALTER TABLE work_stages DROP COLUMN progress_waiting")
    if "wait_entered_at_utc_ns" in stages:
        connection.execute("ALTER TABLE work_stages DROP COLUMN wait_entered_at_utc_ns")
    columns = {row[1] for row in connection.execute("PRAGMA table_info(work_requests)")}
    for name in ("scheduling_json", "parent_work_identifier"):
        if name in columns:
            connection.execute(f'ALTER TABLE work_requests DROP COLUMN "{name}"')
