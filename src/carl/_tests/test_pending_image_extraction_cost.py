"""Pending image lookup scales with live extractions, not completed history."""

# Seed only scheduling metadata and count SQLite VM work on the real reader.
# pyright: reportPrivateUsage=false

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, cast

import apsw
import pytest

from carl.core.json import encode_json
from carl.io.sqlite import Database

if TYPE_CHECKING:
    from apsw import Connection

pytestmark = pytest.mark.anyio
COLLECT = '["carl","facebook","work","collect_image"]'
EXTRACT = '["carl","facebook","work","extract_image"]'


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


def _seed(connection: Connection, *, history: int = 0) -> None:
    statement = """INSERT INTO work_items(id,kind_parts_json,payload_schema_version,payload_json,
        deduplication_identity_json,state,priority,eligible_at_utc_ns,created_at_utc_ns,result_json)
        VALUES(?,?,1,?,? ,?,0,0,?,?)"""
    if history:
        _ = connection.executemany(
            statement,
            (
                (
                    f"history-{index}",
                    COLLECT,
                    "{}",
                    encode_json([str(index)]),
                    "completed",
                    index,
                    encode_json({"extraction_work_identifier": f"finished-{index}"}),
                )
                for index in range(history)
            ),
        )
        return
    _ = connection.executemany(
        statement,
        (
            (identifier, EXTRACT, "{}", encode_json([identifier]), state, 0, None)
            for identifier, state in (
                ("pending-a", "pending"),
                ("pending-b", "pending"),
                ("done", "completed"),
                ("cancelled", "cancelled"),
            )
        ),
    )
    _ = connection.executemany(
        statement,
        (
            (
                f"collection-{index}",
                COLLECT,
                encode_json({"reference": {"photo_id": photo, "original_url": url}}),
                encode_json([f"collection-{index}"]),
                "completed",
                index,
                encode_json({"extraction_work_identifier": extraction}),
            )
            for index, (extraction, photo, url) in enumerate(
                (
                    ("pending-a", "photo-a", "https://example.org/a"),
                    ("pending-b", None, "https://example.org/b"),
                    ("pending-b", None, "https://example.org/b"),
                    ("done", "done", "https://example.org/done"),
                    ("cancelled", "cancelled", "https://example.org/cancelled"),
                )
            )
        ),
    )


async def _measure(database: Database) -> tuple[dict[tuple[str | None, str], tuple[str, ...]], int]:
    steps = 0

    def profile(event: dict[str, object]) -> None:
        nonlocal steps
        status = cast(dict[str, int], event["stmt_status"])
        steps += status["SQLITE_STMTSTATUS_VM_STEP"]

    async with database._connections.reader() as connection:
        await connection.trace_v2(apsw.SQLITE_TRACE_PROFILE, profile, id="pending-image-cost")
        try:
            values = await database.pending_facebook_image_extractions()
        finally:
            await connection.trace_v2(0, None, id="pending-image-cost")
    assert steps > 0
    return values, steps


async def test_pending_lookup_preserves_keys_order_and_ignores_archived_history(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        await database._connections.run_write(_seed)
        before, baseline_cost = await _measure(database)
        assert before == {
            ("photo-a", "https://example.org/a"): ("pending-a",),
            (None, "https://example.org/b"): ("pending-b", "pending-b"),
        }
        await database._connections.run_write(_seed, history=20_000)
        after, history_cost = await _measure(database)
        assert after == before
        assert history_cost < baseline_cost + 500
        assert history_cost < 2_000
