"""Membership paging narrows retained evidence before bounded browsing hydration."""

# Query plans and VM costs exercise the exact production membership statement.
# pyright: reportPrivateUsage=false

import json
from pathlib import Path
from time import time_ns
from typing import cast
from uuid import uuid4

import apsw
import pytest

from carl._tests.test_marketplace_listing import _publish, _record
from carl._tests.test_mixed_workspace import _complete
from carl.core.json import encode_json
from carl.core.models import RecordDraft
from carl.core.work import SchedulingScope, SchedulingScopeKind, WorkDefinition, WorkRequester
from carl.io.sqlite import Database
from carl.io.workspace_listing_scan import listing_candidates, listing_parent_runs
from carl.marketplace_projection import _boundary

pytestmark = pytest.mark.anyio


def _facebook(identifier: str, kind: str, **value: object) -> RecordDraft:
    return RecordDraft(
        identifier=identifier,
        kind=("carl", "facebook", kind),
        schema_version=1,
        value=value,
    )


async def _seed(database: Database) -> int:
    await _publish(
        database,
        (
            _facebook("fb-a", "search_run", search_run_identifier="internal-a"),
            _facebook("fb-b", "search_run", search_run_identifier="internal-b"),
            _record("ebay-run", "search_run"),
            _facebook(
                "card-a-100",
                "search_listing_occurrence",
                search_run_identifier="internal-a",
                listing_identifier="100",
                original={"title": "Camera", "location": "York, PA"},
            ),
            _facebook(
                "card-a-100-repeat",
                "search_listing_occurrence",
                search_run_identifier="internal-a",
                listing_identifier="100",
                original={"title": "Camera", "location": "York, PA"},
            ),
            _facebook(
                "card-b-100",
                "search_listing_occurrence",
                search_run_identifier="internal-b",
                listing_identifier="100",
                original={"title": "Camera", "location": "York, PA"},
            ),
            _facebook(
                "card-a-200",
                "search_listing_occurrence",
                search_run_identifier="internal-a",
                listing_identifier="200",
                original={"title": "Lens", "location": "Reading, PA"},
            ),
            _facebook(
                "card-a-collision",
                "search_listing_occurrence",
                search_run_identifier="internal-a",
                listing_identifier="256123456789",
                original={"title": "Tripod", "location": "York, PA"},
            ),
            _record(
                "ebay-card",
                "search_listing_occurrence",
                search_run_record_identifier="ebay-run",
                item_identifier="256123456789",
                title="Camera",
                location_text="York, PA",
            ),
        ),
    )
    return await _boundary(database)


async def test_distinct_membership_keyset_preserves_actual_runs_and_marketplace_identity(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        boundary = await _seed(database)
        first = await listing_candidates(
            database,
            ("fb-a", "fb-b", "ebay-run"),
            boundary=boundary,
            after_identifier="",
            limit=2,
        )
        assert first == (("100", ("fb-a", "fb-b")), ("200", ("fb-a",)))
        following = await listing_candidates(
            database,
            ("fb-a", "fb-b", "ebay-run"),
            boundary=boundary,
            after_identifier="200",
            limit=2,
        )
        assert following == (
            ("256123456789", ("fb-a",)),
            ("ebay:256123456789", ("ebay-run",)),
        )


async def test_snapshot_boundary_excludes_later_members_and_later_filter_evidence(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        boundary = await _seed(database)
        await _publish(
            database,
            (
                _facebook(
                    "late-card",
                    "search_listing_occurrence",
                    search_run_identifier="internal-a",
                    listing_identifier="300",
                    original={"title": "New", "location": "Hickory, NC"},
                ),
                _facebook(
                    "late-observation",
                    "listing_observation",
                    listing_id="100",
                    fields={"location_text": "Hickory, NC"},
                ),
            ),
        )
        frozen = await listing_candidates(
            database,
            ("fb-a",),
            boundary=boundary,
            after_identifier="",
            limit=501,
            location_query="Hickory",
        )
        assert frozen == ()
        current = await listing_candidates(
            database,
            ("fb-a",),
            boundary=await _boundary(database),
            after_identifier="",
            limit=501,
            location_query="Hickory",
        )
        assert tuple(identifier for identifier, _ in current) == ("100", "300")


@pytest.mark.parametrize("query", ("York", "YORK", " York  PA "))
async def test_ascii_preselection_narrows_both_marketplaces(tmp_path: Path, query: str) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        boundary = await _seed(database)
        found = await listing_candidates(
            database,
            ("fb-a", "ebay-run"),
            boundary=boundary,
            after_identifier="",
            limit=501,
            location_query=query,
        )
        assert tuple(identifier for identifier, _ in found) == (
            "100",
            "256123456789",
            "ebay:256123456789",
        )


async def test_location_tokens_match_values_instead_of_json_property_names(tmp_path: Path) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        _ = await _seed(database)
        async with database._connections.writer() as connection:
            row = await (
                await connection.execute(
                    "SELECT value_json FROM records WHERE object_id='card-a-200'"
                )
            ).fetchone()
            assert row is not None
            value = json.loads(str(row[0]))
            value["page_ordinal"] = 1
            value["original"]["location"] = "Reading, OH"
            _ = await connection.execute(
                "UPDATE records SET value_json=? WHERE object_id='card-a-200'",
                (encode_json(value),),
            )
        found = await listing_candidates(
            database,
            ("fb-a", "ebay-run"),
            boundary=await _boundary(database),
            after_identifier="",
            limit=501,
            location_query="PA",
        )
        assert tuple(identifier for identifier, _ in found) == (
            "100",
            "256123456789",
            "ebay:256123456789",
        )


async def test_text_and_location_can_match_different_records(tmp_path: Path) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        _ = await _seed(database)
        await _publish(
            database,
            (
                _facebook(
                    "observation",
                    "listing_observation",
                    listing_id="100",
                    fields={"title": "Telescope"},
                ),
            ),
        )
        found = await listing_candidates(
            database,
            ("fb-a",),
            boundary=await _boundary(database),
            after_identifier="",
            limit=501,
            text_query="Telescope",
            location_query="York",
        )
        assert found == (("100", ("fb-a",)),)


async def test_unicode_casefold_and_escaped_ascii_remain_conservative(tmp_path: Path) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        _ = await _seed(database)
        await _publish(
            database,
            (
                _facebook(
                    "unicode-observation",
                    "listing_observation",
                    listing_id="200",
                    fields={"title": "Straße café"},
                ),
            ),
        )
        boundary = await _boundary(database)
        folded = await listing_candidates(
            database,
            ("fb-a",),
            boundary=boundary,
            after_identifier="",
            limit=501,
            text_query="strasse",
        )
        assert ("200", ("fb-a",)) in folded
        unicode_query = await listing_candidates(
            database,
            ("fb-a",),
            boundary=boundary,
            after_identifier="",
            limit=501,
            text_query="café",
        )
        assert len(unicode_query) == 3
        async with database._connections.writer() as connection:
            _ = await connection.execute(
                "UPDATE records SET value_json=replace(value_json,?,?) WHERE object_id='card-a-100'",
                ("York", r"\u0059ork"),
            )
        escaped = await listing_candidates(
            database,
            ("fb-a",),
            boundary=boundary,
            after_identifier="",
            limit=501,
            location_query="York",
        )
        assert ("100", ("fb-a",)) in escaped


async def test_completed_parent_map_obeys_event_and_object_boundaries(tmp_path: Path) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        await _publish(
            database,
            (
                _facebook("root", "search_run"),
                _facebook("alternative", "search_run"),
                _facebook("child", "search_run"),
                _record("ebay-parent", "search_run"),
                _record("ebay-child", "search_run"),
            ),
        )
        boundary = await _boundary(database)

        async def refresh(
            identifier: str, parent: str, child: str, provider: str = "facebook"
        ) -> None:
            kind = ("carl", provider, "work", "refresh_search")
            _ = await database.enqueue_work(
                WorkDefinition(
                    identifier=identifier,
                    kind=kind,
                    payload_schema_version=1,
                    payload={"base_search_run_record_identifier": parent},
                    deduplication_identity=(identifier,),
                    not_before_utc_ns=0,
                    scopes=(
                        SchedulingScope(kind=SchedulingScopeKind.OVERALL, identity=()),
                        SchedulingScope(kind=SchedulingScopeKind.WORK_KIND, identity=kind),
                    ),
                ),
                WorkRequester(
                    request_identifier=str(uuid4()),
                    kind=("test",),
                    identifier=identifier,
                    context={},
                ),
                event_identifier=str(uuid4()),
                enqueued_at_utc_ns=time_ns(),
            )
            await _complete(
                database,
                identifier,
                result={"refreshed_search_run_record_identifier": child},
            )

        await refresh("first", "root", "child")
        first_completion = await database.current_completion_boundary()
        await refresh("second", "alternative", "child")
        await refresh("ebay", "ebay-parent", "ebay-child", "ebay")
        await refresh("wrong-provider", "ebay-parent", "ebay-child")
        assert await listing_parent_runs(database, as_of=first_completion, boundary=boundary) == {
            "child": "root"
        }
        assert await listing_parent_runs(
            database, as_of=await database.current_completion_boundary(), boundary=boundary
        ) == {"child": "alternative", "ebay-child": "ebay-parent"}
        await _publish(database, (_facebook("late-child", "search_run"),))
        await refresh("late", "root", "late-child")
        assert "late-child" not in await listing_parent_runs(
            database, as_of=await database.current_completion_boundary(), boundary=boundary
        )


def _noise(connection: apsw.Connection, operation: str) -> None:
    _ = connection.executemany(
        "INSERT INTO objects VALUES(?,'record',?,?)",
        (
            (f"noise-{index}", '["carl","ebay","search_listing_occurrence"]', operation)
            for index in range(20_000)
        ),
    )
    _ = connection.executemany(
        "INSERT INTO records VALUES(?,1,?)",
        (
            (
                f"noise-{index}",
                encode_json(
                    {
                        "search_run_record_identifier": f"unrelated-{index}",
                        "item_identifier": str(256000000000 + index),
                    }
                ),
            )
            for index in range(20_000)
        ),
    )


async def test_membership_seeks_run_indexes_without_hydrating_unrelated_history(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        _ = await _seed(database)

        async def measure() -> tuple[int, tuple[str, ...]]:
            steps = 0
            statements: list[tuple[str, object]] = []

            def count() -> bool:
                nonlocal steps
                steps += 1
                return False

            def trace(_cursor: object, statement: str, bindings: object) -> bool:
                if "WITH requested_runs" in statement:
                    statements.append((statement, bindings))
                return True

            async with database._connections.reader() as connection:
                await connection.set_progress_handler(count, nsteps=1, id="workspace-member-cost")
                connection.set_exec_trace(trace)
                try:
                    found = await listing_candidates(
                        database,
                        ("fb-a", "ebay-run"),
                        boundary=await _boundary(database),
                        after_identifier="",
                        limit=501,
                    )
                finally:
                    await connection.set_progress_handler(None, id="workspace-member-cost")
                    connection.set_exec_trace(None)
                assert len(found) == 4
                statement, bindings = statements[0]
                rows = await (
                    await connection.execute(
                        "EXPLAIN QUERY PLAN " + statement, cast("apsw.Bindings | None", bindings)
                    )
                ).fetchall()
            return steps, tuple(str(row[-1]) for row in rows)

        baseline, _ = await measure()
        async with database._connections.reader() as connection:
            operation = await (
                await connection.execute(
                    "SELECT created_by_operation_id FROM objects WHERE id='ebay-run'"
                )
            ).fetchone()
        assert operation is not None
        await database._connections.run_write(_noise, str(operation[0]))
        loaded, plan = await measure()
        assert loaded < baseline + 100, plan
        assert loaded < 5_000
        assert any(
            "SEARCH occurrence USING INDEX records_marketplace_source_run (<expr>=?)" in line
            for line in plan
        )
        assert any(
            "SEARCH occurrence USING" in line and "records_search_occurrence_run_position" in line
            for line in plan
        )
        assert not any("SCAN occurrence" in line for line in plan)
