"""Projection membership queries seek active runs without scanning unrelated cards."""

# Native VM counts verify the physical lookup independently of wall-clock timing.
# pyright: reportPrivateUsage=false

from pathlib import Path
from typing import cast

import apsw
import pytest

from carl._tests.test_mixed_bulk_review import _workspace
from carl._tests.test_review_bulk_claim_ownership import _provenance_async
from carl.core.json import encode_json
from carl.io.sqlite import Database
from carl.review import ReviewApplication

pytestmark = pytest.mark.anyio


@pytest.mark.parametrize("kind", ("candidates", "occurrences"))
async def test_membership_seeks_only_requested_run_cards(tmp_path: Path, kind: str) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path, code_provenance=_provenance_async)
        _ = await _workspace(app, 1)
        as_of = await database.current_completion_boundary()

        async def measure() -> tuple[int, tuple[str, ...]]:
            steps = 0
            statements: list[tuple[str, tuple[apsw.SQLiteValue, ...]]] = []

            def progress() -> bool:
                nonlocal steps
                steps += 1
                return steps > 50_000

            def trace(_cursor: object, statement: str, bindings: object) -> bool:
                if "WITH requested_runs AS MATERIALIZED" in statement:
                    statements.append((statement, cast("tuple[apsw.SQLiteValue, ...]", bindings)))
                return True

            async with database._connections.reader() as connection:
                await connection.set_progress_handler(progress, 1, id="projection-membership-cost")
                connection.set_exec_trace(trace)
                try:
                    if kind == "candidates":
                        candidates = await database.facebook_projection_membership_candidates(
                            (("fb-run", "fb-internal"),),
                            as_of_completion_sequence=as_of,
                            maximum_listings=101,
                        )
                        identifiers = tuple(
                            item.candidate.listing_identifier for item in candidates
                        )
                    else:
                        occurrences = await database.facebook_projection_membership_occurrences(
                            ("100000000000",),
                            (("fb-run", "fb-internal"),),
                            as_of_completion_sequence=as_of,
                        )
                        identifiers = tuple(item.listing_identifier for item in occurrences)
                finally:
                    await connection.set_progress_handler(None, id="projection-membership-cost")
                    connection.set_exec_trace(None)
                assert identifiers == ("100000000000",)
                assert len(statements) == 1
                statement, bindings = statements[0]
                rows = await (
                    await connection.execute("EXPLAIN QUERY PLAN " + statement, bindings)
                ).fetchall()
            return steps, tuple(str(row[-1]) for row in rows)

        baseline, _ = await measure()

        def unrelated_cards(connection: apsw.Connection) -> None:
            operation = next(
                connection.execute("SELECT created_by_operation_id FROM objects WHERE id='fb-run'")
            )[0]
            _ = connection.executemany(
                "INSERT INTO objects VALUES(?,'record',?,?)",
                (
                    (f"noise-{index}", '["carl","facebook","search_listing_occurrence"]', operation)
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
                                "listing_identifier": str(900000000000 + index),
                                "search_run_identifier": "fb-internal"
                                if kind == "occurrences"
                                else f"unrelated-{index}",
                                "page_ordinal": 0,
                                "edge_index": index,
                            }
                        ),
                    )
                    for index in range(20_000)
                ),
            )
            _ = connection.executemany(
                "INSERT INTO objects VALUES(?,'record',?,?)",
                (
                    (f"noise-run-{index}", '["carl","facebook","search_run"]', operation)
                    for index in range(20_000)
                ),
            )
            _ = connection.executemany(
                "INSERT INTO records VALUES(?,1,?)",
                (
                    (
                        f"noise-run-{index}",
                        encode_json({"search_run_identifier": f"unrelated-run-{index}"}),
                    )
                    for index in range(20_000)
                ),
            )
            unrelated_work = next(
                connection.execute(
                    "SELECT owner.work_item_id FROM work_operations AS owner JOIN objects AS object ON object.created_by_operation_id=owner.operation_id WHERE object.id='ebay-run'"
                )
            )[0]
            _ = connection.executemany(
                "INSERT INTO work_events(id,work_item_id,event_kind,recorded_at_utc_ns,data_json) VALUES(?,?,'completed',1,'{}')",
                ((f"noise-event-{index}", unrelated_work) for index in range(20_000)),
            )

        await database._connections.run_write(unrelated_cards)
        as_of = await database.current_completion_boundary()
        async with database._connections.writer() as connection:
            await connection.execute("ANALYZE")
        # SQLite reloads sqlite_stat1/stat4 while preparing the first statement
        # after ANALYZE. Measure the steady query, not that statistics reload.
        async with database._connections.reader():
            _ = await measure()
            loaded, plan = await measure()
        assert loaded < baseline + 100, f"{baseline=} {loaded=}\n" + "\n".join(plan)
        index = (
            "records_search_occurrence_run_position"
            if kind == "candidates"
            else "records_search_occurrence_listing"
        )
        assert any(f"SEARCH occurrence USING INDEX {index} (<expr>=?)" in step for step in plan), (
            plan
        )
        assert any(
            "SEARCH occurrence_object USING INDEX sqlite_autoindex_objects_1 (id=?)" in step
            for step in plan
        ), plan
        assert any(
            "SEARCH run USING INDEX sqlite_autoindex_objects_1 (id=?)" in step for step in plan
        ), plan
        assert any(
            "SEARCH completed USING INDEX work_events_work_item (work_item_id=? AND sequence<?)"
            in step
            for step in plan
        ), plan
        assert not any("SEARCH run USING INDEX objects_kind" in step for step in plan), plan
        assert not any("SCAN occurrence " in step for step in plan), plan
