"""Review-head lookup seeks retractions without scanning unrelated review history."""

# Seed archived immutable JSON evidence and measure the actual production query.
# pyright: reportPrivateUsage=false

from pathlib import Path
from typing import cast

import apsw
import pytest

from carl._tests.test_mixed_bulk_review import _workspace
from carl._tests.test_review_workspace import _provenance
from carl.core.json import encode_json
from carl.core.models import CodeProvenance
from carl.core.review_retractions import LISTING_REVIEW_RETRACTION_KIND
from carl.core.review_workspace import (
    LISTING_REVIEW_KIND,
    RecordWorkspaceBulkReviewRequest,
    ReviewDisposition,
)
from carl.io.sqlite import Database
from carl.review import ReviewApplication

pytestmark = pytest.mark.anyio


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


async def _code_provenance() -> CodeProvenance:
    return _provenance()


def _seed_history(connection: apsw.Connection, source_operation: str) -> None:
    _ = connection.executemany(
        "INSERT INTO objects VALUES(?,'record',?,?)",
        (
            (
                f"unrelated-review-{index}",
                encode_json(list(LISTING_REVIEW_KIND)),
                source_operation,
            )
            for index in range(20_000)
        ),
    )
    _ = connection.executemany(
        "INSERT INTO records VALUES(?,1,?)",
        ((f"unrelated-review-{index}", encode_json({"archive": index})) for index in range(20_000)),
    )
    _ = connection.executemany(
        "INSERT INTO objects VALUES(?,'record',?,?)",
        (
            (
                f"archived-retraction-{index}",
                encode_json(list(LISTING_REVIEW_RETRACTION_KIND)),
                source_operation,
            )
            for index in range(20_000)
        ),
    )
    _ = connection.executemany(
        "INSERT INTO records VALUES(?,1,?)",
        (
            (
                f"archived-retraction-{index}",
                encode_json({"review_record_identifier": f"unrelated-review-{index}"}),
            )
            for index in range(20_000)
        ),
    )
    _ = connection.executemany(
        "INSERT INTO review_listing_retractions(review_record_id,retraction_record_id) VALUES(?,?)",
        ((f"unrelated-review-{index}", f"archived-retraction-{index}") for index in range(20_000)),
    )


async def test_latest_review_heads_seek_retractions_among_twenty_thousand_archived_records(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path, code_provenance=_code_provenance)
        workspace = await _workspace(app, 1)
        source = await app.record_workspace_bulk_review(
            RecordWorkspaceBulkReviewRequest(
                request_identifier="source",
                workspace_record_identifier=workspace.record_identifier,
                disposition=ReviewDisposition.REJECTED,
            )
        )
        identifier = "100000000000"
        heads = await database.latest_listing_reviews(
            workspace_record_identifier=workspace.record_identifier,
            listing_identifiers=(identifier,),
        )
        assert identifier in heads
        # Another record kind with the same target must not retract a review.
        async with database._connections.writer() as connection:
            await connection.execute(
                "INSERT INTO objects VALUES('not-a-retraction','record',?,?)",
                (encode_json(["test", "ordinary_record"]), source.operation_identifier),
            )
            await connection.execute(
                "INSERT INTO records VALUES('not-a-retraction',1,?)",
                (encode_json({"review_record_identifier": heads[identifier].record_identifier}),),
            )

        async def measure() -> tuple[int, tuple[str, ...]]:
            steps = 0
            statements: list[tuple[str, object]] = []

            def progress() -> bool:
                nonlocal steps
                steps += 1
                return False

            def trace(_cursor: object, statement: str, bindings: object) -> bool:
                if "FROM records AS review_record" in statement:
                    statements.append((statement, bindings))
                return True

            async with database._connections.reader() as connection:
                connection.set_exec_trace(trace)
                await connection.set_progress_handler(
                    progress, nsteps=1, id="review-retraction-cost"
                )
                try:
                    assert (
                        await database.latest_listing_reviews(
                            workspace_record_identifier=workspace.record_identifier,
                            listing_identifiers=(identifier,),
                        )
                        == heads
                    )
                finally:
                    await connection.set_progress_handler(None, id="review-retraction-cost")
                    connection.set_exec_trace(None)
                assert len(statements) == 1
                statement, bindings = statements[0]
                plan = await (
                    await connection.execute(
                        "EXPLAIN QUERY PLAN " + statement,
                        cast("tuple[apsw.SQLiteValue, ...]", bindings),
                    )
                ).fetchall()
            return steps, tuple(str(row[3]) for row in plan)

        baseline, _ = await measure()
        await database._connections.run_write(_seed_history, source.operation_identifier)
        history_cost, plan = await measure()
        assert any(
            "SEARCH retraction" in detail and "review_record_id=?" in detail for detail in plan
        ), plan
        assert not any("SCAN retraction" in detail for detail in plan), plan
        assert history_cost < baseline + 500
        assert history_cost < 2_000
