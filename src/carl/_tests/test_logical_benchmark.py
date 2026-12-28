"""Equivalent real image handlers exercise both private scheduler paths."""

# Measure real outer writes while inspecting the private benchmark instrumentation.
# pyright: reportPrivateUsage=false

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

import pytest

from carl.core.benchmark import BenchmarkConfig, BenchmarkScenario
from carl.io.db import DatabaseConnections
from carl.io.logical_benchmark import _measure_writer, run_logical_benchmark

if TYPE_CHECKING:
    import apsw

pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend() -> str:
    return "trio"


async def test_real_image_handlers_keep_evidence_and_capture_counts(tmp_path: Path) -> None:
    result = await run_logical_benchmark(
        BenchmarkConfig(
            scenario=BenchmarkScenario.HTTP_IMAGES,
            items=2,
            image_width=16,
            image_height=16,
            chunk_delay_ms=0,
        ),
        root=tmp_path,
        repository_root=Path(__file__).resolve().parents[3],
    )
    assert result.runtime == "logical"
    assert result.completed == result.capture_invocations == result.verified_images == 2
    assert result.elapsed_ns > 0
    assert result.writer_transactions > 0
    assert result.writer_transaction_ns > 0
    assert result.ledger_rows["work_stages"] == 0
    assert result.ledger_rows["stage_attempts"] == 0
    assert result.ledger_rows["stage_events"] == 0
    assert result.ledger_rows["resource_permits"] == 0
    assert result.ledger_rows["fair_admissions"] == 0
    assert result.ledger_rows["logical_execution_commands"] == 8
    assert result.ledger_rows["logical_request_authorizations"] == 2


def _insert(connection: apsw.Connection, value: int, *, prefix: str = "row") -> str:
    _ = connection.execute("INSERT INTO counter(value) VALUES (?)", (value,))
    return f"{prefix}-{value}"


async def test_writer_measurement_counts_outer_native_and_legacy_writes_once(
    tmp_path: Path,
) -> None:
    async with DatabaseConnections.managed(tmp_path / "counter.sqlite3") as connections:
        await connections.run_write(
            lambda connection: connection.execute("CREATE TABLE counter(value)").close()
        )
        async with _measure_writer(connections) as cost:
            assert await connections.run_write(_insert, 1, prefix="native") == "native-1"
            assert cost.transactions == 1
            async with connections.writer() as writer:
                _ = await writer.execute("INSERT INTO counter(value) VALUES (2)")
                assert await connections.run_write(_insert, 3) == "row-3"
                async with connections.writer() as nested:
                    _ = await nested.execute("INSERT INTO counter(value) VALUES (4)")
            assert cost.transactions == 2
            assert await connections.run_read(
                lambda connection: connection.execute(
                    "SELECT value FROM counter ORDER BY value"
                ).fetchall()
            ) == [(1,), (2,), (3,), (4,)]
            assert cost.transactions == 2 and cost.transaction_ns > 0
        measured = (cost.transactions, cost.transaction_ns)
        assert await connections.run_write(_insert, 5) == "row-5"
        async with connections.writer() as writer:
            _ = await writer.execute("INSERT INTO counter(value) VALUES (6)")
        assert (cost.transactions, cost.transaction_ns) == measured


@pytest.mark.parametrize("native", (False, True))
async def test_failed_outer_write_is_measured_and_instrumentation_restored(
    tmp_path: Path, native: bool
) -> None:
    async with DatabaseConnections.managed(tmp_path / "counter.sqlite3") as connections:
        await connections.run_write(
            lambda connection: connection.execute("CREATE TABLE counter(value)").close()
        )

        def fail(connection: apsw.Connection) -> None:
            _insert(connection, 1)
            raise ValueError("failed measured write")

        cost = None
        with pytest.raises(ValueError, match="failed measured write"):
            async with _measure_writer(connections) as cost:
                if native:
                    await connections.run_write(fail)
                else:
                    async with connections.writer() as writer:
                        _ = await writer.execute("INSERT INTO counter(value) VALUES (1)")
                        raise ValueError("failed measured write")
        assert cost is not None and cost.transactions == 1 and cost.transaction_ns > 0
        assert (
            await connections.run_read(
                lambda connection: connection.execute("SELECT value FROM counter").fetchall()
            )
            == []
        )
        measured = (cost.transactions, cost.transaction_ns)
        assert await connections.run_write(_insert, 2) == "row-2"
        assert (cost.transactions, cost.transaction_ns) == measured
