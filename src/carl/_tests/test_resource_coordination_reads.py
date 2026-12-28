"""Resource ownership uses live coordination state beside frozen evidence reads."""

# Inspect the transaction boundary while exercising real resource and MCP adapters.
# pyright: reportPrivateUsage=false

from pathlib import Path

import anyio
import apsw
import httpx
import pytest
from mcp import Client

from carl._tests.test_mixed_bulk_review import _workspace
from carl._tests.test_review_workspace import _provenance
from carl._tests.test_travel_service import _configured
from carl.core.json import encode_json
from carl.core.models import CodeProvenance
from carl.core.resources import ResourceRequest
from carl.core.workspace_route_refresh import (
    RequestWorkspaceRouteRefresh,
    WorkspaceRouteRefreshResult,
)
from carl.io.db import DatabaseConnections
from carl.io.resource_permits import run_cpu
from carl.io.routing import ConfiguredTravelService
from carl.io.sqlite import Database
from carl.io.travel_queries import TravelQueries
from carl.mcp_server import build_server
from carl.review import ReviewApplication

pytestmark = pytest.mark.anyio


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


async def _acquire(database: Database, token: str) -> None:
    assert (
        await database.try_acquire_resource_permit(
            scope="test-live-coordination",
            token=token,
            owner="owner",
            requests=(ResourceRequest(name="cpu"),),
            capacities={"cpu": 1},
            now_utc_ns=10,
            lease_duration_ns=10,
        )
        is not None
    )


def _values(connection: apsw.Connection) -> tuple[int, ...]:
    return tuple(row[0] for row in connection.execute("SELECT value FROM counter ORDER BY value"))


async def test_coordination_read_is_fresh_without_borrowing_another_reader(tmp_path: Path) -> None:
    async with DatabaseConnections.managed(tmp_path / "counter.sqlite3", reader_count=1) as pool:
        async with pool.writer() as writer:
            await writer.execute("CREATE TABLE counter(value INTEGER NOT NULL) STRICT")
            await writer.execute("INSERT INTO counter VALUES (1)")
        async with pool.reader() as reader:
            assert await pool.run_read(_values) == (1,)
            await pool.run_write(
                lambda connection: tuple(connection.execute("INSERT INTO counter VALUES (2)"))
            )
            statements: list[str] = []

            def trace(_cursor: apsw.Cursor, statement: str, _bindings: object) -> bool:
                statements.append(statement)
                return True

            pool._writer.set_exec_trace(trace)
            try:
                with anyio.fail_after(5):
                    assert await pool.run_coordination_read(_values) == (1, 2)
            finally:
                pool._writer.set_exec_trace(None)
            assert await pool.run_read(_values) == (1,)
            assert await reader.in_transaction
            assert "BEGIN DEFERRED" in statements
            assert "BEGIN IMMEDIATE" not in statements
            assert pool._writer.transaction_mode == "IMMEDIATE"


async def test_cpu_admission_sees_its_new_lease_beside_a_frozen_reader(tmp_path: Path) -> None:
    async with Database.managed(
        tmp_path / "admission.sqlite3", initialize=True, reader_count=1
    ) as database:
        async with database._connections.reader() as reader:
            assert await (
                await reader.execute("SELECT count(*) FROM resource_permits")
            ).fetchone() == (0,)
            with anyio.fail_after(5):
                assert await run_cpu(lambda: 42) == 42
            # Fresh coordination must not thaw the caller's evidence snapshot.
            assert await (
                await reader.execute("SELECT count(*) FROM resource_permits")
            ).fetchone() == (0,)
        async with database._connections.reader() as reader:
            assert await (
                await reader.execute("SELECT count(*) FROM resource_permits WHERE state='held'")
            ).fetchone() == (0,)


async def test_renewal_and_revocation_are_visible_beside_a_stale_reader(tmp_path: Path) -> None:
    async with Database.managed(
        tmp_path / "revocation.sqlite3", initialize=True, reader_count=1
    ) as database:
        await _acquire(database, "visible")
        async with database._connections.reader() as reader:
            assert await (
                await reader.execute(
                    "SELECT state,expires_at_utc_ns FROM resource_permits WHERE token='visible'"
                )
            ).fetchone() == ("held", 20)
            assert (
                await database.renew_resource_permit(
                    token="visible", owner="owner", now_utc_ns=15, lease_duration_ns=100
                )
                is not None
            )
            with anyio.fail_after(5):
                assert await database.validate_resource_permit(
                    token="visible", owner="owner", now_utc_ns=30
                )
                assert not await database.validate_resource_permit(
                    token="visible", owner="stranger", now_utc_ns=30
                )
                assert not await database.validate_resource_permit(
                    token="visible", owner="owner", now_utc_ns=115
                )
                assert await database.release_resource_permit(token="visible", owner="owner")
                assert not await database.validate_resource_permit(
                    token="visible", owner="owner", now_utc_ns=30
                )
            assert await (
                await reader.execute(
                    "SELECT state,expires_at_utc_ns FROM resource_permits WHERE token='visible'"
                )
            ).fetchone() == ("held", 20)


async def test_validation_joins_an_uncommitted_writer_and_preserves_rollback(
    tmp_path: Path,
) -> None:
    async with Database.managed(
        tmp_path / "publication.sqlite3", initialize=True, reader_count=1
    ) as database:
        await _acquire(database, "publication")
        with pytest.raises(ValueError, match="roll back caller"):
            async with database.transaction():
                assert await database.validate_resource_permit(
                    token="publication", owner="owner", now_utc_ns=15
                )
                assert await database.release_resource_permit(token="publication", owner="owner")
                assert not await database.validate_resource_permit(
                    token="publication", owner="owner", now_utc_ns=15
                )
                raise ValueError("roll back caller")
        assert await database.validate_resource_permit(
            token="publication", owner="owner", now_utc_ns=15
        )


@pytest.mark.parametrize("explicit_defaults", (False, True))
async def test_workspace_route_refresh_through_mcp_uses_real_cached_origin_snapshot(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, explicit_defaults: bool
) -> None:
    directories, _ = _configured(tmp_path)
    snapshots = 0
    original = TravelQueries.snapshot

    async def snapshot(queries: TravelQueries):
        nonlocal snapshots
        snapshots += 1
        return await original(queries)

    def no_provider(request: httpx.Request) -> httpx.Response:
        pytest.fail(f"Route request intake contacted a provider: {request.method}")

    async def provenance() -> CodeProvenance:
        return _provenance()

    monkeypatch.setattr(TravelQueries, "snapshot", snapshot)
    service = ConfiguredTravelService(
        directories=directories, transport=httpx.MockTransport(no_provider)
    )
    async with Database.managed(
        tmp_path / "mcp.sqlite3", initialize=True, reader_count=1
    ) as database:
        application = ReviewApplication(
            database, tmp_path, code_provenance=provenance, travel_service=service
        )
        workspace = await _workspace(application, 1)
        request = RequestWorkspaceRouteRefresh(
            request_identifier="mcp-route-refresh",
            workspace_record_identifier=workspace.record_identifier,
        )
        arguments = {
            "request": request.model_dump(mode="json")
            if explicit_defaults
            else {
                "request_identifier": request.request_identifier,
                "workspace_record_identifier": request.workspace_record_identifier,
            }
        }
        async with Client(build_server(application)) as client:
            with anyio.fail_after(10):
                result = await client.call_tool("request_workspace_route_refresh", arguments)
            assert not result.is_error, result
            response = WorkspaceRouteRefreshResult.model_validate_json(
                encode_json(result.structured_content)
            )
            assert response.examined_listing_count == response.created_work_count == 2
            assert response.requested_listing_count == 2
            assert response.cached_origin_available
            assert not response.has_more
            assert snapshots == 1
            replay = await client.call_tool("request_workspace_route_refresh", arguments)
            assert not replay.is_error
            assert replay.structured_content == result.structured_content
            assert snapshots == 1
