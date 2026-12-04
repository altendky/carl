"""Dataset maintenance is durable intake followed by worker-only exact operations."""

# Exercise worker handlers and inspect only private test databases.
# pyright: reportPrivateUsage=false

from pathlib import Path

import anyio
import pytest

from carl._tests.test_configuration import _directories
from carl._tests.test_ebay_item_workers import _run_next
from carl._tests.test_travel_workers import _context
from carl.core.json import encode_json
from carl.core.travel_data import (
    TravelDataFailure,
    TravelDataProvider,
    TravelDataStatus,
    TravelProviderStatus,
)
from carl.core.travel_maintenance import (
    TRAVEL_MAINTENANCE_WORK_KIND,
    TravelMaintenanceIntent,
    selected_datasets,
)
from carl.core.worker import CompletedWork, TerminalFailureWork
from carl.io.execution_owner import ExecutionOwnerLease
from carl.io.sqlite import Database
from carl.io.travel_data import TravelDataManager
from carl.mcp_server import ToolError, _DatabaseReadiness
from carl.review import ReviewApplication
from carl.travel_maintenance_workers import build_travel_maintenance_worker_registry

pytestmark = pytest.mark.anyio


class Manager(TravelDataManager):
    def __init__(self) -> None:
        super().__init__(_directories(Path("/unused-test-fixture")))
        self.identifier = "installed-v1"
        self.executing = False
        self.change_during_verification = False
        self.calls: list[bool] = []
        self.activations: list[tuple[str, str]] = []

    async def status(self, *, verify: bool = False) -> TravelDataStatus:
        if verify:
            assert self.executing, "A request client hashed dataset files"
        self.calls.append(verify)
        result = TravelDataStatus(
            routing_provider="osrm",
            geocoding_provider=None,
            providers=(
                TravelProviderStatus(
                    provider="osrm",
                    dataset_identifier=self.identifier,
                    state="ready",
                    message="Ready",
                ),
            ),
        )
        if verify and self.change_during_verification:
            self.identifier = "installed-v2"
        return result

    async def activate(
        self, provider: TravelDataProvider, dataset_identifier: str
    ) -> TravelDataStatus:
        assert self.executing, "A request client activated a dataset"
        self.activations.append((provider, dataset_identifier))
        self.identifier = dataset_identifier
        return await self.status()


async def test_worker_verifies_exact_selection_and_rejects_selection_races() -> None:
    manager = Manager()
    intent = TravelMaintenanceIntent(
        action="verify", selection=selected_datasets(await manager.status())
    )
    registry = build_travel_maintenance_worker_registry(manager)
    manager.executing = True
    outcome = await registry.handlers[0].execute(intent.model_dump(mode="json"), _context())
    assert isinstance(outcome, CompletedWork)
    assert (
        TravelDataStatus.model_validate_json(encode_json(outcome.result))
        .providers[0]
        .dataset_identifier
        == "installed-v1"
    )
    manager.identifier = "installed-v2"
    before = len(manager.calls)
    outcome = await registry.handlers[0].execute(intent.model_dump(mode="json"), _context())
    assert isinstance(outcome, TerminalFailureWork)
    assert outcome.error["kind"] == "selection_changed"
    assert manager.calls[before:] == [False]
    manager.identifier = "installed-v1"
    manager.change_during_verification = True
    outcome = await registry.handlers[0].execute(intent.model_dump(mode="json"), _context())
    assert isinstance(outcome, TerminalFailureWork)
    assert outcome.error["kind"] == "selection_changed"


async def test_worker_activates_exact_installed_dataset_without_setup() -> None:
    manager = Manager()
    manager.executing = True
    intent = TravelMaintenanceIntent(
        action="activate", provider="osrm", dataset_identifier="older-version"
    )
    handler = build_travel_maintenance_worker_registry(manager).handlers[0]
    outcome = await handler.execute(intent.model_dump(mode="json"), _context())
    assert isinstance(outcome, CompletedWork)
    assert manager.activations == [("osrm", "older-version")]
    assert manager.identifier == "older-version"


async def test_missing_worker_keeps_deduplicated_maintenance_durable(tmp_path: Path) -> None:
    manager = Manager()
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path, travel_data_manager=manager)
        for _ in range(2):
            with pytest.raises(TravelDataFailure, match=r"remains queued.*carl work"):
                await app.activate_travel_dataset("osrm", "older-version")
        assert manager.activations == []
        async with database._connections.reader() as connection:
            rows = await (
                await connection.execute(
                    "SELECT payload_json,state FROM work_items WHERE kind_parts_json=?",
                    (encode_json(list(TRAVEL_MAINTENANCE_WORK_KIND)),),
                )
            ).fetchall()
        assert len(rows) == 1 and rows[0][1] == "pending"
        assert isinstance(rows[0][0], str)
        intent = TravelMaintenanceIntent.model_validate_json(rows[0][0])
        assert intent.action == "activate" and intent.dataset_identifier == "older-version"


@pytest.mark.parametrize("activation", (False, True))
async def test_request_waits_for_worker_result_without_changing_public_status_model(
    tmp_path: Path, activation: bool
) -> None:
    manager = Manager()
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path, travel_data_manager=manager)
        owner = ExecutionOwnerLease.acquire(database.path)
        results: list[TravelDataStatus] = []

        async def request() -> None:
            results.append(
                await app.activate_travel_dataset("osrm", "older-version")
                if activation
                else await app.get_travel_data_status(verify=True)
            )

        try:
            async with anyio.create_task_group() as tasks:
                tasks.start_soon(request)
                with anyio.fail_after(3):
                    while True:
                        async with database._connections.reader() as connection:
                            row = await (
                                await connection.execute(
                                    "SELECT 1 FROM work_items WHERE state='pending'"
                                )
                            ).fetchone()
                        if row is not None:
                            break
                        await anyio.sleep(0.01)
                manager.executing = True
                await _run_next(
                    database,
                    build_travel_maintenance_worker_registry(manager),
                    app.new_identifier,
                    TRAVEL_MAINTENANCE_WORK_KIND,
                )
            assert len(results) == 1
            assert results[0].providers[0].dataset_identifier == (
                "older-version" if activation else "installed-v1"
            )
        finally:
            owner.close()


async def test_mcp_schema_readiness_requires_worker_upgrade_without_migration(
    tmp_path: Path,
) -> None:
    path = tmp_path / "carl.sqlite3"
    async with (
        Database.managed(path, initialize=True) as database,
        database._connections.writer() as connection,
    ):
        old_metadata = database._v23_metadata()
        await connection.executemany(
            "UPDATE schema_metadata SET value=? WHERE key=?",
            [(value, key) for key, value in old_metadata.items()],
        )
    async with Database.managed(path, prepare_schema=False) as database:
        readiness = _DatabaseReadiness(tmp_path / "errors.jsonl")
        await readiness.prepare(database)
        with pytest.raises(ToolError, match="execution worker must upgrade"):
            await readiness.wait()
        async with database._connections.reader() as connection:
            row = await (
                await connection.execute(
                    "SELECT value FROM schema_metadata WHERE key='schema_version'"
                )
            ).fetchone()
        assert row == (old_metadata["schema_version"],)
