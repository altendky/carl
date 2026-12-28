"""Unmetered execution bypasses CPU build caps without inventing a status budget."""

# Reuse real configuration/owner fixtures and inspect their resource observations.
# pyright: reportPrivateUsage=false

from pathlib import Path

import pytest

from carl._tests.test_configuration import _write_configuration
from carl._tests.test_logical_execution_storage import _setup
from carl._tests.test_logical_status import _Observation
from carl._tests.test_osrm_data import ORIGIN
from carl._tests.test_stage_storage import NOW
from carl.core.resources import ResourceRequest
from carl.core.travel_data import TravelDataSetupRequest
from carl.io.connectivity import ConnectivityMonitor
from carl.io.dataset_setup import prepare_dataset_setup
from carl.io.local_resources import local_execution_resources
from carl.io.logical_scheduler import LogicalScheduler
from carl.io.logical_status import LogicalStatusPublisher
from carl.io.resource_permits import current_resource_manager
from carl.io.sqlite import Database
from carl.io.stage_policy import StagePolicy

pytestmark = pytest.mark.anyio


async def test_unmetered_native_build_preparation_ignores_legacy_cpu_capacity(
    tmp_path: Path,
) -> None:
    directories, _ = _write_configuration(tmp_path)
    async with Database.managed(
        directories.database_file, initialize=True, resource_capacities={"cpu": 1}
    ):
        manager = current_resource_manager()
        assert manager is not None
        with manager.acquire_active_pool() as owner:
            async with local_execution_resources((), owner, unmetered_resources=frozenset({"cpu"})):
                state = await prepare_dataset_setup(
                    directories,
                    TravelDataSetupRequest(
                        request_identifier="unmetered-build", provider="osrm", threads=8
                    ),
                    origin=ORIGIN,
                )
            assert state.definition.request.threads == 8


async def test_unmetered_cpu_is_not_published_as_a_finite_resource_budget(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        _ = await _setup(database)
        scheduler = LogicalScheduler({"cpu": 1, "http": 2}, unmetered_resources=frozenset({"cpu"}))
        assert scheduler.reserve_persistent(
            "physical-owner", (ResourceRequest(name="cpu", units=8),)
        )
        observation = _Observation(
            scheduler, StagePolicy(ConnectivityMonitor(database, lambda: "probe", lambda: NOW))
        )
        await LogicalStatusPublisher(database._connections).capture(observation)
        status = await database.scheduler_activity(now_utc_ns=NOW)
        resources = {resource.name: resource for resource in status.resources}
        assert "cpu" not in resources
        assert resources["http"].capacity == 2
        scheduler.release_persistent("physical-owner")
