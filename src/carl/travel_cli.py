"""Inspect datasets locally and queue expensive administration on the worker."""

import json
import sys
from collections.abc import Awaitable, Callable
from pathlib import Path
from uuid import uuid4

import anyio
from cyclopts import App

from carl.core.json import encode_json
from carl.core.models import StrictModel
from carl.core.travel_data import (
    TravelDataFailure,
    TravelDataProvider,
    TravelDataSetupRequest,
    TravelDataSetupResult,
)
from carl.io.configuration import ConfigurationFailure
from carl.io.paths import user_directories
from carl.io.sqlite import Database
from carl.io.travel_data import TravelDataManager
from carl.review import ReviewApplication

travel_app = App(
    name="travel", help="Set up, inspect, update and select local routing/geocoding data"
)


async def _request[T](
    database: Path | None, operation: Callable[[ReviewApplication], Awaitable[T]]
) -> T:
    directories = user_directories()
    async with Database.managed(
        database or directories.database_file, initialize=True, allow_migration=False
    ) as evidence:
        application = ReviewApplication(
            evidence,
            Path(__file__).resolve().parents[2],
            travel_data_manager=TravelDataManager(directories),
        )
        return await operation(application)


def _perform[T: StrictModel](operation: Callable[[], Awaitable[T]]) -> T:
    try:
        result = anyio.run(operation, backend="trio")
    except TravelDataFailure as error:
        print(json.dumps({"state": "failed", "reason": error.reason, "message": error.message}))
        raise SystemExit(1) from None
    except ConfigurationFailure:
        print(
            json.dumps(
                {
                    "state": "failed",
                    "reason": "configuration_unavailable",
                    "message": "Find the private config.toml with carl locations, then create or repair it using the documented configuration example.",
                }
            )
        )
        raise SystemExit(1) from None
    print(result.model_dump_json())
    return result


@travel_app.command
def status(*, verify: bool = False, database: Path | None = None) -> None:
    """Report readiness, age, corrective commands and current build stage; optionally verify file hashes."""
    result = (
        _perform(lambda: _request(database, lambda app: app.get_travel_data_status(True)))
        if verify
        else _perform(lambda: TravelDataManager(user_directories()).status())
    )
    selected = {result.routing_provider, result.geocoding_provider}
    if verify and (
        result.configuration_message is not None
        or any(item.provider in selected and item.state != "ready" for item in result.providers)
    ):
        raise SystemExit(1)


@travel_app.command
def datasets(*, limit: int = 20, cursor: str | None = None) -> None:
    """List installed versions with bounded pagination; inactive versions permit rollback."""
    _perform(lambda: TravelDataManager(user_directories()).datasets(limit=limit, cursor=cursor))


@travel_app.command
def setup(
    provider: TravelDataProvider,
    *,
    activate: bool = True,
    radius_miles: float = 250,
    threads: int = 4,
    request_identifier: str | None = None,
    database: Path | None = None,
) -> None:
    """Queue dataset preparation and wait for its worker; activate only after success.

    GeoNames covers US places and ZIPs. OSRM builds a buffered regional road map
    and requires osmium-tool on PATH, substantial memory, disk and build time.
    Reuse the printed request identifier and original options after a process interruption.
    """
    request = TravelDataSetupRequest(
        request_identifier="cli-" + str(uuid4())
        if request_identifier is None
        else request_identifier,
        provider=provider,
        activate=activate,
        radius_miles=radius_miles,
        threads=threads,
    )
    print(
        "Requesting "
        + provider
        + " (request "
        + json.dumps(request.request_identifier)
        + "); reuse --request-identifier to resume"
        + "; inspect another terminal with carl travel status. Existing data remains active until verification and activation finish.",
        file=sys.stderr,
    )
    if provider == "osrm":
        print(
            "The previous 250-mile map required about 23 GiB peak RAM, 30 minutes preprocessing and 8.84 GiB installed disk. Updates need room for both versions and temporary files.",
            file=sys.stderr,
        )

    async def queued(application: ReviewApplication) -> TravelDataSetupResult:
        result = await application.request_travel_data_setup(request)
        completed = await application.wait_for_worker_result(result.work_identifier)
        return TravelDataSetupResult.model_validate_json(encode_json(completed))

    _perform(lambda: _request(database, queued))


@travel_app.command
def update(
    provider: TravelDataProvider,
    *,
    activate: bool = True,
    radius_miles: float = 250,
    threads: int = 4,
    request_identifier: str | None = None,
    database: Path | None = None,
) -> None:
    """Explicitly rebuild from current source data, retaining the old version for rollback."""
    setup(
        provider,
        activate=activate,
        radius_miles=radius_miles,
        threads=threads,
        request_identifier=request_identifier,
        database=database,
    )


@travel_app.command
def activate(
    provider: TravelDataProvider, dataset_identifier: str, *, database: Path | None = None
) -> None:
    """Verify an installed version and atomically select it, including rollback to an older version."""
    _perform(
        lambda: _request(
            database, lambda app: app.activate_travel_dataset(provider, dataset_identifier)
        )
    )


@travel_app.command
def verify(*, database: Path | None = None) -> None:
    """Verify checksums/integrity of configured local data without downloading or rebuilding."""
    status(verify=True, database=database)
