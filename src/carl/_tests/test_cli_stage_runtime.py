"""Foreground request clients wait for the independent execution worker."""

# Private databases and bounded worker results isolate request-client behavior.
# pyright: reportPrivateUsage=false

import json
import sqlite3
from contextlib import closing
from io import StringIO
from pathlib import Path
from typing import cast

import anyio
import pytest
from cyclopts.exceptions import UnknownOptionError
from rich.console import Console

import carl.cli as cli
import carl.travel_cli as travel_cli
from carl.core.ebay import COLLECT_EBAY_SEARCH_WORK_KIND
from carl.core.facebook_work import COLLECT_ITEM_WORK_KIND, EXTRACT_ITEM_WORK_KIND
from carl.core.models import JsonValue
from carl.core.work import (
    SchedulingScope,
    SchedulingScopeKind,
    WorkDefinition,
    WorkRequester,
    WorkState,
)
from carl.io.execution_owner import ExecutionOwnerBusy, ExecutionOwnerLease
from carl.io.local_resources import current_local_execution
from carl.io.resource_permits import current_resource_manager
from carl.io.sqlite import Database


async def _enqueue(database: Database, identifier: str) -> None:
    await database.enqueue_work(
        WorkDefinition(
            identifier=identifier,
            kind=("fixture", "unrelated"),
            payload_schema_version=1,
            payload={},
            deduplication_identity=(identifier,),
            not_before_utc_ns=0,
            scopes=(
                SchedulingScope(kind=SchedulingScopeKind.OVERALL, identity=()),
                SchedulingScope(
                    kind=SchedulingScopeKind.WORK_KIND, identity=("fixture", "unrelated")
                ),
            ),
        ),
        WorkRequester(
            request_identifier=f"request-{identifier}",
            kind=("fixture", "request"),
            identifier=identifier,
            context={},
        ),
        event_identifier=f"event-{identifier}",
        enqueued_at_utc_ns=1,
    )


class _SelectedWork:
    def __init__(self, identifiers: tuple[str, ...]) -> None:
        self.path = Path("unused-fixture.sqlite3")
        self.states = dict.fromkeys(identifiers, WorkState.PENDING)
        self.batches: list[tuple[str, ...]] = []
        self.complete = False
        self.probed = anyio.Event()

    async def work_states(self, identifiers: tuple[str, ...]) -> tuple[WorkState, ...]:
        self.batches.append(identifiers)
        self.probed.set()
        if self.complete:
            for identifier in identifiers:
                self.states[identifier] = WorkState.COMPLETED
        return tuple(self.states[identifier] for identifier in identifiers)

    async def work_state(self, identifier: str) -> WorkState:
        return self.states[identifier]

    async def work(self, identifier: str) -> dict[str, JsonValue]:
        return {"identifier": identifier, "state": self.states[identifier].value}


@pytest.mark.parametrize("option", ("--worker-count", "--claude-executable"))
def test_analysis_requests_reject_execution_owner_options(option: str) -> None:
    with pytest.raises(UnknownOptionError):
        cli.app.parse_args(
            ("analyze-items", option, "custom"), print_error=False, exit_on_error=False
        )


def test_analysis_request_help_exposes_job_options_without_execution_options() -> None:
    output = StringIO()
    cli.app.help_print(
        ("analyze-items",), console=Console(file=output, width=120, color_system=None)
    )
    help_text = output.getvalue()
    assert "--worker-count" not in help_text and "--claude-executable" not in help_text
    assert "--model" in help_text and "--timeout-seconds" in help_text


def test_extract_queues_existing_worker_contract_without_reading_artifact(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    path = tmp_path / "carl.sqlite3"

    async def seed() -> None:
        async with Database.managed(path, initialize=True):
            pass

    anyio.run(seed, backend="trio")

    async def forbidden(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("The extraction request read or decoded an artifact")

    async def wait(database: Database, identifiers: tuple[str, ...]) -> list[dict[str, JsonValue]]:
        assert len(identifiers) == 1
        work = await database.work(identifiers[0])
        assert work["kind"] == list(EXTRACT_ITEM_WORK_KIND)
        assert work["payload"] == {"acquisition_record_identifier": "retained-acquisition"}
        return [{"state": "completed", "result": {"observation_record_identifier": "retained"}}]

    monkeypatch.setattr(Database, "get_artifact", forbidden)
    monkeypatch.setattr(cli, "_run_foreground_work", wait)
    cli.extract("retained-acquisition", database=path)
    assert json.loads(capsys.readouterr().out)["result"] == {
        "observation_record_identifier": "retained"
    }


def test_extract_without_worker_preserves_queued_request(tmp_path: Path) -> None:
    path = tmp_path / "carl.sqlite3"

    async def seed() -> None:
        async with Database.managed(path, initialize=True):
            pass

    anyio.run(seed, backend="trio")
    with pytest.raises(RuntimeError, match="carl work"):
        cli.extract("retained-acquisition", database=path)

    async def inspect() -> None:
        async with Database.managed(path) as database:
            async with database._connections.reader() as connection:
                rows = await (
                    await connection.execute("SELECT state,payload_json FROM work_items")
                ).fetchall()
            assert len(rows) == 1 and rows[0][0] == "pending"
            assert json.loads(str(rows[0][1])) == {
                "acquisition_record_identifier": "retained-acquisition"
            }

    anyio.run(inspect, backend="trio")


@pytest.mark.parametrize("client", ("extract", "travel-verify"))
def test_request_client_reports_old_schema_without_migrating(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, client: str
) -> None:
    path = tmp_path / "carl.sqlite3"
    old_metadata = Database._v23_metadata()

    async def seed() -> None:
        async with (
            Database.managed(path, initialize=True) as database,
            database._connections.writer() as connection,
        ):
            for key, value in old_metadata.items():
                _ = await connection.execute(
                    "UPDATE schema_metadata SET value=? WHERE key=?", (value, key)
                )

    anyio.run(seed, backend="trio")

    async def forbidden(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("A request client attempted schema migration")

    monkeypatch.setattr(Database, "migrate", forbidden)
    with pytest.raises(RuntimeError, match=r"worker.*carl init.*upgrade"):
        if client == "extract":
            cli.extract("retained-acquisition", database=path)
        else:
            travel_cli.verify(database=path)
    with closing(sqlite3.connect(path)) as connection:
        assert dict(connection.execute("SELECT key,value FROM schema_metadata")) == old_metadata
        assert connection.execute("SELECT count(*) FROM work_items").fetchone() == (0,)


def test_explicit_image_migration_excludes_worker_before_operations_or_scan(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "carl.sqlite3"

    async def seed() -> None:
        async with Database.managed(path, initialize=True):
            pass

    anyio.run(seed, backend="trio")

    async def forbidden(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("Busy migration started an operation or image scan")

    monkeypatch.setattr(Database, "begin_operation", forbidden)
    monkeypatch.setattr(cli, "externalize_saved_images", forbidden)
    owner = ExecutionOwnerLease.acquire(path)
    try:
        with pytest.raises(ExecutionOwnerBusy, match="already owns"):
            cli.migrate_image_files(database=path)
    finally:
        owner.close()


def test_explicit_image_migration_uses_exclusive_local_cpu_allocation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    path = tmp_path / "carl.sqlite3"

    async def seed() -> None:
        async with Database.managed(path, initialize=True):
            pass

    anyio.run(seed, backend="trio")

    async def migrate(**_kwargs: object) -> dict[str, JsonValue]:
        allocation = current_local_execution()
        manager = current_resource_manager()
        assert allocation is not None and manager is not None
        assert [(request.name, request.units) for request in allocation.requests] == [("cpu", 1)]
        assert manager.execution_owner_descriptor == allocation.owner_identity.descriptor
        with pytest.raises(ExecutionOwnerBusy):
            ExecutionOwnerLease.acquire(path)
        return {"migrated": 0}

    async def forbidden(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("Explicit migration used legacy resource admission")

    monkeypatch.setattr(cli, "externalize_saved_images", migrate)
    monkeypatch.setattr(Database, "try_acquire_resource_permit", forbidden)
    cli.migrate_image_files(database=path)
    assert json.loads(capsys.readouterr().out)["migrated"] == 0
    replacement = ExecutionOwnerLease.acquire(path)
    replacement.close()


@pytest.mark.anyio
async def test_foreground_wait_scope_is_bounded_and_exact(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    identifiers = tuple(f"selected-{index}" for index in range(1001))
    selected = _SelectedWork(identifiers)
    selected.complete = True

    def unexpected_pool(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("A request client started an execution pool")

    monkeypatch.setattr(cli, "managed_worker_pool", unexpected_pool)
    results = await cli._run_foreground_work(
        cast(Database, cast(object, selected)),
        (*identifiers, identifiers[0]),
        progress_label="selected",
    )
    assert tuple(map(len, selected.batches)) == (1000, 1)
    assert tuple(identifier for batch in selected.batches for identifier in batch) == identifiers
    assert [result["identifier"] for result in results] == [*identifiers, identifiers[0]]
    assert "selected: 1000/1001 finished, 0 failed" in capsys.readouterr().err


@pytest.mark.anyio
async def test_foreground_cancellation_stops_waiting_and_empty_scope_starts_none(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    selected = _SelectedWork(("selected",))
    selected.states["selected"] = WorkState.CANCELLING
    monkeypatch.setattr(cli, "execution_owner_active", lambda _path: True)
    assert await cli._run_foreground_work(cast(Database, cast(object, selected)), ()) == []
    assert not selected.probed.is_set()

    async def drive() -> None:
        await cli._run_foreground_work(cast(Database, cast(object, selected)), ("selected",))

    async with anyio.create_task_group() as tasks:
        tasks.start_soon(drive)
        await selected.probed.wait()
        await anyio.lowlevel.checkpoint()
        tasks.cancel_scope.cancel()
    assert selected.states["selected"] is WorkState.CANCELLING


def test_item_command_drives_only_collection_then_explicit_extraction(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    path = tmp_path / "carl.sqlite3"

    async def seed() -> None:
        async with Database.managed(path, initialize=True) as database:
            await _enqueue(database, "unrelated")

    anyio.run(seed, backend="trio")
    calls: list[tuple[str, ...]] = []

    async def pool(
        database: Database,
        eligible_identifiers: tuple[str, ...],
    ) -> list[dict[str, JsonValue]]:
        assert eligible_identifiers is not None and len(eligible_identifiers) == 1
        assert "unrelated" not in eligible_identifiers
        calls.append(eligible_identifiers)
        identifier = eligible_identifiers[0]
        work = await database.work(identifier)
        result: dict[str, JsonValue] = {}
        if work["kind"] == list(COLLECT_ITEM_WORK_KIND):
            await database.enqueue_work(
                WorkDefinition(
                    identifier="extraction",
                    kind=EXTRACT_ITEM_WORK_KIND,
                    payload_schema_version=1,
                    payload={"acquisition_record_identifier": "fixture-acquisition"},
                    deduplication_identity=("extraction",),
                    not_before_utc_ns=0,
                    scopes=(
                        SchedulingScope(kind=SchedulingScopeKind.OVERALL, identity=()),
                        SchedulingScope(
                            kind=SchedulingScopeKind.WORK_KIND, identity=EXTRACT_ITEM_WORK_KIND
                        ),
                    ),
                ),
                WorkRequester(
                    request_identifier="extract-request",
                    kind=("fixture", "request"),
                    identifier=identifier,
                    context={},
                ),
                event_identifier="extract-enqueued",
                enqueued_at_utc_ns=1,
            )
            result["extraction_work_identifier"] = "extraction"
        else:
            assert identifier == "extraction"
        async with database._connections.writer() as connection:
            await connection.execute(
                "UPDATE work_items SET state='completed',result_json=? WHERE id=?",
                (json.dumps(result), identifier),
            )
        return [await database.work(identifier) for identifier in eligible_identifiers]

    monkeypatch.setattr(cli, "_run_foreground_work", pool)
    cli.collect(
        "https://www.facebook.com/marketplace/item/123/",
        database=path,
        browser_like=False,
    )
    result = json.loads(capsys.readouterr().out)
    assert result["state"] == "completed"
    assert len(calls) == 2 and calls[1] == ("extraction",)

    async def verify() -> None:
        async with Database.managed(path) as database:
            assert await database.work_state("unrelated") is WorkState.PENDING

    anyio.run(verify, backend="trio")


@pytest.mark.parametrize("failed", (False, True))
def test_ebay_command_queues_search_before_scoped_foreground_execution(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    failed: bool,
) -> None:
    captured: list[str] = []

    async def pool(
        database: Database,
        eligible_identifiers: tuple[str, ...],
    ) -> list[dict[str, JsonValue]]:
        assert eligible_identifiers is not None and len(eligible_identifiers) == 1
        identifier = eligible_identifiers[0]
        captured.append(identifier)
        work = await database.work(identifier)
        assert work["kind"] == list(COLLECT_EBAY_SEARCH_WORK_KIND)
        payload = work["payload"]
        assert isinstance(payload, dict)
        assert payload["request"] == {
            "query": "telescope",
            "stack_identifier": "fixture-stack",
            "maximum_pages": 2,
            "listing_state": "active",
        }
        result = {"search_run_record_identifier": "retained-run", "pages": []}
        async with database._connections.writer() as connection:
            await connection.execute(
                "UPDATE work_items SET state=?,result_json=? WHERE id=?",
                ("terminal_failure" if failed else "completed", json.dumps(result), identifier),
            )
        return [await database.work(identifier) for identifier in eligible_identifiers]

    monkeypatch.setattr(cli, "_run_foreground_work", pool)
    if failed:
        with pytest.raises(SystemExit) as raised:
            cli.ebay_search(
                "telescope", stack="fixture-stack", maximum_pages=2, database=tmp_path / "carl.db"
            )
        assert raised.value.code == 1
    else:
        cli.ebay_search(
            "telescope", stack="fixture-stack", maximum_pages=2, database=tmp_path / "carl.db"
        )
    result = json.loads(capsys.readouterr().out)
    assert len(captured) == 1
    if failed:
        assert result["state"] == "terminal_failure"
    else:
        assert result == {"search_run_record_identifier": "retained-run", "pages": []}
