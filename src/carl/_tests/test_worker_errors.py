"""Fatal worker failures survive terminal loss without hiding their original cause."""

# Reuse the offline production composition and inspect retained diagnostic records.
# pyright: reportPrivateUsage=false

import json
from pathlib import Path

import anyio
import pytest

from carl import work_runtime
from carl._tests.test_production_fairness import _Harness
from carl.io.local_resources import PhysicalCleanupUncertain
from carl.io.logical_runtime import LogicalRuntime
from carl.io.mcp_errors import append_failure
from carl.io.sqlite import Database
from carl.io.worker_errors import (
    WorkerFailure,
    report_worker_failure,
    unexpected_worker_failure,
)


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


@pytest.mark.anyio
@pytest.mark.parametrize("composed", (False, True))
async def test_dispatch_failure_is_logged_once_with_worker_and_database(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    composed: bool,
) -> None:
    harness = _Harness()
    harness.install(monkeypatch, tmp_path)
    reconcile = LogicalRuntime._reconcile
    original = RuntimeError("original dispatch error password=hidden-password")
    failure = ExceptionGroup("worker cleanup", [PhysicalCleanupUncertain("client did not close")])

    async def fail(runtime: LogicalRuntime) -> None:
        await reconcile(runtime)
        try:
            raise original
        except RuntimeError as cause:
            raise failure from cause

    monkeypatch.setattr(LogicalRuntime, "_reconcile", fail)
    database_path = tmp_path / "carl.sqlite3"
    composition = (
        work_runtime.RuntimeComposition(
            directories=work_runtime.user_directories().model_copy(
                update={"state": tmp_path / "composed-state"}
            )
        )
        if composed
        else None
    )
    with pytest.raises(ExceptionGroup), anyio.fail_after(10):
        async with (
            Database.managed(database_path, initialize=True) as database,
            work_runtime.managed_worker_pool(database, tmp_path, composition=composition),
        ):
            await anyio.sleep_forever()
    state = tmp_path / ("composed-state" if composed else "state")
    log_path = state / "worker-errors.jsonl"
    entries = [json.loads(line) for line in log_path.read_text().splitlines()]
    assert len(entries) == 1
    entry = entries[0]
    assert entry["worker_identifier"] == harness.runtimes[0].owner_identifier
    assert entry["database_file"] == str(database_path)
    assert entry["stage"] == "worker_pool"
    assert "original dispatch error" in entry["traceback"]
    assert "PhysicalCleanupUncertain: client did not close" in entry["traceback"]
    assert "hidden-password" not in log_path.read_text()
    stderr = capsys.readouterr().err
    assert str(log_path) in stderr
    assert "hidden-password" not in stderr
    assert log_path.stat().st_mode & 0o777 == 0o600


@pytest.mark.anyio
async def test_logging_failure_never_replaces_original_pool_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    harness = _Harness()
    harness.install(monkeypatch, tmp_path)
    original = ValueError("original startup failure")

    async def startup(*_args: object, **_kwargs: object) -> None:
        raise original

    async def fail_report(*_args: object, **_kwargs: object) -> None:
        raise OSError("diagnostics unavailable")

    monkeypatch.setattr(work_runtime, "prepare_worker_constraints", startup)
    monkeypatch.setattr(work_runtime, "report_worker_failure", fail_report)
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        with pytest.raises(ValueError) as caught:
            async with work_runtime.managed_worker_pool(database, tmp_path):
                pytest.fail("Startup unexpectedly succeeded")
        assert caught.value is original


@pytest.mark.anyio
async def test_cancellation_does_not_create_failure_log(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    harness = _Harness()
    harness.install(monkeypatch, tmp_path)
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        with anyio.CancelScope() as shutdown:
            async with work_runtime.managed_worker_pool(database, tmp_path):
                shutdown.cancel()
                await anyio.lowlevel.checkpoint()
        assert shutdown.cancelled_caught
    assert not (tmp_path / "state" / "worker-errors.jsonl").exists()


@pytest.mark.anyio
async def test_shutdown_only_groups_are_not_failures_but_mixed_groups_are() -> None:
    assert not unexpected_worker_failure(KeyboardInterrupt())
    assert not unexpected_worker_failure(SystemExit(0))
    assert not unexpected_worker_failure(
        BaseExceptionGroup("interrupted", [KeyboardInterrupt(), SystemExit(0)])
    )
    assert unexpected_worker_failure(
        BaseExceptionGroup("mixed", [KeyboardInterrupt(), RuntimeError("fatal")])
    )


@pytest.mark.anyio
async def test_unwritable_error_log_reports_path_without_losing_traceback(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    parent = tmp_path / "not-a-directory"
    parent.touch()
    await report_worker_failure(
        RuntimeError("fatal token=private-token"),
        log_path=parent / "worker-errors.jsonl",
        database_path=tmp_path / "carl.sqlite3",
        worker_identifier="worker",
    )
    stderr = capsys.readouterr().err
    assert "Error log unavailable:" in stderr
    assert str(parent / "worker-errors.jsonl") in stderr
    assert "RuntimeError: fatal" in stderr
    assert "private-token" not in stderr


def test_worker_records_use_bounded_private_rotation(tmp_path: Path) -> None:
    log_path = tmp_path / "state" / "worker-errors.jsonl"
    failure = WorkerFailure(
        error_identifier="failure",
        timestamp_utc="2026-11-13T00:00:00+00:00",
        process_identifier=1,
        stage="worker_pool",
        tool_name=None,
        duration_ns=None,
        server_version="test",
        source_tree_sha256=None,
        exception_type="RuntimeError",
        traceback="RuntimeError: fatal",
        database_file=str(tmp_path / "carl.sqlite3"),
        worker_identifier="worker",
    )
    for _ in range(5):
        append_failure(log_path, failure, maximum_bytes=1, backup_count=2)
    assert log_path.exists()
    assert log_path.with_name(log_path.name + ".2").exists()
    assert not log_path.with_name(log_path.name + ".3").exists()
    for path in log_path.parent.iterdir():
        assert path.stat().st_mode & 0o777 == 0o600
