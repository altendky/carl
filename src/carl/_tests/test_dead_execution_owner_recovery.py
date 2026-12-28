"""Physical owner death preserves checkpoints until a replacement resumes them."""

# Exercise the real owner lock and durable takeover fence, never a guessed PID expiry.
# pyright: reportPrivateUsage=false

import os
import subprocess
import sys
from pathlib import Path

import anyio
import pytest
from rich.console import Console

import carl.io.logical_status as status_io
from carl._tests.test_logical_execution_storage import _begin, _rows, _setup
from carl._tests.test_logical_status import _Observation
from carl._tests.test_stage_storage import NOW, _enqueue
from carl.core.activity import ActivitySnapshot
from carl.core.executions import ExecutionFenceError
from carl.core.resources import ResourceRequest
from carl.io.activity import activity_dashboard
from carl.io.connectivity import ConnectivityMonitor
from carl.io.execution_owner import ExecutionOwnerBusy, ExecutionOwnerLease
from carl.io.logical_execution_storage import LogicalExecutionStorage
from carl.io.logical_scheduler import LogicalScheduler
from carl.io.logical_status import LogicalStatusPublisher
from carl.io.sqlite import Database
from carl.io.stage_policy import StagePolicy

pytestmark = pytest.mark.anyio


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


async def _activity(database: Database, *, now: int = NOW) -> ActivitySnapshot:
    return await database.activity_snapshot(
        captured_at_utc_ns=now, recent_window_ns=60_000_000_000, maximum_rows=10
    )


async def test_absent_owner_reports_recovery_without_expiring_retained_work(tmp_path: Path) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        store, execution = await _setup(database)
        observation = _Observation(
            LogicalScheduler({"http": 25}),
            StagePolicy(ConnectivityMonitor(database, lambda: "probe", lambda: NOW)),
        )
        assert observation.scheduler.reserve_persistent(
            "last-observed", (ResourceRequest(name="http", units=2),)
        )
        await LogicalStatusPublisher(database._connections).capture(observation)
        before = await _rows(database, "SELECT * FROM logical_executions")
        activity = await _activity(database)
        assert activity.execution_owner_active is False
        assert activity.execution_recovery_required
        assert activity.execution_status_hint is not None
        assert "resume" in activity.execution_status_hint
        assert "no time expiry" in activity.execution_status_hint
        assert activity.scheduler is not None
        assert activity.scheduler.coverage.method == "unavailable"
        assert activity.scheduler.samples == ()
        assert not activity.scheduler.stage_counts.complete
        http = next(
            resource for resource in activity.scheduler.resources if resource.name == "http"
        )
        assert http.held_units == 2 and not http.complete
        assert (await database.work("work"))["lease_expires_at_utc_ns"] is None
        assert (await database.work("work"))["state"] == "leased"
        assert await _rows(database, "SELECT * FROM logical_executions") == before
        retained = await store.load("work")
        assert retained is not None and retained.execution == execution
        console = Console(record=True, width=160)
        console.print(activity_dashboard(activity, database.path))
        text = console.export_text()
        assert "Execution owner: absent" in text
        assert "interrupted logical work awaits recovery" in text
        assert "Last observed stages:" in text
        assert "current counts unavailable" in text


async def test_queued_work_requires_worker_but_not_attempt_recovery(tmp_path: Path) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        await _enqueue(database, "queued")
        activity = await _activity(database)
        assert activity.execution_owner_active is False
        assert not activity.execution_recovery_required
        assert activity.execution_status_hint is not None
        assert "process queued jobs" in activity.execution_status_hint
        assert (await database.work("queued"))["state"] == "pending"


async def test_unknown_physical_ownership_does_not_claim_recovery_is_safe(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def denied(_path: Path) -> bool:
        raise PermissionError("fixture lock probe denied")

    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        _ = await _setup(database)
        monkeypatch.setattr(status_io, "execution_owner_active", denied)
        activity = await _activity(database)
        assert activity.execution_owner_active is None
        assert not activity.execution_recovery_required
        assert "PermissionError" in (activity.execution_status_hint or "")
        assert "unknown" in (activity.execution_status_hint or "")
        assert (await database.work("work"))["state"] == "leased"


async def test_inherited_owner_descriptor_blocks_reclaim_after_original_close(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        _ = await _setup(database)
        owner = ExecutionOwnerLease.acquire(database.path)
        inherited = os.dup(owner.descriptor)
        owner.close()
        try:
            activity = await _activity(database)
            assert activity.execution_owner_active is True
            assert not activity.execution_recovery_required
            with pytest.raises(ExecutionOwnerBusy):
                _ = ExecutionOwnerLease.acquire(database.path)
        finally:
            os.close(inherited)
        activity = await _activity(database)
        assert activity.execution_owner_active is False
        assert activity.execution_recovery_required


_CRASHING_OWNER = """
import os,sys
from pathlib import Path
import anyio
from carl._tests.test_logical_execution_storage import _setup
from carl._tests.test_stage_storage import NOW
from carl.io.execution_owner import ExecutionOwnerLease
from carl.io.sqlite import Database

async def run():
    path=Path(sys.argv[1])
    async with Database.managed(path,initialize=True) as database:
        owner=ExecutionOwnerLease.acquire(path)
        assert owner.descriptor >= 0
        store,execution=await _setup(database)
        authorization=await store.authorize_request(
            execution,command_identifier="authorize",request_identifier="paid-request",
            budget_identifier="page",now_utc_ns=NOW,
        )
        _ = await store.checkpoint(
            authorization.execution,command_identifier="paid-response",
            result={"retained_body":"paid-once"},resume_descriptor={"stage":"publish"},
            now_utc_ns=NOW+1,
        )
        print("checkpoint committed",flush=True)
        os._exit(23)

anyio.run(run,backend="trio")
"""


async def test_crashed_process_checkpoint_resumes_under_new_physical_owner_without_expiry(
    tmp_path: Path,
) -> None:
    path = tmp_path / "carl.sqlite3"
    process = await anyio.run_process(
        (sys.executable, "-c", _CRASHING_OWNER, str(path)),
        check=False,
        stdin=subprocess.DEVNULL,
    )
    assert process.returncode == 23, process.stderr.decode()
    assert process.stdout == b"checkpoint committed\n"
    async with Database.managed(path) as database:
        store = LogicalExecutionStorage(database._connections)
        original = await store.load("work")
        assert original is not None
        assert original.result == {"retained_body": "paid-once"}
        assert original.resume_descriptor == {"stage": "publish"}
        assert (await database.work("work"))["lease_expires_at_utc_ns"] is None
        assert (await _activity(database)).execution_recovery_required
        owner = ExecutionOwnerLease.acquire(path)
        try:
            epoch = await store.next_epoch()
            assert epoch == original.execution.owner_epoch + 1
            await store.activate_owner("replacement", epoch)
            with pytest.raises(ExecutionFenceError, match="epoch"):
                _ = await store.authorize_request(
                    original.execution,
                    command_identifier="stale-owner",
                    request_identifier="another-request",
                    budget_identifier="page",
                    now_utc_ns=NOW + 2,
                )
            replacement = await _begin(
                store,
                owner_identifier="replacement",
                owner_epoch=epoch,
                token="replacement-token",
                command_identifier="takeover",
            )
            resumed = await store.load("work")
            assert resumed is not None
            assert resumed.result == original.result
            assert resumed.resume_descriptor == original.resume_descriptor
            assert replacement.attempt == original.execution.attempt == 1
            authorization = await store.authorize_request(
                replacement,
                command_identifier="reconcile-paid-request",
                request_identifier="paid-request",
                budget_identifier="page",
                now_utc_ns=NOW + 3,
            )
            assert not authorization.newly_authorized and authorization.ordinal == 1
            _ = await store.settle(
                authorization.execution,
                command_identifier="publish",
                outcome="completed",
                result={"retained_body": "paid-once"},
                now_utc_ns=NOW + 4,
            )
            assert (await database.work("work"))["state"] == "completed"
            assert not (await _activity(database)).execution_recovery_required
        finally:
            owner.close()
