"""The real worker runtime preserves paid checkpoints and fences cancelled executors."""

# Exercise committed checkpoints, local resources and explicit cancellation offline.
# pyright: reportPrivateUsage=false

import hashlib
from collections.abc import Callable
from dataclasses import dataclass, replace
from pathlib import Path
from time import time_ns
from typing import final, override
from uuid import uuid4

import anyio
import pytest

from carl import work_runtime
from carl._tests.test_facebook_images import _png, _provenance, _reference
from carl._tests.test_facebook_stateless_stages import _Capture, _Sessions, _store
from carl.core.executions import ExecutionCancelled, LogicalExecution
from carl.core.facebook_images import CollectImagePayload, GalleryImageReference, collect_image_work
from carl.core.http import RequestPlan
from carl.core.models import CodeProvenance, JsonValue, NamedOutput, RecordDraft
from carl.core.stages import StageAttemptContext, StageDefinition
from carl.core.work import WorkDefinition, WorkRequester
from carl.ebay_item_workers import EbayItemWorkerDependencies
from carl.facebook_stateless_stages import FacebookStatelessStageDependencies
from carl.io.httpx import Acquisition, IdentifierFactory
from carl.io.logical_execution_storage import LogicalExecutionStorage
from carl.io.logical_phase import current_logical_phase
from carl.io.logical_runner import LogicalRunner
from carl.io.logical_runtime import LogicalRuntime
from carl.io.paths import CarlDirectories
from carl.io.sqlite import Database
from carl.io.stage_publication import StageHandlerResult
from carl.io.stage_workers import StageHandler, StageHandlerRegistry
from carl.stateless_stages import build_stateless_stage_registry

pytestmark = pytest.mark.anyio
_PUBLISH = ("carl", "facebook", "stage", "image", "publish")


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


def _directories(root: Path) -> CarlDirectories:
    return CarlDirectories(
        config=root / "config",
        data=root,
        cache=root / "cache",
        state=root / "state",
        runtime=root / "runtime",
    )


def _install(
    monkeypatch: pytest.MonkeyPatch,
    root: Path,
    sessions: _Sessions,
    transform: Callable[[StageHandlerRegistry], StageHandlerRegistry] | None = None,
) -> list[LogicalRuntime]:
    original = build_stateless_stage_registry

    def build(
        *, facebook: FacebookStatelessStageDependencies, ebay: EbayItemWorkerDependencies
    ) -> StageHandlerRegistry:
        result = original(facebook=replace(facebook, session_factory=sessions), ebay=ebay)
        return result if transform is None else transform(result)

    async def provenance(_root: Path) -> CodeProvenance:
        return _provenance()

    runtimes: list[LogicalRuntime] = []
    reconcile = LogicalRuntime._reconcile

    async def observe(runtime: LogicalRuntime) -> None:
        if not runtimes or runtimes[-1] is not runtime:
            runtimes.append(runtime)
        await reconcile(runtime)

    monkeypatch.setattr(work_runtime, "build_stateless_stage_registry", build)
    monkeypatch.setattr(work_runtime, "user_directories", lambda: _directories(root))
    monkeypatch.setattr(work_runtime, "collect_code_provenance_async", provenance)
    monkeypatch.setattr(LogicalRuntime, "_reconcile", observe)
    return runtimes


async def _request(
    database: Database, *, reference: GalleryImageReference | None = None
) -> WorkDefinition:
    reference = _reference() if reference is None else reference
    identifier = str(uuid4())
    await _store(
        database,
        (
            RecordDraft(
                identifier=identifier,
                kind=("carl", "facebook", "gallery_image_reference"),
                schema_version=1,
                value=reference.model_dump(mode="json"),
            ),
        ),
    )
    work = collect_image_work(
        identifier=str(uuid4()),
        payload=CollectImagePayload(
            reference_record_identifier=identifier,
            reference=reference,
            request_plan=RequestPlan(
                url=reference.original_url,
                follow_redirects=False,
                compression=("identity",),
                routing=("proton", "fixture", "images"),
            ),
        ),
        not_before_utc_ns=0,
    )
    _ = await database.enqueue_work(
        work,
        WorkRequester(
            request_identifier=str(uuid4()), kind=("test",), identifier=work.identifier, context={}
        ),
        event_identifier=str(uuid4()),
        enqueued_at_utc_ns=time_ns(),
    )
    return work


async def _terminal(database: Database, identifier: str) -> dict[str, JsonValue]:
    with anyio.fail_after(15):
        while True:
            work = (await database.work_progress((identifier,)))[0]
            if work["state"] not in {"pending", "leased", "cancelling"}:
                return work
            await anyio.sleep(0.01)


async def _held(database: Database, name: str) -> int:
    async with database._connections.reader() as connection:
        rows = await (
            await connection.execute(
                "SELECT coalesce(sum(units),0) FROM resource_allocations "
                + "JOIN resource_permits ON token=permit_token WHERE name=? AND state='held'",
                (name,),
            )
        ).fetchall()
    return int(str(rows[0][0]))


async def _pending_publish(database: Database, initial: WorkDefinition) -> StageDefinition:
    storage = LogicalExecutionStorage(database._connections)
    with anyio.fail_after(10):
        while True:
            snapshot = await storage.load(initial.identifier)
            if snapshot is not None and snapshot.resume_descriptor is not None:
                stage = LogicalRunner.resume_stage(snapshot)
                if stage.kind == _PUBLISH:
                    return stage
            await anyio.sleep(0.01)


@final
class _GatedCapture(_Capture):
    def __init__(self) -> None:
        super().__init__()
        self.entered, self.release = anyio.Event(), anyio.Event()

    @override
    async def capture(self, plan: RequestPlan, new_identifier: IdentifierFactory) -> Acquisition:
        self.entered.set()
        await self.release.wait()
        assert self.captures == 0, "A retained paid capture was dispatched again"
        return await super().capture(plan, new_identifier)


async def test_runtime_stop_database_restart_preserves_paid_checkpoint_without_execution_permits(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "carl.sqlite3"
    capture = _GatedCapture()
    sessions = _Sessions(capture)
    runtimes = _install(monkeypatch, tmp_path, sessions)
    async with Database.managed(
        path, initialize=True, resource_capacities={"cpu": 1, "http": 1}
    ) as database:
        initial = await _request(database)
        runtime: LogicalRuntime | None = None
        try:
            async with work_runtime.managed_worker_pool(database, tmp_path):
                with anyio.fail_after(10):
                    await capture.entered.wait()
                runtime = runtimes[-1]
                runtime.phase_available = lambda definition: definition.kind != _PUBLISH
                capture.release.set()
                publish = await _pending_publish(database, initial)
                assert capture.captures == 1 and capture.acquires == 0
                assert len(sessions.sessions) == 1 and sessions.sessions[0].closed
                assert runtime.scheduler.occupied == {}
                assert await _held(database, "http") == await _held(database, "cpu") == 0
                async with database._connections.reader() as connection:
                    assert await (
                        await connection.execute("SELECT count(*) FROM work_stages")
                    ).fetchall() == [(0,)]
                    assert await (
                        await connection.execute("SELECT count(*) FROM content")
                    ).fetchall() == [(0,)]
                checkpoint = publish.payload["checkpoint_identifier"]
                kind, version, value = await database.get_record(checkpoint)
                assert kind == ("carl", "http", "stage_acquisition") and version == 1
                assert value["body_identifiers"]
                metadata, body = await database.get_artifact(value["body_identifiers"][0])
                assert body and metadata["storage"]["backend"] == "filesystem"
            assert (await database.work(initial.identifier))["attempt"] == 1
            assert await _pending_publish(database, initial) == publish
        finally:
            capture.release.set()
        assert runtime is not None and runtime.scheduler.occupied == {}
    async with Database.managed(path, resource_capacities={"cpu": 1, "http": 1}) as database:
        async with work_runtime.managed_worker_pool(database, tmp_path):
            work = await _terminal(database, initial.identifier)
            assert work["state"] == "completed"
            assert work["attempt"] == 1
            assert work["result"]["sha256"] == hashlib.sha256(_png()).hexdigest()
            assert (await database.operation(publish.operation_identifier))["state"] == "completed"
            assert capture.captures == 1 and capture.acquires == 0
            assert len(sessions.sessions) == 1
        assert await _held(database, "cpu") == await _held(database, "http") == 0
        assert runtimes[-1].scheduler.occupied == {}


@dataclass
class _FailingHandler:
    kind: tuple[str, ...]
    schema_version: int
    original: StageHandler
    work_identifier: str

    async def execute(self, payload: JsonValue, context: StageAttemptContext) -> StageHandlerResult:
        if context.work_item_identifier == self.work_identifier:
            raise ExceptionGroup(
                "offline handler failure", [ValueError("first"), RuntimeError("second")]
            )
        return await self.original.execute(payload, context)


async def test_handler_exception_group_is_terminal_and_runtime_processes_next_paid_work(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    capture = _Capture()
    sessions = _Sessions(capture)
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        failed = await _request(database)
        reference = _reference(listing_id="456", observation="different-observation").model_copy(
            update={
                "photo_id": "other",
                "original_url": _reference().original_url + "&fixture=other",
            }
        )
        following = await _request(database, reference=reference)

        def transform(value: StageHandlerRegistry) -> StageHandlerRegistry:
            return StageHandlerRegistry(
                value.adapters,
                tuple(
                    _FailingHandler(
                        handler.kind, handler.schema_version, handler, failed.identifier
                    )
                    for handler in value.handlers
                ),
            )

        runtimes = _install(monkeypatch, tmp_path, sessions, transform)
        async with work_runtime.managed_worker_pool(database, tmp_path):
            bad = await _terminal(database, failed.identifier)
            good = await _terminal(database, following.identifier)
            assert bad["state"] == "terminal_failure"
            assert bad["error"]["kind"] == "unhandled_handler_error"
            assert bad["error"]["type"] == "ExceptionGroup"
            assert good["state"] == "completed"
            assert capture.captures == 1
        assert all(session.closed for session in sessions.sessions)
        assert runtimes[-1].scheduler.occupied == {}
        assert await _held(database, "cpu") == await _held(database, "http") == 0


@final
class _RevokedCapture(_Capture):
    def __init__(self, database: Database, url: str) -> None:
        super().__init__()
        self.database, self.url = database, url
        self.entered, self.cleaned, self.rejected = anyio.Event(), anyio.Event(), anyio.Event()
        self.calls: list[str] = []
        self.execution: LogicalExecution | None = None

    @override
    async def capture(self, plan: RequestPlan, new_identifier: IdentifierFactory) -> Acquisition:
        self.calls.append(plan.url)
        if plan.url != self.url:
            return await super().capture(plan, new_identifier)
        phase = current_logical_phase()
        assert phase is not None
        self.execution = phase.runner.execution
        self.entered.set()
        try:
            await anyio.sleep_forever()
        finally:
            with anyio.CancelScope(shield=True):
                execution = self.execution
                assert execution is not None
                with pytest.raises(ExecutionCancelled):
                    _ = await LogicalExecutionStorage(self.database._connections).checkpoint(
                        execution,
                        command_identifier=str(uuid4()),
                        result={"stale": True},
                        resume_descriptor=None,
                        now_utc_ns=time_ns(),
                        records=(
                            RecordDraft(
                                identifier="stale-publication",
                                kind=("test", "stale"),
                                schema_version=1,
                                value={"stale": True},
                            ),
                        ),
                        artifacts=(),
                        outputs=(
                            NamedOutput(name=("stale",), object_identifier="stale-publication"),
                        ),
                    )
                self.rejected.set()
                self.cleaned.set()
        raise AssertionError("Revoked capture was allowed to finish")


async def test_explicit_cancellation_drains_capture_fences_publication_and_keeps_runtime_alive(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(
        tmp_path / "carl.sqlite3", initialize=True, resource_capacities={"http": 1, "cpu": 1}
    ) as database:
        reference = _reference()
        capture = _RevokedCapture(database, reference.original_url)
        sessions = _Sessions(capture)
        cancelled = await _request(database, reference=reference)
        following = await _request(
            database,
            reference=_reference(listing_id="987", observation="after-revocation").model_copy(
                update={
                    "photo_id": "after",
                    "original_url": reference.original_url + "&fixture=after",
                }
            ),
        )
        runtimes = _install(monkeypatch, tmp_path, sessions)
        async with work_runtime.managed_worker_pool(database, tmp_path):
            with anyio.fail_after(10):
                await capture.entered.wait()
                _ = await database.cancel_work(
                    cancelled.identifier,
                    reason="offline explicit cancellation",
                    caller="test",
                    requested_at_utc_ns=time_ns(),
                )
                await capture.cleaned.wait()
            bad = await _terminal(database, cancelled.identifier)
            good = await _terminal(database, following.identifier)
            assert bad["state"] == "cancelled"
            assert good["state"] == "completed"
            assert capture.rejected.is_set()
            assert capture.calls.count(reference.original_url) == 1
            assert len(capture.calls) == 2
            with pytest.raises(KeyError):
                _ = await database.get_record("stale-publication")
        assert all(session.closed for session in sessions.sessions)
        assert runtimes[-1].scheduler.occupied == {}
        assert await _held(database, "cpu") == await _held(database, "http") == 0
