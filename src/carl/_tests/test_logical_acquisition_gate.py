"""Production acquisition ownership outlives physical phases and survives restart."""

# These fixtures inspect the actual coordinator and retain real evidence.
# pyright: reportPrivateUsage=false

import hashlib
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, cast, override

import anyio
import httpx
import pytest

from carl._tests.test_worker import _provenance
from carl.core.benchmark import BenchmarkConfig, BenchmarkScenario
from carl.core.ebay_items import CollectEbayImagePayload, collect_ebay_image_work
from carl.core.executions import LogicalExecution
from carl.core.models import JsonValue, RecordDraft
from carl.core.stages import StageDefinition
from carl.core.work import WorkCapability, WorkDefinition
from carl.io.logical_runtime import LogicalRuntime
from carl.io.scheduler_benchmark import (
    _directories,
    _enqueue,
    _images,
    _png,
    _publish,
    _State,
    _terminal,
)
from carl.io.sqlite import Database
from carl.work_runtime import RuntimeComposition, managed_worker_pool

pytestmark = pytest.mark.anyio


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


@dataclass
class _GatedState(_State):
    held_url: str = ""
    entered: anyio.Event = field(default_factory=anyio.Event)
    release: anyio.Event = field(default_factory=anyio.Event)
    dispatches: list[str] = field(default_factory=list)
    drain_entered: anyio.Event = field(default_factory=anyio.Event)
    drain_release: anyio.Event = field(default_factory=anyio.Event)
    shield_drain: bool = False
    fail_first: bool = False

    @override
    async def respond(self, request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        self.dispatches.append(url)
        if url == self.held_url and self.dispatches.count(url) == 1:
            self.entered.set()
            try:
                await self.release.wait()
            except anyio.get_cancelled_exc_class():
                if self.shield_drain:
                    with anyio.CancelScope(shield=True):
                        self.drain_entered.set()
                        await self.drain_release.wait()
                raise
            if self.fail_first:
                return httpx.Response(404, content=b"missing")
        return await super().respond(request)


async def _state(root: Path) -> _GatedState:
    config = BenchmarkConfig(
        scenario=BenchmarkScenario.HTTP_IMAGES,
        items=2,
        image_width=16,
        image_height=16,
        chunk_delay_ms=0,
    )
    state = _GatedState(config, root, await anyio.to_thread.run_sync(_png, config), _provenance())
    state.http_gate.set()
    return state


async def _peer(
    database: Database, state: _State, source: WorkDefinition, identifier: str
) -> WorkDefinition:
    payload = CollectEbayImagePayload.model_validate(source.payload)
    payload = payload.model_copy(
        update={
            "reference_record_identifier": f"reference-{identifier}",
            "url": payload.url.replace("i.ebayimg.com", "thumbs.ebayimg.com"),
        }
    )
    state.urls.add(payload.url)
    await _publish(
        database,
        state,
        (
            RecordDraft(
                identifier=payload.reference_record_identifier,
                kind=("carl", "ebay", "gallery_image_reference"),
                schema_version=1,
                value={
                    "item_identifier": payload.item_identifier,
                    "observation_record_identifier": payload.observation_record_identifier,
                    "acquisition_record_identifier": "synthetic-source",
                    "url": payload.url,
                    "gallery_order": 0,
                },
            ),
        ),
    )
    return collect_ebay_image_work(identifier=identifier, payload=payload)


def _composition(state: _State, observer: Callable[[LogicalRuntime], None]) -> RuntimeComposition:
    return RuntimeComposition(
        _directories(state.root),
        state.stateless,
        state.probe,
        state.now,
        state.coordinators,
        runtime_ready=observer,
    )


@asynccontextmanager
async def _pool(
    database: Database, state: _GatedState, composition: RuntimeComposition, *gates: anyio.Event
) -> AsyncGenerator[None]:
    async with managed_worker_pool(database, state.root, composition=composition):
        try:
            yield
        finally:
            state.release.set()
            state.drain_release.set()
            for gate in gates:
                gate.set()


@pytest.mark.parametrize("restart", (False, True))
async def test_canonical_resource_waits_for_reusable_commit_with_bounded_frontier(
    tmp_path: Path, restart: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    state = await _state(tmp_path)
    directories = _directories(tmp_path)
    directories.data.mkdir()
    publishing, publish = anyio.Event(), anyio.Event()
    parked = anyio.Event()
    recovering = False
    owner_id = "image-1"

    def observe(runtime: LogicalRuntime) -> None:
        state.runtime_ready(runtime)
        runtime.scheduler.maximum_ready = 2
        settle = runtime.storage.settle

        def available(definition: StageDefinition) -> bool:
            blocked = (
                restart
                and not recovering
                and state.release.is_set()
                and any(resource.name == "cpu" for resource in definition.resources)
            )
            if blocked:
                parked.set()
            return not blocked

        runtime.phase_available = available

        async def held(execution: LogicalExecution, **kwargs: Any) -> LogicalExecution:
            if execution.work_item_identifier == owner_id and kwargs["outcome"] == "completed":
                publishing.set()
                await publish.wait()
            return await settle(execution, **kwargs)

        monkeypatch.setattr(runtime.storage, "settle", held)

    async with Database.managed(directories.database_file, initialize=True) as database:
        definitions = await _images(database, state, 6)
        owner = definitions[1]
        other = definitions[3].model_copy(update={"identifier": "zz-unrelated"})
        state.held_url = CollectEbayImagePayload.model_validate(owner.payload).url
        peers = [await _peer(database, state, owner, f"peer-{i:03}") for i in range(20)]
        await _enqueue(database, state, [owner])
        composition = _composition(state, observe)
        async with _pool(database, state, composition, publish):
            with anyio.fail_after(10):
                await state.entered.wait()
                await _enqueue(database, state, [*peers, other])
                rows = await _terminal(database, (other.identifier,))
                assert rows[0]["state"] == "completed"
                assert state.runtime is not None
                while other.identifier in state.runtime.entries:
                    await anyio.lowlevel.checkpoint()
                assert len(state.runtime.entries) <= 2
                assert len(state.runtime._acquisitions) == 1
                assert not set(state.runtime.entries).intersection(
                    work.identifier for work in peers
                )
                assert not await database.logical_work_candidates(
                    capabilities=(WorkCapability(kind=owner.kind, payload_schema_version=1),),
                    excluded_identifiers=(owner.identifier,),
                    now_utc_ns=state.now(),
                    limit=16,
                )
                assert len(state.dispatches) == 2
                assert set(state.dispatches) == {
                    state.held_url,
                    CollectEbayImagePayload.model_validate(other.payload).url,
                }
                state.release.set()
                if restart:
                    await parked.wait()
                else:
                    await publishing.wait()
                    # Both physical vectors are free, but parent evidence is not committed.
                    assert state.runtime.scheduler.occupied.get("http", 0) == 0
                    assert state.runtime.scheduler.occupied.get("cpu", 0) == 0
                    assert (await database.work_progress((peers[0].identifier,)))[0]["attempt"] == 0
                    publish.set()
                    rows = await _terminal(
                        database, (owner.identifier, *(work.identifier for work in peers))
                    )
        if restart:
            assert state.runtime is not None
            snapshot = await state.runtime.storage.load(owner.identifier)
            assert snapshot is not None and snapshot.state == "active"
            operation = snapshot.execution.operation_identifier
            publishing = anyio.Event()
            publish = anyio.Event()
            recovering = True
            async with _pool(database, state, composition, publish):
                with anyio.fail_after(10):
                    await publishing.wait()
                    assert (await database.work_progress((peers[0].identifier,)))[0]["attempt"] == 0
                    publish.set()
                    rows = await _terminal(
                        database, (owner.identifier, *(work.identifier for work in peers))
                    )
                assert state.runtime is not None
                snapshot = await state.runtime.storage.load(owner.identifier)
                assert snapshot is not None and snapshot.execution.operation_identifier == operation
        assert all(row["state"] == "completed" for row in rows)
        references: set[str] = set()
        for row in rows:
            result = row["result"]
            assert isinstance(result, dict)
            identifier = cast(dict[str, JsonValue], result)["image_result_record_identifier"]
            assert isinstance(identifier, str)
            _, _, record = await database.get_record(identifier)
            assert isinstance(record, dict)
            assert record["sha256"] == hashlib.sha256(state.body).hexdigest()
            assert record["mime_type"] == "image/png"
            reference = cast(dict[str, JsonValue], record)["reference_record_identifier"]
            assert isinstance(reference, str)
            references.add(reference)
        assert len(references) == 1 + len(peers)
        assert len(state.dispatches) == 2


@pytest.mark.parametrize("fail_first", (False, True))
async def test_initial_prefill_serializes_fresh_aliases_and_releases_failed_owner(
    tmp_path: Path, fail_first: bool
) -> None:
    state = await _state(tmp_path)
    state.fail_first = fail_first
    directories = _directories(tmp_path)
    directories.data.mkdir()
    async with Database.managed(directories.database_file, initialize=True) as database:
        definitions = await _images(database, state, 4)
        owner, other = definitions[1], definitions[3]
        state.held_url = CollectEbayImagePayload.model_validate(owner.payload).url
        peer = await _peer(database, state, owner, "peer")
        # All three are unstarted in the same read-only candidate snapshot.
        # Only the local prefill reservation can exclude the alias here.
        await _enqueue(database, state, [owner, peer, other])
        async with _pool(database, state, _composition(state, state.runtime_ready)):
            with anyio.fail_after(10):
                await state.entered.wait()
                _ = await _terminal(database, (other.identifier,))
                assert len(state.dispatches) == 2
                assert set(state.dispatches) == {
                    state.held_url,
                    CollectEbayImagePayload.model_validate(other.payload).url,
                }
                state.release.set()
                rows = await _terminal(database, (owner.identifier, peer.identifier))
        assert rows[0]["state"] == ("terminal_failure" if fail_first else "completed")
        assert rows[1]["state"] == "completed"
        assert len(state.dispatches) == (3 if fail_first else 2)


async def test_cancelled_acquisition_successor_waits_for_physical_drain(tmp_path: Path) -> None:
    state = await _state(tmp_path)
    state.shield_drain = True
    directories = _directories(tmp_path)
    directories.data.mkdir()
    async with Database.managed(directories.database_file, initialize=True) as database:
        definitions = await _images(database, state, 4)
        owner, other = definitions[1], definitions[3]
        state.held_url = CollectEbayImagePayload.model_validate(owner.payload).url
        await _enqueue(database, state, [owner])
        async with _pool(database, state, _composition(state, state.runtime_ready)):
            with anyio.fail_after(10):
                await state.entered.wait()
                _ = await database.cancel_work(
                    owner.identifier,
                    reason="test",
                    caller="fixture",
                    requested_at_utc_ns=state.now(),
                )
                await state.drain_entered.wait()
                successor = owner.model_copy(update={"identifier": "successor"})
                await _enqueue(database, state, [successor, other])
                assert (await database.work_progress((successor.identifier,)))[0][
                    "state"
                ] == "pending"
                _ = await _terminal(database, (other.identifier,))
                assert state.dispatches.count(state.held_url) == 1
                state.drain_release.set()
                rows = await _terminal(database, (owner.identifier, successor.identifier))
        assert [row["state"] for row in rows] == ["cancelled", "completed"]
        assert state.dispatches.count(state.held_url) == 2
