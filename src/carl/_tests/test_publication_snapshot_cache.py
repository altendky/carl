"""Validated publication snapshots preserve historical receipts and release before waits."""

# Compare genuine old intent encoding and observe private writer boundaries.
# pyright: reportPrivateUsage=false

from __future__ import annotations

import gc
import hashlib
import json
import weakref
from collections.abc import Sequence
from dataclasses import replace
from enum import IntEnum, StrEnum
from pathlib import Path
from typing import TYPE_CHECKING

import anyio
import pytest
from pydantic import field_serializer

from carl._tests.test_fair_discovery_native import _controller as _controller
from carl._tests.test_fair_discovery_native import anyio_backend as anyio_backend
from carl._tests.test_logical_execution_storage import _child, _setup
from carl._tests.test_stage_storage import NOW
from carl.core.json import decode_json
from carl.core.models import (
    ArtifactDraft,
    BytesDraft,
    ExternalFileDraft,
    JsonValue,
    NamedInput,
    NamedOutput,
    RecordDraft,
)
from carl.io import checkpoint_publication, logical_execution_storage
from carl.io.sqlite import Database

if TYPE_CHECKING:
    from types import TracebackType

pytestmark = pytest.mark.anyio


class _Label(StrEnum):
    VALUE = "café"


class _Number(IntEnum):
    VALUE = 7


def _record(identifier: str, value: JsonValue) -> RecordDraft:
    return RecordDraft(identifier=identifier, kind=("test", "café"), schema_version=2, value=value)


def _prepare(
    records: Sequence[RecordDraft],
    *,
    retain: bool,
    artifacts: Sequence[ArtifactDraft] = (),
    inputs: Sequence[NamedInput] = (),
    outputs: Sequence[NamedOutput] = (),
    result: JsonValue = None,
) -> checkpoint_publication.PreparedCheckpointPublication:
    prepared = checkpoint_publication.prepare(
        records=records,
        artifacts=artifacts,
        inputs=inputs,
        outputs=outputs,
        checkpoint_result=result,
        saved_image_lookup_rows=checkpoint_publication.saved_image_lookup_rows,
        retain_record_snapshots=retain,
    )
    assert prepared is not None
    return prepared


def _old_evidence_intent(
    records: Sequence[RecordDraft],
    artifacts: Sequence[ArtifactDraft],
    inputs: Sequence[NamedInput],
    outputs: Sequence[NamedOutput],
    prepared: checkpoint_publication.PreparedCheckpointPublication,
) -> dict[str, object]:
    # Historical receipt format, deliberately independent of the optimized path.
    return {
        "result": decode_json(prepared.checkpoint_result),
        "records": [r.model_dump(mode="json") for r in records],
        "artifacts": [
            [
                a.identifier,
                a.kind,
                a.media_type,
                decode_json(prepared.artifact_representations[i]),
                a.sha256 if isinstance(a, ExternalFileDraft) else prepared.artifact_digests[i],
                a.size if isinstance(a, ExternalFileDraft) else len(a.content),
                a.locator if isinstance(a, ExternalFileDraft) else None,
            ]
            for i, a in enumerate(artifacts)
        ],
        "inputs": [i.model_dump(mode="json") for i in inputs],
        "outputs": [o.model_dump(mode="json") for o in outputs],
    }


def _bytes(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


@pytest.mark.parametrize(
    "value",
    [
        {"text": "café/雪/\u2028", "nested": [None, True, {"z": [], "a": {}}]},
        {"negative_zero": -0.0, "small": 5e-324, "large": 1.2e30, "integer": 10**100},
        {"string_enum": _Label.VALUE, "int_enum": _Number.VALUE},
        [1, "value", {"value": [2.5]}],
        None,
    ],
)
async def test_cached_intent_preserves_exact_old_fingerprint_bytes(value: JsonValue) -> None:
    records = (_record("record", value),)
    inputs = (NamedInput(name=("input", "雪"), object_identifier="prior"),)
    outputs = (NamedOutput(name=("output", "café"), object_identifier="record"),)
    artifacts = (
        BytesDraft(
            identifier="body",
            kind=("test", "body"),
            media_type=None,
            representation={"format": ["raw", "é"]},
            content=b"body",
        ),
        ExternalFileDraft(
            identifier="external",
            kind=("test", "external"),
            media_type="image/png",
            representation={"width": 7},
            sha256="a" * 64,
            size=42,
            locator="body/file.png",
        ),
    )
    prepared = _prepare(
        records, retain=True, artifacts=artifacts, inputs=inputs, outputs=outputs, result=value
    )
    uncached = _prepare(
        records, retain=False, artifacts=artifacts, inputs=inputs, outputs=outputs, result=value
    )
    assert uncached.record_value_snapshots is None
    old = _old_evidence_intent(records, artifacts, inputs, outputs, uncached)
    actual = logical_execution_storage._evidence_intent(
        records, artifacts, inputs, outputs, prepared
    )
    assert _bytes(actual) == _bytes(old)
    assert logical_execution_storage._fingerprint(actual) == hashlib.sha256(_bytes(old)).hexdigest()


async def test_record_subclass_keeps_its_original_json_serialization() -> None:
    class CustomRecord(RecordDraft):
        label: str = "subclass"

        @field_serializer("value")
        def serialize_value(self, value: JsonValue) -> JsonValue:
            return {"custom": value}

    records = (CustomRecord(identifier="custom", kind=("test",), schema_version=1, value={"n": 1}),)
    prepared = _prepare(records, retain=True)
    assert logical_execution_storage._evidence_intent(
        records, (), (), (), prepared
    ) == _old_evidence_intent(records, (), (), (), prepared)


async def test_historical_parent_and_child_receipt_replays_with_cached_intent(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        store, execution = await _setup(database)
        value = {"nested": [{"label": "雪", "n": 10**40, "f": -0.0, "enum": _Label.VALUE}]}
        record = _record("parent-record", value)
        child = replace(
            _child(),
            records=(_record("child-record", value),),
            outputs=(NamedOutput(name=("child", "é"), object_identifier="child-record"),),
        )
        original = logical_execution_storage._evidence_intent

        async def publish() -> object:
            return await store.checkpoint(
                execution,
                command_identifier="historical",
                result=value,
                resume_descriptor={"next": "parse"},
                records=(record,),
                children=(child,),
                now_utc_ns=NOW,
            )

        monkeypatch.setattr(logical_execution_storage, "_evidence_intent", _old_evidence_intent)
        first = await publish()
        monkeypatch.setattr(logical_execution_storage, "_evidence_intent", original)
        assert await publish() == first
        value["nested"][0]["label"] = "changed"
        with pytest.raises(ValueError, match="intent"):
            await publish()


async def test_parent_and_child_snapshots_are_released_before_writer_wait_and_ignore_mutation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class TrackedSnapshot(dict[str, JsonValue]):
        pass

    entered, release = anyio.Event(), anyio.Event()
    references: list[weakref.ReferenceType[TrackedSnapshot]] = []
    original_snapshot = checkpoint_publication.snapshot_json

    def track(value: object) -> tuple[JsonValue, str]:
        snapshot, encoded = original_snapshot(value)
        if isinstance(snapshot, dict):
            tracked = TrackedSnapshot(snapshot)
            references.append(weakref.ref(tracked))
            return tracked, encoded
        return snapshot, encoded

    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        store, execution = await _setup(database)
        original_lock = database._connections._writer_lock

        class WriterLock:
            async def __aenter__(self) -> None:
                gc.collect()
                assert len(references) >= 2 and all(reference() is None for reference in references)
                entered.set()
                await release.wait()
                await original_lock.__aenter__()

            async def __aexit__(
                self,
                exc_type: type[BaseException] | None,
                exc: BaseException | None,
                traceback: TracebackType | None,
            ) -> None:
                await original_lock.__aexit__(exc_type, exc, traceback)

        shared = [{"text": "original", "numbers": [1, 2]}]
        value = {"a": shared, "b": shared}
        expected = decode_json(json.dumps(value))
        record = _record("parent-record", value)
        child = replace(
            _child(),
            records=(_record("child-record", value),),
            outputs=(NamedOutput(name=("child",), object_identifier="child-record"),),
        )
        monkeypatch.setattr(checkpoint_publication, "snapshot_json", track)
        # Both native run_write and asynchronous writer transactions acquire this lock.
        monkeypatch.setattr(database._connections, "_writer_lock", WriterLock())

        async def publish() -> None:
            _ = await store.checkpoint(
                execution,
                command_identifier="capture",
                result={"done": True},
                resume_descriptor=None,
                records=(record,),
                children=(child,),
                now_utc_ns=NOW,
            )

        try:
            async with anyio.create_task_group() as tasks:
                tasks.start_soon(publish)
                with anyio.fail_after(5):
                    await entered.wait()
                shared[0]["text"] = "changed"
                shared[0]["numbers"] = [99]
                release.set()
        finally:
            release.set()
        for identifier in ("parent-record", "child-record"):
            assert (await database.get_record(identifier))[2] == expected
        with pytest.raises(ValueError, match="intent"):
            await publish()


@pytest.mark.parametrize("part", ("record", "artifact", "result"))
async def test_invalid_json_preserves_preparation_fallback_for_both_modes(part: str) -> None:
    for retain in (False, True):
        assert (
            checkpoint_publication.prepare(
                records=(_record("record", object() if part == "record" else {}),),
                artifacts=(
                    BytesDraft(
                        identifier="body",
                        kind=("test",),
                        media_type=None,
                        representation=object() if part == "artifact" else {},
                        content=b"body",
                    ),
                ),
                inputs=(),
                outputs=(),
                checkpoint_result=object() if part == "result" else {},
                saved_image_lookup_rows=checkpoint_publication.saved_image_lookup_rows,
                retain_record_snapshots=retain,
            )
            is None
        )
