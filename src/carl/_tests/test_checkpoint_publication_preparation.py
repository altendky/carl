"""Checkpoint preparation preserves fenced publication and failure precedence."""

# Assert genuine writer ownership, publication rows, and private preparation seams.
# pyright: reportPrivateUsage=false

import hashlib
from pathlib import Path

import anyio
import apsw
import pytest
from pydantic import ValidationError

from carl._tests.test_stage_storage import NOW, _claim, _definition, _enqueue, _scalar
from carl.core.models import (
    ArtifactDraft,
    BytesDraft,
    ExternalFileDraft,
    JsonValue,
    NamedInput,
    NamedOutput,
    RecordDraft,
)
from carl.core.stages import StageLease, StageWaitKind, WaitWork
from carl.io import checkpoint_publication
from carl.io.sqlite import Database, LeaseLostError

pytestmark = pytest.mark.anyio


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


async def _lease(database: Database) -> StageLease:
    await _enqueue(database, "work")
    await database.register_stage(_definition(resources=()), created_at_utc_ns=NOW)
    lease = (await _claim(database)).lease
    assert lease is not None
    return lease


async def _publish(
    database: Database,
    lease: StageLease,
    *,
    records: tuple[RecordDraft, ...] = (),
    artifacts: tuple[ArtifactDraft, ...] = (),
    outputs: tuple[NamedOutput, ...] = (),
    inputs: tuple[NamedInput, ...] = (),
    result: JsonValue = None,
    token: str | None = None,
) -> None:
    await database.publish_leased_operation_checkpoint(
        work_item_identifier="work",
        lease_token=lease.token if token is None else token,
        worker_identifier=lease.work_lease.worker_identifier,
        utc_now_ns=lambda: NOW + 1,
        operation_id=lease.definition.operation_identifier,
        records=records,
        artifacts=artifacts,
        outputs=outputs,
        inputs=inputs,
        checkpoint_result=result,
    )


def _record(identifier: str, value: JsonValue = None) -> RecordDraft:
    return RecordDraft(identifier=identifier, kind=("test", "page"), schema_version=1, value=value)


def _bytes(identifier: str, representation: JsonValue = None) -> BytesDraft:
    return BytesDraft(
        identifier=identifier,
        kind=("test", "body"),
        media_type="application/octet-stream",
        representation=representation,
        content=b"same retained bytes",
    )


async def test_preparation_encodes_before_writer_and_retains_artifact_identities(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        lease = await _lease(database)
        await _publish(database, lease, records=(_record("input-record"),))
        original = checkpoint_publication.encode_json
        result = {"phase": "checkpoint"}
        result_encodes = 0

        def encode(value: object, *, indent: int | None = None) -> str:
            nonlocal result_encodes
            assert (
                database._connections._current_writer_task_identifier != anyio.get_current_task().id
            )
            result_encodes += value is result
            return original(value, indent=indent)

        monkeypatch.setattr(checkpoint_publication, "encode_json", encode)
        image = RecordDraft(
            identifier="saved-image",
            kind=("carl", "facebook", "image_result"),
            schema_version=1,
            value={"state": "saved", "source_photo_id": "photo-1"},
        )
        external = ExternalFileDraft(
            identifier="external",
            kind=("test", "external_body"),
            media_type=None,
            representation={"format": "external"},
            sha256="a" * 64,
            size=42,
            locator="responses/does-not-need-to-exist.bin",
        )
        await _publish(
            database,
            lease,
            records=(image,),
            artifacts=(_bytes("body-1", {}), _bytes("body-2", {}), external),
            outputs=tuple(
                NamedOutput(name=(identifier,), object_identifier=identifier)
                for identifier in ("saved-image", "body-1", "body-2", "external")
            ),
            inputs=(NamedInput(name=("prior-page",), object_identifier="input-record"),) * 2,
            result=result,
        )
        assert result_encodes == 1
        assert (await database.work("work"))["result"] == result
        assert (await database.operation(lease.definition.operation_identifier))["result"] == result
        assert await _scalar(database, "SELECT count(*) FROM artifacts") == 2
        assert await _scalar(database, "SELECT count(*) FROM content") == 1
        assert await _scalar(database, "SELECT count(*) FROM external_artifacts") == 1
        assert await _scalar(database, "SELECT count(*) FROM operation_outputs") == 4
        assert await _scalar(database, "SELECT count(*) FROM operation_inputs") == 1
        assert (
            await _scalar(database, "SELECT sha256 FROM content")
            == hashlib.sha256(b"same retained bytes").hexdigest()
        )
        assert (
            await _scalar(
                database,
                "SELECT count(*) FROM saved_image_lookup WHERE result_object_id='saved-image'",
            )
            == 1
        )


async def test_suspend_prepares_before_outer_writer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        lease = await _lease(database)
        original = checkpoint_publication.prepare
        calls = 0

        def prepare(
            **kwargs: JsonValue,
        ) -> checkpoint_publication.PreparedCheckpointPublication | None:
            nonlocal calls
            calls += 1
            assert (
                database._connections._current_writer_task_identifier != anyio.get_current_task().id
            )
            return original(**kwargs)

        monkeypatch.setattr(checkpoint_publication, "prepare", prepare)
        await database.suspend_stage(
            lease,
            WaitWork(
                continuation=_definition(identifier="next", resources=()),
                wait_kind=StageWaitKind.TIME,
                result={"page": 1},
            ),
            now_utc_ns=NOW + 1,
            records=(_record("checkpoint"),),
        )
        assert calls == 1


@pytest.mark.parametrize("invalid_part", ("record", "artifact", "result"))
async def test_invalid_preparation_does_not_preempt_lease_or_duplicate_errors(
    tmp_path: Path, invalid_part: str
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        lease = await _lease(database)
        records = (_record("duplicate"),) * 2
        artifacts = ()
        result: JsonValue = {}
        if invalid_part == "record":
            records += (_record("invalid", object()),)
        elif invalid_part == "artifact":
            artifacts = (_bytes("invalid-artifact", object()),)
        else:
            result = object()
        with pytest.raises(LeaseLostError):
            await _publish(
                database, lease, records=records, artifacts=artifacts, result=result, token="stale"
            )
        with pytest.raises(apsw.ConstraintError):
            await _publish(database, lease, records=records, artifacts=artifacts, result=result)
        assert await _scalar(database, "SELECT count(*) FROM objects WHERE id='duplicate'") == 0
        assert await database.validate_stage(lease, now_utc_ns=NOW + 2)


async def test_late_invalid_checkpoint_rolls_back_evidence_lookup_and_progress(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        lease = await _lease(database)
        before = await database.work_progress_watermark()
        image = RecordDraft(
            identifier="image",
            kind=("carl", "facebook", "image_result"),
            schema_version=1,
            value={"state": "saved", "source_photo_id": "photo-1"},
        )
        with pytest.raises(ValidationError):
            await _publish(
                database,
                lease,
                records=(image,),
                artifacts=(_bytes("body"),),
                outputs=(NamedOutput(name=("image",), object_identifier="image"),),
                result=object(),
            )
        assert (
            await _scalar(database, "SELECT count(*) FROM objects WHERE id IN ('image','body')")
            == 0
        )
        assert await _scalar(database, "SELECT count(*) FROM saved_image_lookup") == 0
        assert await _scalar(database, "SELECT count(*) FROM content") == 0
        assert await database.work_progress_watermark() == before
