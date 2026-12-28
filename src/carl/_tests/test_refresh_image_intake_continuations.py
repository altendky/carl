"""Refresh image intake yields bounded turns with replayable progress."""

# Use the real SQLite requester and acquisition deduplication fences.
# pyright: reportPrivateUsage=false

from pathlib import Path
from time import time_ns

import pytest

from carl import facebook_refresh_workers as refresh
from carl._tests.test_ebay_item_workers import _identifiers, _retain_records
from carl._tests.test_facebook_acquisition_reuse import URL, _reference
from carl._tests.test_facebook_refresh_performance import _payload
from carl._tests.test_pipeline_search_occurrences import _attempt
from carl.core.facebook_refresh import REFRESH_SEARCH_WORK_KIND
from carl.core.models import JsonValue, RecordDraft
from carl.core.worker import RetryWork
from carl.io.logical_benchmark import _measure_writer
from carl.io.sqlite import Database

pytestmark = pytest.mark.anyio


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


async def _plan(database: Database, count: int, *, expiring_at: int | None = None) -> None:
    references = tuple(
        _reference(URL).model_copy(
            update={
                "gallery_order": index,
                "photo_id": f"photo-{index}",
                "original_url": (
                    URL.replace("oe=FFFFFFFF", f"oe={expiring_at:x}")
                    if expiring_at is not None and index == 1
                    else URL
                )
                + f"&image={index}",
            }
        )
        for index in range(count)
    )
    identifiers = tuple(f"reference-{index}" for index in range(count))
    await _retain_records(
        database,
        (
            *tuple(
                RecordDraft(
                    identifier=identifier,
                    kind=("carl", "facebook", "gallery_image_reference"),
                    schema_version=1,
                    value=reference.model_dump(mode="json"),
                )
                for identifier, reference in zip(identifiers, references, strict=True)
            ),
            RecordDraft(
                identifier=refresh._stable_identifier("refresh", "image_plan"),
                kind=("carl", "facebook", "image_followup_plan"),
                schema_version=1,
                value={
                    "reference_record_identifiers": list(identifiers),
                    "selected_reference_record_identifiers": list(identifiers),
                    "reuse_decisions": [],
                },
            ),
        ),
        _identifiers(),
    )


async def _image_count(database: Database) -> int:
    async with database._connections.reader() as connection:
        rows = await (
            await connection.execute("SELECT count(*) FROM work_items WHERE id!='refresh'")
        ).fetchall()
    assert len(rows) == 1 and isinstance(rows[0][0], int)
    return rows[0][0]


async def test_images_queue_before_full_intake_and_resume_without_duplicate_writes(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "database.sqlite3", initialize=True) as database:
        await _plan(database, 65)
        context = await _attempt(
            database, "refresh", "facebook", work_kind=REFRESH_SEARCH_WORK_KIND
        )
        dependencies = refresh.RefreshWorkerDependencies(database, _identifiers())
        checkpoint: dict[str, JsonValue] = {
            "stage": "items_complete",
            "refreshed_search_run_record_identifier": "fresh",
        }
        first = await refresh._image_phase(_payload(), checkpoint, context, dependencies)
        assert isinstance(first, RetryWork) and isinstance(first.result, dict)
        assert first.reason == {"kind": "continue_refresh", "next_stage": "images"}
        assert first.delay_ns == 0 and first.progress_watch is None
        assert first.result["image_intake_offset"] == 32
        assert first.result["image_intake_complete"] is False
        assert await _image_count(database) == 32
        async with _measure_writer(database._connections) as replay:
            repeated = await refresh._image_phase(_payload(), checkpoint, context, dependencies)
        assert repeated == first and replay.transactions == 0
        second = await refresh._image_phase(_payload(), first.result, context, dependencies)
        assert isinstance(second, RetryWork) and isinstance(second.result, dict)
        assert second.result["image_intake_offset"] == 64
        assert await _image_count(database) == 64
        third = await refresh._image_phase(_payload(), second.result, context, dependencies)
        assert isinstance(third, RetryWork) and isinstance(third.result, dict)
        assert third.reason == {"kind": "waiting_for_image_collections"}
        assert third.result["image_intake_complete"] is True
        assert third.result["image_intake_offset"] == 65
        assert len(third.result["image_collection_work_identifiers"]) == 65
        assert await _image_count(database) == 65
        async with _measure_writer(database._connections) as settled_replay:
            assert (
                await refresh._image_phase(_payload(), third.result, context, dependencies) == third
            )
        assert settled_replay.transactions == 0


async def test_intake_replays_after_a_partial_batch_crash_without_duplicate_images(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "database.sqlite3", initialize=True) as database:
        await _plan(database, 35)
        context = await _attempt(
            database, "refresh", "facebook", work_kind=REFRESH_SEARCH_WORK_KIND
        )
        dependencies = refresh.RefreshWorkerDependencies(database, _identifiers())
        original = database.enqueue_work_with_requests
        attempts = 0

        async def interrupted(*args, **kwargs):
            nonlocal attempts
            attempts += 1
            if attempts == 5:
                raise RuntimeError("process interrupted during image intake")
            return await original(*args, **kwargs)

        monkeypatch.setattr(database, "enqueue_work_with_requests", interrupted)
        checkpoint = {"refreshed_search_run_record_identifier": "fresh"}
        with pytest.raises(RuntimeError, match="interrupted"):
            _ = await refresh._image_phase(_payload(), checkpoint, context, dependencies)
        assert await _image_count(database) == 4
        monkeypatch.setattr(database, "enqueue_work_with_requests", original)
        resumed = await refresh._image_phase(_payload(), checkpoint, context, dependencies)
        assert isinstance(resumed, RetryWork) and isinstance(resumed.result, dict)
        assert resumed.result["image_intake_offset"] == 32
        assert await _image_count(database) == 32
        final = await refresh._image_phase(_payload(), resumed.result, context, dependencies)
        assert isinstance(final, RetryWork) and isinstance(final.result, dict)
        assert final.result["image_intake_offset"] == 35
        assert await _image_count(database) == 35


async def test_expirations_and_stale_gallery_counts_survive_intake_continuations(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = time_ns()
    expires = now // 1_000_000_000 + 10
    clock = [now]
    monkeypatch.setattr(refresh, "_IMAGE_INTAKE_BATCH_SIZE", 1)
    async with Database.managed(tmp_path / "database.sqlite3", initialize=True) as database:
        await _plan(database, 2, expiring_at=expires)
        context = await _attempt(
            database, "refresh", "facebook", work_kind=REFRESH_SEARCH_WORK_KIND
        )
        dependencies = refresh.RefreshWorkerDependencies(
            database, _identifiers(), utc_now_ns=lambda: clock[0]
        )
        first = await refresh._image_phase(
            _payload(), {"refreshed_search_run_record_identifier": "fresh"}, context, dependencies
        )
        assert isinstance(first, RetryWork) and isinstance(first.result, dict)
        clock[0] = (expires + 1) * 1_000_000_000
        second = await refresh._image_phase(_payload(), first.result, context, dependencies)
        assert isinstance(second, RetryWork) and isinstance(second.result, dict)
        assert second.result["expired_image_renditions_skipped"] == 1
        assert second.result["gallery_stale_listing_identifiers"] == ["123"]
        assert second.result["image_intake_complete"] is True
        assert await _image_count(database) == 1
        third = await refresh._image_phase(_payload(), second.result, context, dependencies)
        assert isinstance(third, RetryWork) and isinstance(third.result, dict)
        assert third.result["expired_image_renditions_skipped"] == 1
        assert third.result["gallery_stale_listing_identifiers"] == ["123"]
        assert await _image_count(database) == 1
