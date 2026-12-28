"""Refresh inventory seeks current exact rendition keys in one reader snapshot."""

# Compare frozen inventory semantics and inspect bounded SQL discovery directly.
# pyright: reportPrivateUsage=false

import json
from collections.abc import Sequence
from pathlib import Path
from typing import cast

import apsw
import pytest

from carl import facebook_refresh_workers as workers
from carl._tests.test_ebay_item_workers import _identifiers, _retain_records
from carl._tests.test_facebook_images import _reference
from carl._tests.test_facebook_refresh_performance import _payload
from carl._tests.test_fair_discovery_native import _controller as _controller
from carl._tests.test_fair_discovery_native import anyio_backend as anyio_backend
from carl._tests.test_pipeline_search_occurrences import _attempt
from carl.core.facebook import FacebookItemResponseKind
from carl.core.facebook_refresh import REFRESH_SEARCH_WORK_KIND
from carl.core.facebook_work import SuccessfulItemPageResult
from carl.core.json import encode_json
from carl.core.models import JsonValue, RecordDraft
from carl.core.worker import RetryWork
from carl.io.sqlite import Database

pytestmark = pytest.mark.anyio
_URL = "https://scontent.example.net/photo.jpg?oh=one&oe=FFFFFFFF"


def _record(
    identifier: str,
    photo: str | None,
    url: str,
    *,
    state: str = "saved",
    marketplace: str = "facebook",
) -> RecordDraft:
    return RecordDraft(
        identifier=identifier,
        kind=("carl", marketplace, "image_result"),
        schema_version=1,
        value={"state": state, "source_photo_id": photo, "original_url": url},
    )


async def _legacy_inventory(database: Database) -> frozenset[tuple[str | None, str]]:
    async with database._connections.reader() as connection:
        rows = await (
            await connection.execute(
                """SELECT json_extract(records.value_json, '$.source_photo_id'),
                          json_extract(records.value_json, '$.original_url')
                   FROM objects JOIN records ON records.object_id=objects.id
                   WHERE objects.kind_parts_json=?
                     AND json_extract(records.value_json, '$.state')='saved'""",
                (encode_json(["carl", "facebook", "image_result"]),),
            )
        ).fetchall()
    return frozenset(cast(tuple[str | None, str], row) for row in rows)


async def test_scoped_inventory_matches_legacy_intersection_for_exact_keys(tmp_path: Path) -> None:
    identifiers = _identifiers()
    async with Database.managed(tmp_path / "database.sqlite3", initialize=True) as database:
        await _retain_records(
            database,
            (
                _record("saved", "photo", _URL),
                _record("duplicate", "photo", _URL),
                _record("null-photo", None, _URL + "&null=1"),
                _record("failed", "failed", _URL + "&failed=1", state="failed"),
                _record("wrong-kind", "wrong", _URL + "&wrong=1", marketplace="ebay"),
                _record("noise", "unrequested", _URL + "&noise=1"),
            ),
            identifiers,
        )
        requested = (
            ("photo", _URL),
            ("photo", _URL),
            (None, _URL + "&null=1"),
            ("failed", _URL + "&failed=1"),
            ("wrong", _URL + "&wrong=1"),
            ("photo", _URL.replace("oh=one", "oh=two")),
            ("other-photo", _URL),
            (None, _URL),
        )
        legacy = await _legacy_inventory(database)
        assert await database.saved_facebook_image_renditions() == legacy
        assert (
            await database.saved_facebook_image_renditions(requested)
            == legacy.intersection(requested)
            == frozenset({("photo", _URL), (None, _URL + "&null=1")})
        )


async def test_empty_rendition_scope_does_not_borrow_a_reader(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "database.sqlite3", initialize=True) as database:
        monkeypatch.setattr(
            database._connections,
            "reader",
            lambda: pytest.fail("Empty scope must not fall back to global inventory"),
        )
        assert await database.saved_facebook_image_renditions(()) == frozenset()


async def test_chunked_inventory_keeps_one_snapshot_and_deduplicates_requests(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "database.sqlite3", initialize=True) as database:
        await _retain_records(database, (_record("seed", "0", _URL),), _identifiers())
        requested = tuple((str(index), _URL) for index in range(1001))
        sizes: list[int] = []
        statements: list[str] = []

        def trace(_cursor: object, sql: str, bindings: object) -> bool:
            statements.append(sql)
            if "INDEXED BY records_saved_image_rendition" in sql:
                sizes.append(len(json.loads(cast(tuple[str, str], bindings)[0])))
                if len(sizes) == 2:
                    # Publish the final requested key after the first chunk
                    # established its read snapshot, using an independent writer.
                    with apsw.Connection(str(database.path)) as writer:
                        _ = writer.execute(
                            """INSERT INTO objects
                               SELECT 'late','record',kind_parts_json,created_by_operation_id
                               FROM objects WHERE id='seed'"""
                        )
                        _ = writer.execute(
                            "INSERT INTO records VALUES('late',1,?)",
                            (encode_json(_record("late", "1000", _URL).value),),
                        )
            return True

        async with database._connections.reader_no_transaction() as connection:
            connection.set_exec_trace(trace)
            try:
                result = await database.saved_facebook_image_renditions(
                    (*requested, requested[0], requested[-1])
                )
            finally:
                connection.set_exec_trace(None)
        assert result == frozenset({("0", _URL)})
        assert sizes == [1000, 1]
        assert sum(sql.startswith("BEGIN") for sql in statements) == 1
        assert sum(sql == "COMMIT" for sql in statements) == 1
        assert await database.saved_facebook_image_renditions((requested[-1],)) == frozenset(
            {requested[-1]}
        )


async def _scoped_steps(database: Database) -> int:
    steps = 0

    def progress() -> bool:
        nonlocal steps
        steps += 10
        return False

    async with database._connections.reader_no_transaction() as connection:
        await connection.set_progress_handler(progress, nsteps=10, id="scoped-rendition-cost")
        try:
            assert await database.saved_facebook_image_renditions(
                (("match", _URL), ("missing", _URL + "&absent=1"))
            ) == frozenset({("match", _URL)})
        finally:
            await connection.set_progress_handler(None, id="scoped-rendition-cost")
    return steps


async def test_scoped_inventory_vm_cost_does_not_grow_with_unrelated_history(
    tmp_path: Path,
) -> None:
    identifiers = _identifiers()
    async with Database.managed(tmp_path / "database.sqlite3", initialize=True) as database:
        await _retain_records(database, (_record("match", "match", _URL),), identifiers)
        before = await _scoped_steps(database)
        await _retain_records(
            database,
            tuple(
                _record(f"noise-{index}", f"noise-{index}", _URL + f"&noise={index}")
                for index in range(4096)
            ),
            identifiers,
        )
        after = await _scoped_steps(database)
        assert after <= before + 100


async def test_refresh_resumption_keeps_exact_membership_budget_and_reference_order(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    payload = _payload().model_copy(update={"maximum_images": 2})
    keys = (("saved", _URL), ("alias", _URL + "&alias=2"), ("third", _URL + "&third=1"))
    references = tuple(
        _reference().model_copy(
            update={"photo_id": photo, "original_url": url, "gallery_order": index}
        )
        for index, (photo, url) in enumerate((keys[0], keys[1], keys[1], keys[2]))
    )
    identifiers = _identifiers()
    async with Database.managed(tmp_path / "database.sqlite3", initialize=True) as database:
        await _retain_records(
            database,
            (
                *(
                    RecordDraft(
                        identifier=identifier,
                        kind=("carl", "facebook", "search_run"),
                        schema_version=1,
                        value={
                            "request": payload.search.request.model_dump(mode="json"),
                            "traversal": {"unique_listing_identifiers": ["123"]},
                        },
                    )
                    for identifier in ("base", "fresh")
                ),
                RecordDraft(
                    identifier="observation",
                    kind=("carl", "facebook", "listing_observation"),
                    schema_version=1,
                    value={},
                ),
                _record("saved", *keys[0]),
                _record("other-signed-alias", "alias", _URL + "&alias=1"),
            ),
            identifiers,
        )
        context = await _attempt(
            database, "refresh", "facebook", work_kind=REFRESH_SEARCH_WORK_KIND
        )
        original_inventory = database.saved_facebook_image_renditions
        scopes: list[tuple[tuple[str | None, str], ...]] = []
        observed_resumptions: list[tuple[str, ...]] = []

        async def inventory(
            renditions: Sequence[tuple[str | None, str]] | None = None,
        ) -> frozenset[tuple[str | None, str]]:
            assert renditions is not None
            scopes.append(tuple(renditions))
            return await original_inventory(renditions)

        async def successful(_listing_ids: Sequence[str]) -> tuple[SuccessfulItemPageResult, ...]:
            return (
                SuccessfulItemPageResult(
                    listing_id="123",
                    acquisition_record_identifier="acquisition",
                    observation_record_identifier="observation",
                    response_classification=FacebookItemResponseKind.FULL_LISTING,
                    acquisition_completion_sequence=1,
                    extraction_completion_sequence=2,
                ),
            )

        async def pending() -> dict[tuple[str | None, str], tuple[str, ...]]:
            return {
                keys[0]: ("saved-extraction",),
                keys[1]: ("first", "second"),
                keys[2]: ("third",),
            }

        async def works(
            _database: Database, requested: tuple[str, ...]
        ) -> tuple[dict[str, JsonValue], ...]:
            observed_resumptions.append(requested)
            return tuple({"state": "pending"} for _ in requested)

        monkeypatch.setattr(database, "saved_facebook_image_renditions", inventory)
        monkeypatch.setattr(database, "successful_facebook_item_page_results", successful)
        monkeypatch.setattr(database, "pending_facebook_image_extractions", pending)
        monkeypatch.setattr(workers, "gallery_references", lambda **_kwargs: references)
        monkeypatch.setattr(workers, "_works", works)
        outcome = await workers._image_phase(
            payload,
            {"refreshed_search_run_record_identifier": "fresh", "prior_image_collection_count": 1},
            context,
            workers.RefreshWorkerDependencies(database, identifiers),
        )
        assert isinstance(outcome, RetryWork)
        assert scopes == [(keys[0], keys[1], keys[1], keys[2])]
        assert observed_resumptions == [("first", "second")]
        assert outcome.result["resumed_image_extraction_work_identifiers"] == ["first", "second"]
