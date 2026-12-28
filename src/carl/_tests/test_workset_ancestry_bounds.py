"""Explicit bulk selections bound candidates independently of workspace history."""

# Real retained evidence and publication fences are exercised in isolated databases.
# pyright: reportPrivateUsage=false

import json
from pathlib import Path
from time import time_ns
from typing import Any
from uuid import uuid4

import apsw
import pytest

from carl import marketplace_projection
from carl._tests.test_mixed_bulk_review import _workspace
from carl._tests.test_mixed_workspace import _complete
from carl._tests.test_review_bulk_claim_ownership import _bulk, _provenance_async
from carl.core.composed_projection import compose_search_membership
from carl.core.json import encode_json
from carl.core.review_errors import ReviewInputError
from carl.core.review_workspace import (
    AcquireReviewBatchRequest,
    CreateReviewWorksetRequest,
    CreateReviewWorkspaceRequest,
    ReviewWorkset,
)
from carl.core.work import SchedulingScope, SchedulingScopeKind, WorkDefinition, WorkRequester
from carl.io.selected_workspace_scope import (
    expand_workspace_run_ancestry,
    partition_workspace_runs,
    selected_facebook_memberships,
)
from carl.io.sqlite import Database
from carl.marketplace_projection import _boundary, marketplace_bulk_review_projections
from carl.review import ReviewApplication

pytestmark = pytest.mark.anyio


async def _older_ancestry(database: Database, *, mixed: bool) -> None:
    providers = ("facebook", "ebay") if mixed else ("facebook",)

    def runs(connection: apsw.Connection) -> None:
        for provider in providers:
            prefix = "fb" if provider == "facebook" else "ebay"
            operation, value_json = next(
                connection.execute(
                    "SELECT object.created_by_operation_id,record.value_json FROM objects AS object JOIN records AS record ON record.object_id=object.id WHERE object.id=?",
                    (prefix + "-run",),
                )
            )
            for index in range(1, 102):
                identifier = f"{prefix}-old-{index}"
                value = json.loads(str(value_json))
                if provider == "facebook":
                    value["search_run_identifier"] = identifier + "-internal"
                _ = connection.execute(
                    "INSERT INTO objects VALUES(?,'record',?,?)",
                    (identifier, encode_json(["carl", provider, "search_run"]), operation),
                )
                _ = connection.execute(
                    "INSERT INTO records VALUES(?,1,?)", (identifier, encode_json(value))
                )
            field, value = (
                ("search_run_identifier", "fb-old-101-internal")
                if provider == "facebook"
                else ("search_run_record_identifier", "ebay-old-101")
            )
            _ = connection.execute(
                "UPDATE records SET value_json=json_set(value_json,?,?) WHERE object_id IN (SELECT id FROM objects WHERE kind_parts_json=?)",
                ("$." + field, value, encode_json(["carl", provider, "search_listing_occurrence"])),
            )

    await database._connections.run_write(runs)
    for provider in providers:
        prefix = "fb" if provider == "facebook" else "ebay"
        for index in range(1, 102):
            identifier = f"{prefix}-history-{index}"
            kind = ("carl", provider, "work", "refresh_search")
            _ = await database.enqueue_work(
                WorkDefinition(
                    identifier=identifier,
                    kind=kind,
                    payload_schema_version=1,
                    payload={"base_search_run_record_identifier": f"{prefix}-old-{index}"},
                    deduplication_identity=(identifier,),
                    not_before_utc_ns=0,
                    scopes=(
                        SchedulingScope(kind=SchedulingScopeKind.OVERALL, identity=()),
                        SchedulingScope(kind=SchedulingScopeKind.WORK_KIND, identity=kind),
                    ),
                ),
                WorkRequester(
                    request_identifier=str(uuid4()),
                    kind=("test",),
                    identifier=identifier,
                    context={},
                ),
                event_identifier=str(uuid4()),
                enqueued_at_utc_ns=time_ns(),
            )
            await _complete(
                database,
                identifier,
                result={
                    "refreshed_search_run_record_identifier": prefix + "-run"
                    if index == 1
                    else f"{prefix}-old-{index - 1}"
                },
            )


@pytest.mark.parametrize("mixed", (False, True))
@pytest.mark.parametrize("member_count", (1, 99))
async def test_claimed_worksets_include_old_only_members_beyond_hundred_runs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mixed: bool, member_count: int
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path, code_provenance=_provenance_async)
        workspace = await _workspace(app, 99)
        if not mixed:
            workspace = await app.create_review_workspace(
                CreateReviewWorkspaceRequest(name="Facebook", search_run_record_identifier="fb-run")
            )
        acquired = await app.acquire_review_batch(
            AcquireReviewBatchRequest(
                workspace_record_identifier=workspace.record_identifier,
                request_identifier="claim",
                owner_identifier="owner",
                page_size=100,
                include_travel=False,
            )
        )
        assert acquired.lease is not None
        members = acquired.lease.listing_identifiers
        if member_count == 99 and mixed:
            facebook = tuple(
                identifier for identifier in members if not identifier.startswith("ebay:")
            )
            ebay = tuple(identifier for identifier in members if identifier.startswith("ebay:"))
            assert facebook and ebay
            members = (*facebook[:1], *ebay[:98])
        else:
            members = members[:member_count]
        workset = await app.create_review_workset(
            CreateReviewWorksetRequest(
                workspace_record_identifier=workspace.record_identifier,
                name="Selected",
                listing_identifiers=members,
            )
        )
        assert isinstance(workset, ReviewWorkset)
        await _older_ancestry(database, mixed=mixed)

        async def forbidden(*_args: object, **_kwargs: object) -> Any:
            pytest.fail("Explicit selections must not enumerate the workspace candidate set")

        monkeypatch.setattr(database, "facebook_projection_membership_candidates", forbidden)
        result = await app.record_workspace_bulk_review(
            _bulk(
                workspace.record_identifier,
                selection={"kind": "workset", "workset_identifier": workset.workset_identifier},
                claim_token=acquired.lease.claim_token,
                maximum_candidate_listings_examined=member_count,
            )
        )
        assert result.selection_member_count == result.candidate_listings_examined == member_count
        assert result.recorded_count == member_count
        assert set(
            await database.latest_listing_reviews(
                workspace_record_identifier=workspace.record_identifier,
                listing_identifiers=members,
            )
        ) == set(members)
        workspace = await app.get_review_workspace(workspace.record_identifier)
        with pytest.raises(ReviewInputError, match=r"ancestry|limit"):
            await app._marketplace_workspace_projections(
                workspace, maximum_candidate_listings_examined=1000
            )


async def test_explicit_limit_and_empty_selection_do_not_expand_ancestry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path, code_provenance=_provenance_async)
        workspace = await _workspace(app, 1)

        async def forbidden(*_args: object, **_kwargs: object) -> Any:
            pytest.fail("Selection bounds must be checked before ancestry")

        monkeypatch.setattr(marketplace_projection, "expand_workspace_run_ancestry", forbidden)
        with pytest.raises(ValueError, match="selection exceeds"):
            await marketplace_bulk_review_projections(
                app,
                workspace,
                maximum_candidate_listings_examined=1,
                selected_listing_identifiers=("100000000000", "ebay:256123450000"),
            )
        _, examined, projections = await marketplace_bulk_review_projections(
            app, workspace, maximum_candidate_listings_examined=1, selected_listing_identifiers=()
        )
        assert examined == 0 and projections == ()


async def test_outside_selected_member_is_not_accepted(tmp_path: Path) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path, code_provenance=_provenance_async)
        workspace = await _workspace(app, 1)
        workset = await app.create_review_workset(
            CreateReviewWorksetRequest(
                workspace_record_identifier=workspace.record_identifier,
                name="Outside",
                listing_identifiers=("999999999999",),
            )
        )
        assert isinstance(workset, ReviewWorkset)
        with pytest.raises(ReviewInputError, match="outside the active workspace"):
            await app.record_workspace_bulk_review(
                _bulk(
                    workspace.record_identifier,
                    selection={"kind": "workset", "workset_identifier": workset.workset_identifier},
                )
            )
        assert not await database.latest_listing_reviews(
            workspace_record_identifier=workspace.record_identifier,
            listing_identifiers=("999999999999",),
        )


async def test_small_selected_membership_matches_existing_composition(tmp_path: Path) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path, code_provenance=_provenance_async)
        _ = await _workspace(app, 2)
        as_of = await database.current_completion_boundary()
        runs = await expand_workspace_run_ancestry(
            database, ("fb-run",), as_of=as_of, boundary=await _boundary(database)
        )
        facebook, _ = await partition_workspace_runs(database, runs)
        selected = ("100000000000", "100000000001")
        actual = await selected_facebook_memberships(
            database, ("fb-run",), facebook, selected, as_of=as_of
        )
        ancestry = await app._projection_search_scope(
            "fb-run", (), as_of_completion_sequence=as_of, maximum_runs=100
        )
        occurrences = await database.facebook_projection_membership_occurrences(
            selected, facebook, as_of_completion_sequence=as_of
        )
        assert actual == {
            identifier: compose_search_membership(
                listing_identifier=identifier, ancestry=ancestry, occurrences=occurrences
            )
            for identifier in selected
        }


async def test_selected_membership_seeks_ids_without_scanning_unrelated_run_cards(
    tmp_path: Path,
) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        app = ReviewApplication(database, tmp_path, code_provenance=_provenance_async)
        _ = await _workspace(app, 1)
        as_of = await database.current_completion_boundary()

        async def measure() -> int:
            steps = 0

            def progress() -> bool:
                nonlocal steps
                steps += 1
                return False

            async with database._connections.reader() as connection:
                await connection.set_progress_handler(progress, 100, id="selected-membership-cost")
                try:
                    found = await selected_facebook_memberships(
                        database,
                        ("fb-run",),
                        (("fb-run", "fb-internal"),),
                        ("100000000000",),
                        as_of=as_of,
                    )
                finally:
                    await connection.set_progress_handler(None, id="selected-membership-cost")
            assert set(found) == {"100000000000"}
            return steps

        baseline = await measure()

        def noise(connection: apsw.Connection) -> None:
            operation = next(
                connection.execute("SELECT created_by_operation_id FROM objects WHERE id='fb-run'")
            )[0]
            _ = connection.executemany(
                "INSERT INTO objects VALUES(?,'record',?,?)",
                (
                    (f"noise-{index}", '["carl","facebook","search_listing_occurrence"]', operation)
                    for index in range(2000)
                ),
            )
            _ = connection.executemany(
                "INSERT INTO records VALUES(?,1,?)",
                (
                    (
                        f"noise-{index}",
                        encode_json(
                            {
                                "listing_identifier": str(900000000000 + index),
                                "search_run_identifier": "fb-internal",
                                "page_ordinal": 0,
                                "edge_index": index,
                            }
                        ),
                    )
                    for index in range(2000)
                ),
            )

        await database._connections.run_write(noise)
        assert await measure() <= baseline + 20
