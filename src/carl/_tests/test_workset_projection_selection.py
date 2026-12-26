"""Explicit workset projections hydrate selected members without enumerating scope."""

# Exercise the private batch boundary using retained marketplace evidence.
# pyright: reportPrivateUsage=false

from pathlib import Path

import pytest

from carl._tests.test_mixed_bulk_review import _workspace
from carl._tests.test_review_workspace import _provenance
from carl.core.models import CodeProvenance
from carl.io.sqlite import Database
from carl.review import ReviewApplication


@pytest.mark.anyio
async def test_workset_bulk_projection_does_not_scan_the_whole_workspace(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    membership_scan_called = False

    async def membership_candidates(*_args: object, **_kwargs: object) -> tuple[object, ...]:
        nonlocal membership_scan_called
        membership_scan_called = True
        return ()

    monkeypatch.setattr(
        Database, "facebook_projection_membership_candidates", membership_candidates
    )
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:

        async def provenance() -> CodeProvenance:
            return _provenance()

        application = ReviewApplication(
            database=database, repository_root=tmp_path, code_provenance=provenance
        )
        workspace = await _workspace(application, 3)
        boundary = await database.current_completion_boundary()
        as_of, examined, projections = await application._workspace_bulk_review_projections(
            workspace,
            maximum_candidate_listings_examined=1,
            selected_listing_identifiers=("100000000000",),
        )

    assert as_of == boundary
    assert examined == 1
    assert [projection.listing_identifier for projection in projections] == ["100000000000"]
    assert projections[0].search_membership is not None
    assert not membership_scan_called
