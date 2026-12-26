"""Metadata-first validation preserves frozen gallery-reuse policy and failures."""

from collections.abc import Iterator
from types import SimpleNamespace
from typing import cast

import pytest
from pydantic import ValidationError

import carl.core.facebook_images as core
import carl.facebook_image_workers as workers
from carl._tests.test_facebook_images import _reference
from carl._tests.test_fair_discovery_native import anyio_backend as anyio_backend
from carl.core.acquisition_identity import facebook_image_identity
from carl.core.facebook_images import (
    GalleryImageReference,
    ImageReuseCandidateIndex,
    ImageReuseMatchKind,
    SavedImageCandidate,
    plan_image_followups,
)
from carl.core.models import JsonValue
from carl.io.sqlite import Database

pytestmark = pytest.mark.anyio
_URL = "https://scontent-lga3-1.xx.fbcdn.net/v/t39.84726-6/photo.jpg?oh=one&oe=FFFFFFFF&stp=c0.0.100.100a"
type Rows = tuple[tuple[str, dict[str, JsonValue]], ...]
type Choice = tuple[SavedImageCandidate, ImageReuseMatchKind] | None


def _ref(
    photo: str | None = "p", url: str = _URL, width: int | None = 100, height: int | None = 100
) -> GalleryImageReference:
    return _reference().model_copy(
        update={
            "photo_id": photo,
            "original_url": url,
            "declared_width": width,
            "declared_height": height,
        }
    )


def _candidate(
    identifier: str,
    *,
    photo: str | None = "p",
    url: str = _URL,
    width: int = 100,
    height: int = 100,
) -> SavedImageCandidate:
    return SavedImageCandidate(
        image_result_record_identifier=identifier,
        source_photo_id=photo,
        original_url=url,
        width=width,
        height=height,
    )


def _rows(candidates: tuple[SavedImageCandidate, ...]) -> Rows:
    return tuple(
        (
            candidate.image_result_record_identifier,
            {
                "source_photo_id": candidate.source_photo_id,
                "original_url": candidate.original_url,
                "width": candidate.width,
                "height": candidate.height,
                "image_artifact_identifier": f"body-{index}",
            },
        )
        for index, candidate in enumerate(candidates)
    )


def _parsed(rows: Rows) -> tuple[SavedImageCandidate, ...]:
    return tuple(
        SavedImageCandidate.model_validate(
            {
                "image_result_record_identifier": identifier,
                **{
                    key: value[key]
                    for key in ("source_photo_id", "original_url", "width", "height")
                },
            }
        )
        for identifier, value in rows
    )


def _legacy_choice(
    reference: GalleryImageReference, candidates: tuple[SavedImageCandidate, ...]
) -> Choice:
    # Frozen predecessor: exact groups, original source order, then max rank.
    exact: dict[tuple[str | None, str], list[SavedImageCandidate]] = {}
    source: dict[str, list[SavedImageCandidate]] = {}
    for candidate in candidates:
        exact.setdefault((candidate.source_photo_id, candidate.original_url), []).append(candidate)
        if candidate.source_photo_id is not None:
            source.setdefault(candidate.source_photo_id, []).append(candidate)

    def rank(candidate: SavedImageCandidate) -> tuple[int, int, int, str]:
        return (
            candidate.width * candidate.height,
            candidate.width,
            candidate.height,
            candidate.image_result_record_identifier,
        )

    matches = exact.get((reference.photo_id, reference.original_url), ())
    if matches:
        return max(matches, key=rank), ImageReuseMatchKind.EXACT_RENDITION
    if reference.declared_width is None or reference.declared_height is None:
        return None
    sources = (
        source.get(reference.photo_id, ())
        if reference.photo_id is not None
        else tuple(candidate for group in exact.values() for candidate in group)
    )
    adequate = tuple(
        candidate
        for candidate in sources
        if facebook_image_identity(candidate.original_url, candidate.source_photo_id)
        == reference.rendition_identity
        and candidate.width >= reference.declared_width
        and candidate.height >= reference.declared_height
    )
    return (
        (max(adequate, key=rank), ImageReuseMatchKind.SOURCE_PHOTO_ADEQUATE_DIMENSIONS)
        if adequate
        else None
    )


def test_ordered_index_and_planner_match_frozen_policy_across_identity_and_dimensions() -> None:
    photos = (None, "", "unknown_photo", "p")
    urls = (
        _URL,
        _URL.replace("oh=one", "oh=two"),
        _URL.replace("100.100a", "200.200a"),
        "https://example.invalid/photo.jpg",
    )
    candidates = tuple(
        _candidate(
            f"row-{photo_index}-{url_index}-{size}",
            photo=photo,
            url=url,
            width=width,
            height=height,
        )
        for photo_index, photo in enumerate(photos)
        for url_index, url in enumerate(urls)
        for size, (width, height) in enumerate(((100, 100), (200, 50)))
    )
    references = tuple(
        _ref(photo, url, width, height)
        for photo in photos
        for url in urls
        for width, height in ((None, None), (None, 100), (100, 100), (101, 50), (1, 1))
    )
    for pool in (candidates, tuple(reversed(candidates)), candidates[::3], ()):
        index = ImageReuseCandidateIndex(pool)
        expected = tuple(_legacy_choice(reference, pool) for reference in references)
        assert tuple(next(index.choices(reference), None) for reference in references) == expected
        plan = plan_image_followups(references, pool, 2)
        assert {
            decision.reference_index: (decision.candidate, decision.match_kind)
            for decision in plan.reuse_decisions
        } == {position: choice for position, choice in enumerate(expected) if choice is not None}


def test_null_photo_equal_ranks_keep_exact_group_order() -> None:
    pool = (
        _candidate("low", photo="", width=10, height=10),
        _candidate("tie", photo="", url=_URL.replace("oh=one", "oh=two")),
        _candidate("tie", photo=""),
    )
    for photo in (None, "", "unknown_photo"):
        reference = _ref(photo, _URL.replace("oh=one", "oh=three"))
        assert next(ImageReuseCandidateIndex(pool).choices(reference), None) == _legacy_choice(
            reference, pool
        )


def test_exact_only_planning_does_not_build_canonical_sources(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def forbidden(_url: str, _photo: str | None = None) -> tuple[str, ...]:
        pytest.fail("An exact match must not canonicalize historical alternatives")

    monkeypatch.setattr(core, "facebook_image_identity", forbidden)
    plan = plan_image_followups((_ref(width=None, height=None),), (_candidate("exact"),), 0)
    assert plan.reuse_decisions[0].match_kind is ImageReuseMatchKind.EXACT_RENDITION


@pytest.mark.parametrize("available", ((0, 1, 2, 3), (0,), (2,), (3,), ()))
async def test_selective_validation_matches_full_validation_with_winner_fallback(
    monkeypatch: pytest.MonkeyPatch, available: tuple[int, ...]
) -> None:
    candidates = (
        _candidate("exact-small", width=1, height=1),
        _candidate("exact-best", width=200, height=200),
        _candidate("adequate", url=_URL.replace("oh=one", "oh=two"), width=500, height=500),
        _candidate("unrelated", url=_URL.replace("100.100a", "400.400a"), width=1000, height=1000),
    )
    rows = _rows(candidates)
    calls: list[str] = []

    async def artifact(_database: Database, identifier: str) -> bool:
        calls.append(identifier)
        return identifier in {f"body-{position}" for position in available}

    monkeypatch.setattr(workers, "image_artifact_available", artifact)
    references = (_ref(), _ref(width=300, height=300))
    selected = await workers.validate_saved_image_results(
        cast(Database, object()), rows, references=references
    )
    valid = _parsed(tuple(row for position, row in enumerate(rows) if position in available))
    assert tuple(_legacy_choice(reference, _parsed(selected)) for reference in references) == tuple(
        _legacy_choice(reference, valid) for reference in references
    )
    assert len(calls) == len(set(calls))
    assert "body-3" not in calls


@pytest.mark.parametrize("failure", (FileNotFoundError, ValueError))
async def test_missing_or_corrupt_preferred_bytes_fall_back_to_lower_exact(
    failure: type[Exception],
) -> None:
    calls: list[str] = []

    async def get_artifact(
        identifier: str, *, maximum_bytes: int
    ) -> tuple[dict[str, JsonValue], bytes]:
        assert maximum_bytes == 100_000_000
        calls.append(identifier)
        if identifier == "body-1":
            raise failure("unavailable preferred file")
        return {}, b"verified lower candidate"

    rows = _rows((_candidate("lower"), _candidate("preferred", width=200, height=200)))
    selected = await workers.validate_saved_image_results(
        cast(Database, cast(object, SimpleNamespace(get_artifact=get_artifact))),
        rows,
        references=(_ref(),),
    )
    assert [identifier for identifier, _ in selected] == ["lower"]
    assert calls == ["body-1", "body-0"]


@pytest.mark.parametrize("available", (False, True))
@pytest.mark.parametrize("chooser", (False, True))
async def test_malformed_metadata_preserves_validate_bytes_before_parser_error(
    monkeypatch: pytest.MonkeyPatch, available: bool, chooser: bool
) -> None:
    rows = _rows((_candidate("good"), _candidate("malformed")))
    rows[1][1]["width"] = "bad"
    calls: list[str] = []

    async def artifact(_database: Database, identifier: str) -> bool:
        calls.append(identifier)
        return identifier == "body-0" or available

    monkeypatch.setattr(workers, "image_artifact_available", artifact)
    selected = await workers.validate_saved_image_results(
        cast(Database, object()), rows, references=(_ref(),) if chooser else None
    )
    if available:
        with pytest.raises(ValidationError):
            _parsed(selected)
    else:
        assert [candidate.image_result_record_identifier for candidate in _parsed(selected)] == [
            "good"
        ]
    assert calls == ["body-0", "body-1"]


async def test_shared_artifact_is_checked_once_outputs_keep_input_order_and_cache_is_per_call(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rows = _rows((_candidate("first", photo="first"), _candidate("second", photo="second")))
    for _, value in rows:
        value["image_artifact_identifier"] = "shared"
    calls: list[str] = []
    present = True

    async def artifact(_database: Database, identifier: str) -> bool:
        calls.append(identifier)
        return present

    monkeypatch.setattr(workers, "image_artifact_available", artifact)
    references = (_ref("second"), _ref("first"))
    assert (
        await workers.validate_saved_image_results(
            cast(Database, object()), rows, references=references
        )
        == rows
    )
    assert calls == ["shared"]
    present = False
    assert (
        await workers.validate_saved_image_results(
            cast(Database, object()), rows, references=references
        )
        == ()
    )
    assert calls == ["shared", "shared"]


@pytest.mark.parametrize("last_available", (False, True))
async def test_many_failed_candidates_and_duplicate_reference_shapes_advance_linearly(
    monkeypatch: pytest.MonkeyPatch, last_available: bool
) -> None:
    rows = _rows(tuple(_candidate(f"row-{index:04d}") for index in range(1000)))
    references = tuple(
        _ref().model_copy(update={"listing_id": str(index + 1)}) for index in range(1000)
    )
    calls: list[str] = []
    choice_calls = yielded = 0
    choices = ImageReuseCandidateIndex.choices

    def counted(
        self: ImageReuseCandidateIndex, reference: GalleryImageReference
    ) -> Iterator[tuple[SavedImageCandidate, ImageReuseMatchKind]]:
        nonlocal choice_calls, yielded
        choice_calls += 1
        for choice in choices(self, reference):
            yielded += 1
            yield choice

    async def artifact(_database: Database, identifier: str) -> bool:
        calls.append(identifier)
        return last_available and identifier == "body-0"

    monkeypatch.setattr(ImageReuseCandidateIndex, "choices", counted)
    monkeypatch.setattr(workers, "image_artifact_available", artifact)
    selected = await workers.validate_saved_image_results(
        cast(Database, object()), rows, references=references
    )
    assert selected == (rows[:1] if last_available else ())
    assert choice_calls == 1 and yielded == len(calls) == len(set(calls)) == 1000


@pytest.mark.parametrize("first_available", (False, True))
async def test_duplicate_ids_keep_full_validation_and_frozen_null_ties(
    monkeypatch: pytest.MonkeyPatch, first_available: bool
) -> None:
    rows = _rows(
        (
            _candidate("low", photo="", width=1, height=1),
            _candidate("tie", photo="", url=_URL.replace("oh=one", "oh=two")),
            _candidate("tie", photo=""),
        )
    )
    calls: list[str] = []

    async def artifact(_database: Database, identifier: str) -> bool:
        calls.append(identifier)
        return identifier != "body-0" or first_available

    monkeypatch.setattr(workers, "image_artifact_available", artifact)
    reference = _ref(None, _URL.replace("oh=one", "oh=three"))
    selected = await workers.validate_saved_image_results(
        cast(Database, object()), rows, references=(reference,)
    )
    expected = _parsed(rows if first_available else rows[1:])
    assert _legacy_choice(reference, _parsed(selected)) == _legacy_choice(reference, expected)
    assert calls == ["body-0", "body-1", "body-2"]
