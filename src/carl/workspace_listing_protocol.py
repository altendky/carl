"""Application read primitives used by the bounded workspace browsing adapter."""

from collections.abc import Sequence
from typing import Protocol

from carl.core.composed_projection import (
    ComposedListingProjection,
    ListingObservationCandidate,
    ProjectionAnalysisDescriptor,
    SearchCardCandidate,
    StatusObservationCandidate,
)
from carl.core.review_workspace import ReviewWorkspace
from carl.io.sqlite import Database


class WorkspaceListingApplication(Protocol):
    @property
    def database(self) -> Database: ...

    async def get_review_workspace(
        self, record_identifier: str, *, include_work_history: bool = True
    ) -> ReviewWorkspace: ...

    @staticmethod
    def _workspace_current_search_runs(workspace: ReviewWorkspace) -> tuple[str, ...]: ...

    async def _travel_origin_identity(self, *, enabled: bool) -> str | None: ...

    @staticmethod
    def _bounded_observations_by_listing(
        observations: tuple[ListingObservationCandidate, ...], *, maximum_per_listing: int
    ) -> tuple[dict[str, tuple[ListingObservationCandidate, ...]], frozenset[str]]: ...

    @staticmethod
    def _bounded_search_cards_by_listing(
        search_cards: tuple[SearchCardCandidate, ...], *, maximum_per_listing: int
    ) -> tuple[dict[str, tuple[SearchCardCandidate, ...]], frozenset[str]]: ...

    async def _projection_analyses_by_listing(
        self,
        listing_identifiers: tuple[str, ...],
        *,
        product_guide_record_identifier: str | None,
        maximum_per_listing: int,
        as_of_completion_sequence: int,
    ) -> dict[str, tuple[ProjectionAnalysisDescriptor, ...]]: ...

    @staticmethod
    def _compose_listing_projection(
        listing_identifier: str,
        *,
        observations: tuple[ListingObservationCandidate, ...],
        search_cards: tuple[SearchCardCandidate, ...],
        search_statuses: tuple[StatusObservationCandidate, ...],
        analyses: tuple[ProjectionAnalysisDescriptor, ...],
        as_of_completion_sequence: int,
        product_guide_record_identifier: str | None,
        maximum_analyses: int,
        maximum_gallery_images: int,
        warnings: tuple[str, ...] = (),
    ) -> tuple[ComposedListingProjection, bool]: ...

    async def _with_travel_estimates(
        self,
        projections: Sequence[ComposedListingProjection],
        *,
        observations: dict[str, tuple[ListingObservationCandidate, ...]] | None = None,
        search_cards: dict[str, tuple[SearchCardCandidate, ...]] | None = None,
    ) -> tuple[ComposedListingProjection, ...]: ...
