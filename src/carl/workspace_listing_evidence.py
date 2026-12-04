"""Bounded evidence hydration for the workspace browsing index."""

# The browse adapter shares existing scalar policies without full-detail lookups.
# pyright: reportPrivateUsage=false

from __future__ import annotations

from carl.core.composed_projection import (
    ComposedListingProjection,
    GetComposedListingRequest,
    StatusObservationCandidate,
)
from carl.core.listing_identity import is_listing_identifier
from carl.marketplace_projection import _ebay_bulk_evidence, _ebay_projection
from carl.workspace_listing_protocol import WorkspaceListingApplication


async def workspace_listing_projections(
    application: WorkspaceListingApplication,
    listing_identifiers: tuple[str, ...],
    *,
    runs: tuple[str, ...],
    as_of_completion_sequence: int,
    maximum_object_rowid: int,
    product_guide_record_identifier: str | None,
    include_analysis: bool = False,
    include_travel: bool = False,
) -> tuple[ComposedListingProjection, ...]:
    """Load at most twenty browsing candidates without gallery or lineage work.

    Scalar and status composition uses the same bounded evidence history as exact
    reads. Analyses are read only for an explicit presence filter. The resulting
    revision is not a full-detail revision and must not be exposed as one by the
    index; callers retrieve an exact listing before relying on its review hash.
    """
    if (
        len(listing_identifiers) > 20
        or len(set(listing_identifiers)) != len(listing_identifiers)
        or any(not is_listing_identifier(identifier) for identifier in listing_identifiers)
    ):
        raise ValueError("Workspace browsing evidence requires at most twenty unique listing IDs")
    if not listing_identifiers:
        return ()
    database = application.database
    facebook = tuple(identifier for identifier in listing_identifiers if identifier.isdecimal())
    ebay = tuple(
        identifier.removeprefix("ebay:")
        for identifier in listing_identifiers
        if identifier.startswith("ebay:")
    )
    observations = await database.facebook_projection_item_observations(
        facebook,
        as_of_completion_sequence=as_of_completion_sequence,
        maximum_per_listing=101,
        maximum_object_rowid=maximum_object_rowid,
    )
    cards = await database.facebook_projection_search_cards(
        facebook,
        as_of_completion_sequence=as_of_completion_sequence,
        maximum_per_listing=101,
        maximum_object_rowid=maximum_object_rowid,
    )
    statuses = await database.facebook_projection_search_occurrences(
        facebook,
        as_of_completion_sequence=as_of_completion_sequence,
        maximum_object_rowid=maximum_object_rowid,
    )
    frozen_observations, truncated_observations = application._bounded_observations_by_listing(
        observations, maximum_per_listing=100
    )
    frozen_cards, truncated_cards = application._bounded_search_cards_by_listing(
        cards, maximum_per_listing=100
    )
    analyses = (
        await application._projection_analyses_by_listing(
            facebook,
            product_guide_record_identifier=product_guide_record_identifier,
            maximum_per_listing=21,
            as_of_completion_sequence=as_of_completion_sequence,
        )
        if include_analysis and facebook
        else {}
    )
    statuses_by_listing: dict[str, list[StatusObservationCandidate]] = {}
    for status in statuses:
        statuses_by_listing.setdefault(status.listing_identifier, []).append(status)
    projections: dict[str, ComposedListingProjection] = {}
    for identifier in facebook:
        projection, _ = application._compose_listing_projection(
            identifier,
            observations=frozen_observations.get(identifier, ()),
            search_cards=frozen_cards.get(identifier, ()),
            search_statuses=tuple(statuses_by_listing.get(identifier, ())),
            analyses=analyses.get(identifier, ()),
            as_of_completion_sequence=as_of_completion_sequence,
            product_guide_record_identifier=product_guide_record_identifier,
            maximum_analyses=0,
            maximum_gallery_images=0,
            warnings=tuple(
                warning
                for present, warning in (
                    (identifier in truncated_observations, "item_observation_history_truncated"),
                    (identifier in truncated_cards, "search_card_history_truncated"),
                )
                if present
            ),
        )
        projections[identifier] = projection
    if ebay:
        evidence = await _ebay_bulk_evidence(
            database,
            ebay,
            runs,
            boundary=maximum_object_rowid,
            as_of=as_of_completion_sequence,
            summary_only=True,
            include_analysis=include_analysis,
        )
        for item in ebay:
            identifier = "ebay:" + item
            projections[identifier] = await _ebay_projection(
                database,
                GetComposedListingRequest(
                    listing_identifier=identifier,
                    product_guide_record_identifier=product_guide_record_identifier,
                    maximum_analyses=0,
                    maximum_gallery_images=0,
                    include_travel=False,
                ),
                runs,
                boundary=maximum_object_rowid,
                as_of=as_of_completion_sequence,
                prefetched=evidence[item],
                summary_only=True,
            )
    ordered = tuple(projections[identifier] for identifier in listing_identifiers)
    if include_travel:
        return await application._with_travel_estimates(
            ordered, observations=frozen_observations, search_cards=frozen_cards
        )
    return ordered
