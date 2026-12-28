"""Current workspace price intent filters views without changing retained evidence."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from decimal import Decimal, InvalidOperation
from typing import Protocol

from pydantic import Field

from carl.core.facebook_work import SearchPriceRange
from carl.core.marketplace_search import (
    FacebookSearchTargetSpecification,
    Marketplace,
    SearchTargetSpecification,
)
from carl.core.models import JsonValue, StrictModel


class WorkspacePriceTrack(Protocol):
    track_identifier: str
    current_search_run_record_identifier: str | None
    search_specification_version: int
    marketplace: Marketplace | None
    search_specification: SearchTargetSpecification | None
    enabled: bool


class WorkspacePriceRule(StrictModel):
    track_identifier: str = Field(min_length=1)
    search_run_record_identifier: str = Field(min_length=1)
    specification_version: int = Field(ge=1)
    marketplace: Marketplace | None
    price: SearchPriceRange | None = None


class WorkspacePriceScope(StrictModel):
    tracks: tuple[WorkspacePriceRule, ...] = Field(min_length=1, max_length=100)


def workspace_price_scope(tracks: Sequence[WorkspacePriceTrack]) -> WorkspacePriceScope | None:
    rules = tuple(
        WorkspacePriceRule(
            track_identifier=track.track_identifier,
            search_run_record_identifier=track.current_search_run_record_identifier,
            specification_version=track.search_specification_version,
            marketplace=track.marketplace,
            price=(
                track.search_specification.search.request.price
                if isinstance(track.search_specification, FacebookSearchTargetSpecification)
                else None
            ),
        )
        for track in sorted(tracks, key=lambda item: item.track_identifier)
        if track.enabled and track.current_search_run_record_identifier is not None
    )
    return (
        WorkspacePriceScope(tracks=rules)
        if any(
            rule.marketplace is Marketplace.FACEBOOK and rule.price is not None for rule in rules
        )
        else None
    )


def workspace_price_eligibility(
    price: JsonValue,
    *,
    marketplace: Marketplace,
    membership_runs: Sequence[str],
    scope: WorkspacePriceScope | None,
    lineages: Mapping[str, Sequence[str]],
) -> tuple[bool, tuple[str, ...]]:
    """OR only the current active tracks that actually contain the listing.

    Unknown prices or membership evidence remain reviewable with a warning.
    Missing currency can use the currency shared by its actual track scopes;
    conflicting explicit currencies remain conservative.
    """

    if scope is None or marketplace is not Marketplace.FACEBOOK:
        return True, ()
    memberships = set(membership_runs)
    rules = tuple(
        rule
        for rule in scope.tracks
        if rule.marketplace is marketplace
        and memberships.intersection(lineages.get(rule.track_identifier, ()))
    )
    if not rules:
        return True, ("workspace_price_scope_membership_unknown",)
    if any(rule.price is None for rule in rules):
        return True, ()
    raw_amount = price.get("amount_decimal") if isinstance(price, dict) else None
    if isinstance(raw_amount, bool) or not isinstance(raw_amount, (str, int, float)):
        return True, ("workspace_price_scope_price_unknown",)
    try:
        amount = Decimal(str(raw_amount))
    except InvalidOperation:
        return True, ("workspace_price_scope_price_unknown",)
    if not amount.is_finite() or amount < 0:
        return True, ("workspace_price_scope_price_unknown",)
    comparable = tuple(rule.price for rule in rules if rule.price is not None)
    currency = price.get("currency") if isinstance(price, dict) else None
    warnings: tuple[str, ...] = ()
    if not isinstance(currency, str) or not currency.strip():
        currencies = {bound.currency for bound in comparable}
        if len(currencies) != 1:
            return True, ("workspace_price_scope_currency_unknown",)
        currency = next(iter(currencies))
        warnings = ("workspace_price_scope_currency_inferred",)
    currency = currency.strip().upper()
    if any(bound.currency != currency for bound in comparable):
        return True, ("workspace_price_scope_currency_not_comparable",)
    return any(
        (bound.minimum is None or amount >= bound.minimum)
        and (bound.maximum is None or amount <= bound.maximum)
        for bound in comparable
    ), warnings
