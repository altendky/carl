"""Bounded browsing values and literal text matching for workspace listing indexes."""

from __future__ import annotations

import json
import math
from itertools import islice
from typing import Literal

from pydantic import Field, model_validator

from carl.core.composed_projection import ComposedListingProjection, ListingStatus
from carl.core.listing_identity import LISTING_IDENTIFIER_PATTERN
from carl.core.models import JsonValue, StrictModel

_SCALAR_BYTES = 512
_MAXIMUM_NODES = 64


def _json_bytes(value: JsonValue) -> int:
    return len(json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode())


def bounded_workspace_listing_scalar(
    value: JsonValue, *, byte_limit: int = _SCALAR_BYTES
) -> tuple[JsonValue, bool]:
    """Keep valid, bounded JSON without serializing an unbounded nested value."""
    if byte_limit < 16:
        raise ValueError("Workspace scalar byte bound must be at least sixteen")
    nodes = 0

    def visit(item: JsonValue, budget: int, depth: int) -> tuple[JsonValue, bool]:
        nonlocal nodes
        nodes += 1
        if nodes > _MAXIMUM_NODES or depth > 3 or budget < 4:
            return None, True
        if item is None or isinstance(item, bool):
            return item, False
        if isinstance(item, (int, float)):
            if isinstance(item, int) and item.bit_length() > budget * 4:
                return None, True
            if isinstance(item, float) and not math.isfinite(item):
                return None, True
            return (item, False) if _json_bytes(item) <= budget else (None, True)
        if isinstance(item, str):
            if len(item) <= budget and _json_bytes(item) <= budget:
                return item, False
            low, high = 0, min(len(item), budget)
            while low < high:
                middle = (low + high + 1) // 2
                if _json_bytes(item[:middle] + "…") <= budget:
                    low = middle
                else:
                    high = middle - 1
            return item[:low] + "…", True
        if isinstance(item, dict):
            result: dict[str, JsonValue] = {}
            truncated = len(item) > 16
            for key, child in islice(item.items(), 16):
                if not isinstance(key, str) or len(key) > budget or nodes >= _MAXIMUM_NODES:
                    truncated = True
                    continue
                remaining = budget - _json_bytes(result) - _json_bytes(key) - 3
                if remaining < 4:
                    truncated = True
                    break
                bounded, changed = visit(child, remaining, depth + 1)
                candidate = {**result, key: bounded}
                if _json_bytes(candidate) > budget:
                    truncated = True
                    break
                result = candidate
                truncated |= changed
            return result, truncated
        if isinstance(item, (list, tuple)):
            result_list: list[JsonValue] = []
            truncated = len(item) > 16
            for child in islice(item, 16):
                remaining = budget - _json_bytes(result_list) - 1
                if remaining < 4 or nodes >= _MAXIMUM_NODES:
                    truncated = True
                    break
                bounded, changed = visit(child, remaining, depth + 1)
                candidate_list = [*result_list, bounded]
                if _json_bytes(candidate_list) > budget:
                    truncated = True
                    break
                result_list = candidate_list
                truncated |= changed
            return result_list, truncated
        return None, True

    return visit(value, byte_limit, 0)


def _search_text(value: JsonValue) -> str:
    # Match displayed scalar values rather than JSON property names or unrelated
    # evidence. The same bounded shape keeps unusual legacy envelopes finite.
    bounded, _ = bounded_workspace_listing_scalar(value, byte_limit=8_192)
    pending = [bounded]
    strings: list[str] = []
    while pending:
        item = pending.pop()
        if isinstance(item, str):
            strings.append(" ".join(item.split()).casefold())
        elif isinstance(item, dict):
            pending.extend(item.values())
        elif isinstance(item, list):
            pending.extend(item)
    return " ".join(strings)


def workspace_listing_matches_text(
    *,
    title: JsonValue,
    location: JsonValue,
    condition: JsonValue = None,
    text_query: str | None = None,
    location_query: str | None = None,
) -> bool:
    """Match literal case-insensitive substrings, with both supplied filters required."""
    if location_query is not None:
        needle = " ".join(location_query.split()).casefold()
        if needle not in _search_text(location):
            return False
    if text_query is not None:
        needle = " ".join(text_query.split()).casefold()
        if not any(needle in _search_text(value) for value in (title, location, condition)):
            return False
    return True


class WorkspaceListingRouteSummary(StrictModel):
    status: Literal["ready", "unavailable"]
    distance_meters: float | None = Field(default=None, exclude_if=lambda value: value is None)
    duration_seconds: float | None = Field(default=None, exclude_if=lambda value: value is None)
    unavailable_reason: str | None = Field(default=None, exclude_if=lambda value: value is None)


class WorkspaceListingIndexSummary(StrictModel):
    """Response-only browsing fields; exact listing reads retain full evidence."""

    listing_identifier: str = Field(pattern=LISTING_IDENTIFIER_PATTERN)
    canonical_source_url: str = Field(min_length=1)
    status: ListingStatus
    title: JsonValue = Field(default=None, exclude_if=lambda value: value is None)
    price: JsonValue = Field(default=None, exclude_if=lambda value: value is None)
    location: JsonValue = Field(default=None, exclude_if=lambda value: value is None)
    condition: JsonValue = Field(default=None, exclude_if=lambda value: value is None)
    shipping: JsonValue = Field(default=None, exclude_if=lambda value: value is None)
    last_sale: JsonValue = Field(default=None, exclude_if=lambda value: value is None)
    preview_image_url: str | None = Field(default=None, exclude_if=lambda value: value is None)
    description_available: bool | None = Field(default=None, exclude_if=lambda value: value is None)
    seller_available: bool | None = Field(default=None, exclude_if=lambda value: value is None)
    referenced_image_count: int | None = Field(
        default=None, ge=0, exclude_if=lambda value: value is None
    )
    saved_image_count: int | None = Field(
        default=None, ge=0, exclude_if=lambda value: value is None
    )
    analysis_available: bool | None = Field(default=None, exclude_if=lambda value: value is None)
    projection_revision_sha256: str | None = Field(
        default=None,
        pattern=r"^[0-9a-f]{64}$",
        exclude_if=lambda value: value is None,
        description="Present when a full projection revision was composed; obtain exact evidence with get_workspace_listing before recording a review.",
    )
    warnings: tuple[str, ...] = Field(default=(), max_length=20, exclude_if=lambda value: not value)
    route_estimate: WorkspaceListingRouteSummary | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    truncated_fields: tuple[str, ...] = Field(default=(), exclude_if=lambda value: not value)

    @model_validator(mode="before")
    @classmethod
    def bound_browsing_values(cls, value: object) -> object:
        if not isinstance(value, dict):
            return value
        result = dict(value)
        truncated = list(result.get("truncated_fields", ()))
        for name in ("title", "price", "location", "condition", "shipping", "last_sale"):
            if name in result:
                result[name], changed = bounded_workspace_listing_scalar(result[name])
                if changed and name not in truncated:
                    truncated.append(name)
        preview = result.get("preview_image_url")
        if isinstance(preview, str) and (len(preview) > 2_048 or len(preview.encode()) > 2_048):
            result["preview_image_url"] = None
            truncated.append("preview_image_url")
        warnings = result.get("warnings", ())
        if isinstance(warnings, (list, tuple)):
            result["warnings"] = tuple(
                item[:120] if isinstance(item, str) else item for item in warnings[:3]
            )
            if len(warnings) > 3 or any(
                isinstance(item, str) and len(item) > 120 for item in warnings[:3]
            ):
                truncated.append("warnings")
        result["truncated_fields"] = tuple(truncated)
        return result


def workspace_listing_index_summary(
    projection: ComposedListingProjection, *, include_preview_images: bool = False
) -> WorkspaceListingIndexSummary:
    def scalar(name: str) -> JsonValue:
        field = getattr(projection, name)
        return None if field is None else field.value

    estimate = projection.route_estimate
    route = (
        None
        if estimate is None
        else WorkspaceListingRouteSummary(
            status=estimate.status,
            distance_meters=estimate.distance_meters,
            duration_seconds=estimate.duration_seconds,
            unavailable_reason=estimate.unavailable_reason,
        )
    )
    return WorkspaceListingIndexSummary(
        listing_identifier=projection.listing_identifier,
        canonical_source_url=projection.canonical_source_url,
        status=projection.status.value,
        title=scalar("title"),
        price=scalar("price"),
        location=scalar("location"),
        condition=scalar("condition"),
        shipping=scalar("shipping"),
        last_sale=scalar("last_sale"),
        preview_image_url=(
            projection.preview_image.descriptor.original_url
            if include_preview_images and projection.preview_image is not None
            else None
        ),
        description_available=projection.description is not None,
        seller_available=projection.seller is not None,
        referenced_image_count=None
        if projection.gallery is None
        else projection.gallery.referenced_image_count,
        saved_image_count=None
        if projection.gallery is None
        else projection.gallery.saved_image_count,
        analysis_available=bool(projection.analyses) or projection.analyses_truncated,
        projection_revision_sha256=projection.projection_revision.aggregate_sha256,
        warnings=projection.warnings,
        route_estimate=route,
    )
