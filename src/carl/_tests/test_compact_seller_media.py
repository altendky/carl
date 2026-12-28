"""Seller image variants do not inflate compact listing responses or identities."""

from carl._tests.test_compact_review import _prior, _projection
from carl.core.compact_review import compact_workspace_listing
from carl.core.composed_projection import ScalarFieldChange, ScalarFieldName
from carl.core.models import JsonValue
from carl.core.review_workspace import ReviewState, WorkspaceListingReview


def test_compact_seller_recursively_drops_picture_payloads_and_preserves_full_evidence() -> None:
    seller: JsonValue = {
        "id": "seller",
        "name": "Seller",
        "profile_url": "https://example.test/seller",
        "feedback_score": 42,
        "profile_picture": {"uri": "https://image.test/" + "x" * 10_000},
        "profile": {
            "name": "Seller",
            "profilePictureLarge": {"uri": "https://image.test/large"},
            "ratings": [
                {
                    "score": 5,
                    "reviewer": {"name": "Buyer", "avatar_uri": "https://image.test/buyer"},
                }
            ],
        },
        "thumbnail_url": "https://image.test/thumb",
    }
    listing = WorkspaceListingReview.model_validate(
        _projection("123", seller).model_dump(mode="python")
    )
    before = listing.model_dump_json()
    compact = compact_workspace_listing(listing)
    assert next(iter(compact.sellers.values())) == {
        "id": "seller",
        "name": "Seller",
        "profile_url": "https://example.test/seller",
        "feedback_score": 42,
        "profile": {"name": "Seller", "ratings": [{"score": 5, "reviewer": {"name": "Buyer"}}]},
    }
    assert "image.test" not in compact.model_dump_json()
    assert len(compact.model_dump_json()) < len(before) // 3
    assert listing.model_dump_json() == before


def test_picture_only_seller_changes_share_one_compact_reference() -> None:
    previous: JsonValue = {"id": "seller", "name": "Seller", "profile_picture": {"uri": "old"}}
    current: JsonValue = {"id": "seller", "name": "Seller", "profile_picture": {"uri": "new"}}
    projection = _projection("123", current)
    listing = WorkspaceListingReview.model_validate(
        {
            **projection.model_dump(mode="python"),
            "review_state": ReviewState.STALE,
            "prior_review": _prior(projection, previous),
            "scalar_field_changes": (
                ScalarFieldChange(
                    field=ScalarFieldName.SELLER, previous_value=previous, current_value=current
                ),
            ),
            "scalar_comparison_available": True,
        }
    )
    compact = compact_workspace_listing(listing)
    assert len(compact.sellers) == 1
    assert (
        compact.listing.scalar_field_changes[0].previous_value
        == compact.listing.scalar_field_changes[0].current_value
    )
    assert compact.listing.scalar_comparison_available
    assert listing.seller is not None and listing.seller.value == current
