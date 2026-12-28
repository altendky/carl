"""Single-listing compact views retain requested photos without provenance repetition."""

# pyright: reportPrivateUsage=false

import pytest

from carl._tests.test_compact_review import _acquisition, _projection
from carl.core.compact_review import compact_review_acquisition, compact_workspace_listing
from carl.core.composed_projection import (
    ComposedGallery,
    ComposedGalleryImage,
    ProjectionGalleryImageDescriptor,
    truncate_composed_gallery,
)
from carl.core.review_workspace import ReviewBatchItem, ReviewState, WorkspaceListingReview


@pytest.mark.parametrize("maximum_images", (0, 1, 2))
def test_compact_single_listing_keeps_requested_gallery_but_batch_omits_it(
    maximum_images: int,
) -> None:
    projection = _projection("123", {"name": "Seller", "profile_picture_url": "X" * 10_000})
    assert projection.title is not None
    gallery = ComposedGallery(
        referenced_image_count=2,
        saved_image_count=2,
        all_referenced_images_saved=True,
        images=tuple(
            ComposedGalleryImage(
                descriptor=ProjectionGalleryImageDescriptor(
                    gallery_order=index,
                    gallery_reference_record_identifier=f"reference-{index}",
                    original_url=f"https://example.org/photo-{index}.jpg",
                    photo_identifier=f"photo-{index}",
                    image_result_record_identifier=f"result-{index}",
                    image_artifact_identifier=f"artifact-{index}",
                    download_state="saved",
                    sha256="a" * 64,
                    media_type="image/jpeg",
                    width=640,
                    height=480,
                ),
                evidence=projection.title.evidence,
            )
            for index in range(2)
        ),
        images_truncated=False,
        reference_set_truncated=False,
        reference_set_evidence=projection.title.evidence,
    )
    projection = projection.model_copy(
        update={"gallery": truncate_composed_gallery(gallery, maximum_images=maximum_images)}
    )
    listing = WorkspaceListingReview.model_validate(
        {
            **projection.model_dump(mode="python"),
            "review_state": ReviewState.UNREVIEWED,
            "prior_review": None,
            "changed_components": (),
        }
    )
    before = listing.model_dump_json()
    compact = compact_workspace_listing(listing)
    assert compact.listing.projection.gallery is not None
    compact_gallery = compact.listing.projection.gallery
    assert len(compact_gallery.images) == maximum_images
    assert compact_gallery.images_truncated == (maximum_images < 2)
    assert compact_gallery.referenced_image_count == compact_gallery.saved_image_count == 2
    for index, image in enumerate(compact_gallery.images):
        assert image.original_url == f"https://example.org/photo-{index}.jpg"
        assert image.image_artifact_identifier == f"artifact-{index}"
        assert image.image_result_record_identifier == f"result-{index}"
        assert image.width == 640
    assert "reference_set_evidence" not in compact.model_dump_json()
    assert "profile_picture_url" not in compact.model_dump_json()
    assert listing.model_dump_json() == before
    batch = compact_review_acquisition(
        _acquisition(
            (
                ReviewBatchItem(
                    projection=projection,
                    review_state=ReviewState.UNREVIEWED,
                    prior_review=None,
                    changed_components=(),
                ),
            )
        )
    )
    assert "gallery" not in batch.batch.items[0].projection.model_dump()
