"""Lane identity stays small even when the immutable parent plan is large."""

# Inspect the internal admission descriptor rather than starting physical work.
# pyright: reportPrivateUsage=false

from decimal import Decimal

from carl._tests.test_facebook_work import _payload
from carl.core.facebook_search import (
    OverlappingPricePartitionSearchTraversalStrategy,
    plan_overlapping_price_partitions,
)
from carl.core.facebook_search_lanes import COLLECT_SEARCH_LANE_WORK_KIND, LaneSearchPayload
from carl.core.work import SchedulingScope, SchedulingScopeKind, WorkDefinition
from carl.facebook_session_stages import _initial


def _lane() -> LaneSearchPayload:
    return LaneSearchPayload(
        search=_payload(),
        parent_work_identifier="parent",
        parent_generation="generation",
        lane_index=0,
        lane_count=4,
        parent_partitions=plan_overlapping_price_partitions(
            currency="USD",
            minimum=None,
            maximum=Decimal("2000"),
            strategy=OverlappingPricePartitionSearchTraversalStrategy(width=Decimal("1")),
        ),
    )


def test_large_lane_plan_does_not_enter_the_bounded_stage_payload() -> None:
    lane = _lane()
    assert len(lane.model_dump_json()) > 65_536
    definition = WorkDefinition(
        identifier="lane",
        kind=COLLECT_SEARCH_LANE_WORK_KIND,
        payload_schema_version=1,
        payload=lane.model_dump(mode="json"),
        deduplication_identity=("lane",),
        not_before_utc_ns=0,
        scopes=(
            SchedulingScope(kind=SchedulingScopeKind.OVERALL, identity=()),
            SchedulingScope(
                kind=SchedulingScopeKind.WORK_KIND, identity=COLLECT_SEARCH_LANE_WORK_KIND
            ),
        ),
    )
    stage = _initial(definition, "stage", "operation")
    assert stage.payload == {"work_item_identifier": "lane"}
    assert stage.resident_session_identifier == "lane"


def test_compact_identity_fences_the_entire_immutable_plan_and_intent() -> None:
    lane = _lane()
    identity = lane.identity()
    assert len(identity.model_dump_json()) < 300
    assert "parent_partitions" not in identity.model_dump()
    assert "search" not in identity.model_dump()
    assert identity.original_ordinal(3) == 13
    assert lane.model_copy(update={"parent_generation": "different"}).identity() != identity
    assert (
        lane.model_copy(
            update={"search": lane.search.model_copy(update={"retry_attempt_offset": 1})}
        )
        .identity()
        .plan_sha256
        != identity.plan_sha256
    )
