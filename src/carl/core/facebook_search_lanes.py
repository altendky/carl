"""Internal session-affine lanes for one durable price-partition search."""

import hashlib

from pydantic import Field, model_validator

from carl.core.facebook_search import SearchPricePartition
from carl.core.facebook_work import CollectSearchPayload
from carl.core.models import StrictModel

COLLECT_SEARCH_LANE_WORK_KIND = ("carl", "facebook", "work", "collect_search_lane")


class _LaneAddress(StrictModel):
    parent_work_identifier: str = Field(min_length=1)
    parent_generation: str = Field(min_length=1)
    lane_index: int = Field(ge=0, lt=4)
    lane_count: int = Field(ge=1, le=4)

    @model_validator(mode="after")
    def validate_address(self) -> "_LaneAddress":
        if self.lane_index >= self.lane_count:
            raise ValueError("Search lane index must fit its lane count")
        return self

    def original_ordinal(self, processed: int) -> int:
        return self.lane_index + processed * self.lane_count + 1


class LaneSearchIdentity(_LaneAddress):
    plan_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")


class LaneSearchPayload(_LaneAddress):
    search: CollectSearchPayload
    parent_partitions: tuple[SearchPricePartition, ...] = Field(min_length=1, max_length=10_000)

    @model_validator(mode="after")
    def validate_plan(self) -> "LaneSearchPayload":
        if self.lane_index >= self.lane_count or self.lane_index >= len(self.parent_partitions):
            raise ValueError("Search lane must own at least one partition")
        if tuple(p.ordinal for p in self.parent_partitions) != tuple(
            range(1, len(self.parent_partitions) + 1)
        ):
            raise ValueError("Parent search partitions must have contiguous ordinals")
        return self

    def local_partitions(self) -> tuple[SearchPricePartition, ...]:
        return tuple(
            partition.model_copy(update={"ordinal": index})
            for index, partition in enumerate(
                self.parent_partitions[self.lane_index :: self.lane_count], start=1
            )
        )

    def identity(self) -> LaneSearchIdentity:
        return LaneSearchIdentity(
            parent_work_identifier=self.parent_work_identifier,
            parent_generation=self.parent_generation,
            lane_index=self.lane_index,
            lane_count=self.lane_count,
            plan_sha256=hashlib.sha256(self.model_dump_json().encode()).hexdigest(),
        )
