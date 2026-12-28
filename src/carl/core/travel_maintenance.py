"""Queued maintenance of installed datasets without requesting a rebuild."""

from typing import Literal, Protocol

from pydantic import Field, model_validator

from carl.core.models import StrictModel
from carl.core.travel_data import TravelDataProvider, TravelDataStatus
from carl.core.work import SchedulingScope, SchedulingScopeKind, WorkDefinition

TRAVEL_MAINTENANCE_WORK_KIND = ("carl", "travel", "maintain_data")


def selected_datasets(
    status: TravelDataStatus,
) -> tuple[tuple[TravelDataProvider, str | None], ...]:
    return tuple(sorted((item.provider, item.dataset_identifier) for item in status.providers))


class TravelMaintenanceIntent(StrictModel):
    action: Literal["verify", "activate"]
    provider: TravelDataProvider | None = None
    dataset_identifier: str | None = Field(default=None, min_length=1, max_length=200)
    selection: tuple[tuple[TravelDataProvider, str | None], ...] = ()

    @model_validator(mode="after")
    def validate_intent(self) -> "TravelMaintenanceIntent":
        if self.action == "activate":
            if self.provider is None or self.dataset_identifier is None or self.selection:
                raise ValueError("Activation requires one exact installed dataset")
        elif self.provider is not None or self.dataset_identifier is not None:
            raise ValueError("Verification captures the current selected datasets")
        if len({item[0] for item in self.selection}) != len(self.selection):
            raise ValueError("Selected providers must be unique")
        return self


def travel_maintenance_work(identifier: str, intent: TravelMaintenanceIntent) -> WorkDefinition:
    # Active duplicate requests share work. A later explicit request can verify
    # again after completion instead of trusting an old verification forever.
    return WorkDefinition(
        identifier=identifier,
        kind=TRAVEL_MAINTENANCE_WORK_KIND,
        payload_schema_version=1,
        payload=intent.model_dump(mode="json"),
        deduplication_identity=(
            intent.action,
            intent.provider or "selected",
            intent.dataset_identifier or "selected",
            *(f"{provider}:{dataset or ''}" for provider, dataset in sorted(intent.selection)),
        ),
        not_before_utc_ns=0,
        scopes=(
            SchedulingScope(kind=SchedulingScopeKind.OVERALL, identity=()),
            SchedulingScope(
                kind=SchedulingScopeKind.WORK_KIND, identity=TRAVEL_MAINTENANCE_WORK_KIND
            ),
        ),
    )


class TravelMaintenanceService(Protocol):
    async def status(self, *, verify: bool = False) -> TravelDataStatus: ...

    async def activate(
        self, provider: TravelDataProvider, dataset_identifier: str
    ) -> TravelDataStatus: ...
