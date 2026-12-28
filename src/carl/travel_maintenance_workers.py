"""Worker-only verification and activation of exact installed travel datasets."""

from carl.core.components import Component, ComponentId
from carl.core.travel_data import TravelDataFailure
from carl.core.travel_maintenance import (
    TRAVEL_MAINTENANCE_WORK_KIND,
    TravelMaintenanceIntent,
    TravelMaintenanceService,
    selected_datasets,
)
from carl.core.work import WorkCapability
from carl.core.worker import (
    AttemptContext,
    CompletedWork,
    RetryWork,
    TerminalFailureWork,
    WorkOutcome,
)
from carl.io.worker import TypedWorkHandler, WorkHandlerRegistry


async def _maintain(
    intent: TravelMaintenanceIntent, _context: AttemptContext, service: TravelMaintenanceService
) -> WorkOutcome:
    try:
        if intent.action == "activate":
            assert intent.provider is not None and intent.dataset_identifier is not None
            status = await service.activate(intent.provider, intent.dataset_identifier)
        else:
            before = await service.status()
            if selected_datasets(before) != intent.selection:
                raise TravelDataFailure(
                    "selection_changed", "Selected datasets changed; request verification again."
                )
            status = await service.status(verify=True)
            after = await service.status()
            if (
                selected_datasets(status) != intent.selection
                or selected_datasets(after) != intent.selection
            ):
                raise TravelDataFailure(
                    "selection_changed",
                    "Selected datasets changed during verification; request it again.",
                )
    except TravelDataFailure as error:
        if error.reason == "travel_data_busy":
            return RetryWork(
                delay_ns=1_000_000_000,
                reason={"kind": error.reason, "message": error.message},
                result={"state": "waiting_for_dataset_maintenance"},
            )
        return TerminalFailureWork(
            error={"kind": error.reason, "message": error.message}, result={"state": "failed"}
        )
    return CompletedWork(result=status.model_dump(mode="json"))


def build_travel_maintenance_worker_registry(
    service: TravelMaintenanceService,
) -> WorkHandlerRegistry:
    return WorkHandlerRegistry(
        handlers=(
            TypedWorkHandler(
                capability=WorkCapability(
                    kind=TRAVEL_MAINTENANCE_WORK_KIND, payload_schema_version=1
                ),
                component=Component(ComponentId(TRAVEL_MAINTENANCE_WORK_KIND), 1, _maintain),
                payload_type=TravelMaintenanceIntent,
                handler=lambda intent, context: _maintain(intent, context, service),
            ),
        )
    )
