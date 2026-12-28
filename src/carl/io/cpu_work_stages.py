"""Run explicit local maintenance handlers in one admitted CPU phase."""

from carl.core.models import StrictModel
from carl.core.resources import ResourceRequest
from carl.core.stages import StageAttemptContext, StageDefinition
from carl.core.work import WorkDefinition
from carl.core.worker import WorkOutcome
from carl.io.sqlite import Database
from carl.io.stage_workers import StageHandlerRegistry, TypedStageHandler, WorkStageAdapter
from carl.io.worker import WorkHandlerRegistry

_KIND = ("carl", "maintenance", "cpu")
_CPU = (ResourceRequest(name="cpu"),)


class _Reference(StrictModel):
    work_kind: tuple[str, ...]
    payload_schema_version: int


def build_cpu_work_stage_registry(
    database: Database, registry: WorkHandlerRegistry
) -> StageHandlerRegistry:
    handlers = {
        (handler.capability.kind, handler.capability.payload_schema_version): handler
        for handler in registry.handlers
    }

    def initial(work: WorkDefinition, identifier: str, operation: str) -> StageDefinition:
        return StageDefinition(
            identifier=identifier,
            work_item_identifier=work.identifier,
            operation_identifier=operation,
            kind=_KIND,
            resources=_CPU,
            payload=_Reference(
                work_kind=work.kind, payload_schema_version=work.payload_schema_version
            ).model_dump(mode="json"),
        )

    async def run(reference: _Reference, context: StageAttemptContext) -> WorkOutcome:
        work = await database.work_definition(context.work_item_identifier)
        if (work.kind, work.payload_schema_version) != (
            reference.work_kind,
            reference.payload_schema_version,
        ):
            raise ValueError("Maintenance phase differs from its retained request")
        return await handlers[(work.kind, work.payload_schema_version)].execute(
            work.payload, context
        )

    return StageHandlerRegistry(
        adapters=tuple(
            WorkStageAdapter(handler.capability, handler.component, initial, _CPU)
            for handler in registry.handlers
        ),
        handlers=(TypedStageHandler(_KIND, 1, _Reference, run),),
    )
