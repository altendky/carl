"""Cancellation-safe admission for durable network activities."""

from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
from secrets import randbelow
from time import time_ns

import anyio

from carl.core.executions import LogicalNetworkAdmission
from carl.core.facebook_search_retry import FACEBOOK_SEARCH_NETWORK_ACTIVITY_KINDS
from carl.core.marketplace_images import MARKETPLACE_IMAGE_SCOPE
from carl.core.models import JsonValue
from carl.core.work import (
    NetworkActivityAdmission,
    NetworkActivityDefinition,
    NetworkActivityState,
    SchedulingScope,
    SchedulingScopeKind,
)
from carl.io.cleanup import report_cleanup_failure, shielded_cleanup
from carl.io.httpx import Acquisition, AcquisitionFailure
from carl.io.sqlite import Database

# SQLite permits 30 seconds of busy waiting and 35 seconds of transaction cleanup.
NETWORK_ACTIVITY_FINALIZATION_TIMEOUT_SECONDS = 40


class NetworkActivityFinalizationTimeout(Exception):
    """The scheduler's own deadline expired while recording a finished request."""


def network_activity_definition(
    *,
    identifier: str,
    kind: tuple[str, ...],
    operation_identifier: str,
    network_session_identifier: str,
    network_path: tuple[str, ...],
    ordinal: int = 1,
    attempt: int = 1,
) -> NetworkActivityDefinition:
    """Describe an attempt, including connection/session setup before HTTP exists."""

    return NetworkActivityDefinition(
        identifier=identifier,
        kind=kind,
        operation_identifier=operation_identifier,
        network_session_identifier=network_session_identifier,
        ordinal=ordinal,
        attempt=attempt,
        scopes=(
            SchedulingScope(kind=SchedulingScopeKind.OVERALL, identity=()),
            SchedulingScope(kind=SchedulingScopeKind.NETWORK_PATH, identity=network_path),
            SchedulingScope(kind=SchedulingScopeKind.NETWORK_ACTIVITY_KIND, identity=kind),
        ),
    )


def network_activity_scheduler(
    database: Database, new_identifier: Callable[[], str]
) -> "NetworkActivityScheduler":
    """Use the shared durable scheduler for collectors without source-specific policy."""

    return NetworkActivityScheduler(
        database=database,
        new_identifier=new_identifier,
        utc_now_ns=time_ns,
        sample_uniform_holdoff_ns=lambda minimum, maximum: (
            minimum + randbelow(maximum - minimum + 1)
        ),
        permit_duration_ns=600_000_000_000,
    )


def _failure_result(error: BaseException) -> dict[str, JsonValue]:
    result: dict[str, JsonValue] = {"kind": "exception", "type": type(error).__name__}
    # Acquisition diagnostics are structured; never retain exception messages,
    # URLs, headers, or provider credentials in the activity ledger.
    acquisition = error.result if isinstance(error, AcquisitionFailure) else None
    if acquisition is not None:
        for key in ("exception_type", "stopping_condition", "failure_phase"):
            value = acquisition.get(key)
            if isinstance(value, str):
                result[key] = value
    code = getattr(error, "code", None)
    if isinstance(code, str):
        result["code"] = code
    return result


async def acquire_for_network_activity(
    acquisition: Awaitable[Acquisition],
    admission: NetworkActivityAdmission | LogicalNetworkAdmission,
) -> Acquisition:
    """Link acquisition evidence, including failures without any HTTP response."""

    try:
        result = await acquisition
    except AcquisitionFailure as error:
        error.result.update(
            {
                "network_activity_identifier": admission.activity_identifier,
                "network_activity_admitted_at_utc_ns": admission.admitted_at_utc_ns,
            }
        )
        raise
    result.record.update(
        {
            "network_activity_identifier": admission.activity_identifier,
            "network_activity_admitted_at_utc_ns": admission.admitted_at_utc_ns,
        }
    )
    return result


@dataclass(slots=True)
class NetworkActivityPermit:
    admission: NetworkActivityAdmission
    dispatched: bool = False

    def mark_dispatched(self) -> None:
        if self.dispatched:
            raise RuntimeError("Network activity was already marked as dispatched")
        self.dispatched = True


@dataclass(frozen=True, slots=True)
class NetworkActivityScheduler:
    database: Database
    new_identifier: Callable[[], str]
    utc_now_ns: Callable[[], int]
    sample_uniform_holdoff_ns: Callable[[int, int], int]
    permit_duration_ns: int

    def __post_init__(self) -> None:
        if self.permit_duration_ns <= 0:
            raise ValueError("Network activity permit duration must be positive")

    async def _finish(
        self,
        *,
        definition: NetworkActivityDefinition,
        admission: NetworkActivityAdmission | None,
        state: NetworkActivityState,
        result: JsonValue,
    ) -> None:
        await self.database.finish_network_activity(
            network_activity_identifier=definition.identifier,
            admission_token=None if admission is None else admission.token,
            state=state,
            ended_at_utc_ns=self.utc_now_ns(),
            result=result,
            event_identifier=self.new_identifier(),
        )

    async def _finish_if_present(
        self,
        *,
        definition: NetworkActivityDefinition,
        state: NetworkActivityState,
        result: JsonValue,
    ) -> None:
        """Finish a pre-admission activity when its creation committed before failure."""

        # Cancellation or another failure may have rolled back creation. If the
        # transaction committed before the exception became visible, _finish()
        # instead records the terminal state.
        with suppress(KeyError):
            await self._finish(
                definition=definition,
                admission=None,
                state=state,
                result=result,
            )

    @asynccontextmanager
    async def admit(
        self,
        definition: NetworkActivityDefinition,
    ) -> AsyncGenerator[NetworkActivityPermit]:
        """Wait for durable admission and release concurrency during shielded cleanup."""

        admission: NetworkActivityAdmission | None = None
        permit: NetworkActivityPermit | None = None
        try:
            await self.database.create_network_activity(
                definition,
                created_at_utc_ns=self.utc_now_ns(),
                event_identifier=self.new_identifier(),
                sample_uniform_holdoff_ns=self.sample_uniform_holdoff_ns,
            )
            admission_token = self.new_identifier()
            while admission is None:
                now_utc_ns = self.utc_now_ns()
                result = await self.database.try_admit_network_activity(
                    network_activity_identifier=definition.identifier,
                    admission_token=admission_token,
                    permit_duration_ns=self.permit_duration_ns,
                    now_utc_ns=now_utc_ns,
                    event_identifier=self.new_identifier(),
                )
                admission = result.admission
                if admission is not None:
                    break
                if result.next_eligible_at_utc_ns is None:
                    raise RuntimeError("Blocked network activity has no eligibility time")
                delay_seconds = max(0, result.next_eligible_at_utc_ns - now_utc_ns) / 1_000_000_000
                if (
                    MARKETPLACE_IMAGE_SCOPE in definition.scopes
                    or definition.kind in FACEBOOK_SEARCH_NETWORK_ACTIVITY_KINDS
                ):
                    # A completed image releases its slot before the lease expiry;
                    # waiting downloads must notice it without sleeping ten minutes.
                    # Search route cooldowns can disappear when their source is
                    # cancelled; active sessions must notice that promptly too.
                    delay_seconds = min(delay_seconds, 1.0)
                await anyio.sleep(delay_seconds)
            permit = NetworkActivityPermit(admission=admission)
            try:
                yield permit
            except anyio.get_cancelled_exc_class() as error:
                async with shielded_cleanup("cancelled network activity", primary_error=error):
                    await self._finish(
                        definition=definition,
                        admission=admission,
                        state=NetworkActivityState.CANCELLED,
                        result={"kind": "cancelled", "possibly_dispatched": True},
                    )
                raise
            except BaseException as error:
                async with shielded_cleanup("failed network activity", primary_error=error):
                    await self._finish(
                        definition=definition,
                        admission=admission,
                        state=NetworkActivityState.FAILED,
                        result=_failure_result(error),
                    )
                raise
            else:
                try:
                    with anyio.move_on_after(
                        NETWORK_ACTIVITY_FINALIZATION_TIMEOUT_SECONDS, shield=True
                    ) as deadline:
                        await self._finish(
                            definition=definition,
                            admission=admission,
                            state=(
                                NetworkActivityState.COMPLETED
                                if permit.dispatched
                                else NetworkActivityState.SKIPPED
                            ),
                            result={
                                "kind": (
                                    "request_attempt_completed"
                                    if permit.dispatched
                                    else "not_dispatched"
                                )
                            },
                        )
                    if deadline.cancelled_caught:
                        raise NetworkActivityFinalizationTimeout(
                            "Network activity completion exceeded its deadline"
                        )
                except Exception as error:
                    report_cleanup_failure(None, error, "network activity completion")
                    raise
        except anyio.get_cancelled_exc_class() as error:
            if admission is None:
                async with shielded_cleanup("cancelled network admission", primary_error=error):
                    await self._finish_if_present(
                        definition=definition,
                        state=NetworkActivityState.CANCELLED,
                        result={"kind": "cancelled", "possibly_dispatched": False},
                    )
            raise
        except BaseException as error:
            if admission is None:
                async with shielded_cleanup("failed network admission", primary_error=error):
                    await self._finish_if_present(
                        definition=definition,
                        state=NetworkActivityState.FAILED,
                        result={"kind": "admission_failure", "type": type(error).__name__},
                    )
            raise
