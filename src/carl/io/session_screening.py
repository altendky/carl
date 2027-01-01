"""Find an exit that a site accepts by visiting its homepage before anything else."""

from carl.core.http import RequestPlan
from carl.core.models import JsonValue
from carl.core.site_profiles import REFUSED_VERDICTS
from carl.io.httpx import AcquisitionFailure, IdentifierFactory
from carl.io.session_pool import (
    PreparedRequest,
    ScreeningLimit,
    SessionSetup,
    SetupRejected,
    SetupSession,
    decode_terminal,
)

# Most new exits can be refused, so finding a good one has its own allowance.
EXIT_SCREENING = ScreeningLimit(channels=60, seconds=120)
# eBay usually refuses a session's first visit and accepts its second.
_HOMEPAGE_VISITS = 2
# A run of connection failures is an outage, not a series of unsuitable exits.
_MAXIMUM_CONSECUTIVE_FAILURES = 3


def provider_category(failure: AcquisitionFailure) -> JsonValue:
    provider = failure.result.get("network_provider_result")
    return provider.get("category") if isinstance(provider, dict) else None


def homepage_setup(
    plan: RequestPlan,
    opening: dict[str, JsonValue] | None = None,
    *,
    screening: ScreeningLimit | None = None,
) -> SessionSetup:
    """Visit the homepage on a new channel, describing the last visit in `opening`.

    With `screening`, a refused visit is repeated in the same session. A channel refused
    again is replaced before anything else is sent. Without it, there is one visit, and
    its outcome does not gate later requests.
    """

    failures = 0

    async def run(session: SetupSession, new_identifier: IdentifierFactory) -> None:
        nonlocal failures
        for visit in range(1, _HOMEPAGE_VISITS + 1):
            try:
                exchange = await session.capture(PreparedRequest(plan), new_identifier)
            except AcquisitionFailure as failure:
                failures += 1
                if (
                    screening is None
                    or provider_category(failure) == "proxy_quota_exhausted"
                    or failures >= _MAXIMUM_CONSECUTIVE_FAILURES
                ):
                    raise
                raise SetupRejected("homepage_transport_failed") from failure
            failures = 0
            if opening is not None:
                meta, _ = decode_terminal(exchange.acquisition)
                opening.clear()
                opening.update(
                    status_code=meta.get("status_code"),
                    url=meta.get("url"),
                    verdict=exchange.assessment.verdict.value,
                )
            if screening is None or exchange.assessment.verdict not in REFUSED_VERDICTS:
                break
            if visit == _HOMEPAGE_VISITS:
                raise SetupRejected(f"homepage_{exchange.assessment.verdict.value}")
        session.memo["homepage"] = True

    return SessionSetup(memo_key="homepage", run=run, skip_when_proven=True, screening=screening)
