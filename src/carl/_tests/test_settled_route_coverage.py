"""Outside-dataset routes settle independently of transient routing failures."""

from datetime import UTC, datetime
from pathlib import Path

import pytest

from carl._tests.test_travel_phases import NOW, ORIGIN, _destination, _Driver, _snapshot
from carl._tests.test_travel_workers import Service, _payload
from carl.core.composed_projection import travel_filter_estimate_exclusion
from carl.core.configuration import OsrmConfiguration
from carl.core.travel import (
    TravelEstimate,
    TravelFilters,
    travel_estimate_is_current,
    travel_matches_filters,
)
from carl.core.travel_phases import MatrixObserved, resolved_origin_identity, start_travel
from carl.core.travel_refresh import TravelEstimateRecord
from carl.core.worker import CompletedWork
from carl.travel_workers import TravelWorkerDependencies, travel_refresh_outcome


@pytest.mark.parametrize("expires_at", (None, "2023-11-14T22:14:20+00:00"))
def test_scope_matched_outside_coverage_is_settled_after_historical_expiry(
    expires_at: str | None,
) -> None:
    outside = TravelEstimate(
        status="unavailable",
        provider="osrm",
        unavailable_reason="location_outside_coverage",
        estimated_at_utc="2023-11-14T22:13:20+00:00",
        expires_at_utc=expires_at,
    )
    assert travel_estimate_is_current(outside, now_utc_ns=NOW + 86400 * 1_000_000_000)
    assert not travel_estimate_is_current(
        outside.model_copy(update={"unavailable_reason": "provider_network_failure"}),
        now_utc_ns=NOW + 86400 * 1_000_000_000,
    )


@pytest.mark.parametrize("include_unknown", (True, False))
@pytest.mark.parametrize(
    "limits",
    (
        {"maximum_driving_distance_miles": 100.0},
        {"maximum_driving_duration_minutes": 120.0},
    ),
)
def test_outside_coverage_excludes_as_beyond_limit_without_missing_route_diagnostic(
    include_unknown: bool, limits: dict[str, float]
) -> None:
    estimate = TravelEstimate(status="unavailable", unavailable_reason="location_outside_coverage")
    filters = TravelFilters(**limits, include_unknown=include_unknown)
    assert not travel_matches_filters(estimate, filters)
    assert travel_filter_estimate_exclusion(estimate, filters) is None
    assert travel_matches_filters(estimate, TravelFilters())
    assert travel_matches_filters(None, filters) is include_unknown
    transient = estimate.model_copy(update={"unavailable_reason": "provider_network_failure"})
    assert travel_matches_filters(transient, filters) is include_unknown


def test_outside_coverage_uses_scope_cache_ttl_and_publishes_no_transient_expiry() -> None:
    driver = _Driver(
        matrix=lambda action: MatrixObserved(
            action_id=action.action_id, reason="location_outside_coverage"
        )
    )
    snapshot = _snapshot(cache_ttl_seconds=3600)
    result = driver.run(start_travel(snapshot, (_destination(),)))
    estimate = result.estimates[0]
    assert estimate.unavailable_reason == "location_outside_coverage"
    assert estimate.expires_at_utc is None
    assert driver.writes[0].expires_at_utc_ns == NOW + 3600 * 1_000_000_000
    repeated = driver.run(start_travel(snapshot, (_destination(),)))
    assert repeated.estimates == result.estimates


def test_worker_does_not_reintroduce_short_expiry_for_settled_coverage() -> None:
    estimate = TravelEstimate(
        status="unavailable",
        unavailable_reason="location_outside_coverage",
        expires_at_utc="2026-01-02T03:05:05+00:00",
    )
    outcome = travel_refresh_outcome(
        _payload(),
        estimate,
        TravelWorkerDependencies(
            service=Service(estimate),
            new_identifier=lambda: "settled-coverage",
            utc_now=lambda: datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC),
        ),
    )
    assert isinstance(outcome, CompletedWork)
    record = TravelEstimateRecord.model_validate(outcome.records[0].value)
    assert record.estimate.expires_at_utc is None
    assert record.estimate.unavailable_reason == "location_outside_coverage"


def test_coverage_settlement_remains_scoped_to_dataset_and_origin() -> None:
    snapshot = _snapshot(provider="osrm").model_copy(
        update={
            "osrm": OsrmConfiguration(
                dataset_path=Path("/tmp/fixture.osrm"), dataset_identifier="roads-v1"
            )
        }
    )
    assert snapshot.osrm is not None
    changed = snapshot.model_copy(
        update={"osrm": snapshot.osrm.model_copy(update={"dataset_identifier": "roads-v2"})}
    )
    assert resolved_origin_identity(snapshot, ORIGIN) != resolved_origin_identity(changed, ORIGIN)
