"""Durable image acquisitions and offline validation for Marketplace galleries."""

from collections.abc import Callable
from dataclasses import dataclass
from time import time_ns
from uuid import NAMESPACE_URL, uuid5

from pydantic import ValidationError

from carl.core.components import Component, ComponentId, Registry
from carl.core.facebook_images import (
    COLLECT_IMAGE_WORK_KIND,
    COLLECT_IMAGE_WORK_SCHEMA_VERSION,
    EXTRACT_IMAGE_WORK_KIND,
    EXTRACT_IMAGE_WORK_SCHEMA_VERSION,
    LEGACY_COLLECT_IMAGE_WORK_SCHEMA_VERSION,
    CollectImagePayload,
    ExtractImagePayload,
    GalleryImageReference,
    ImageReuseCandidateIndex,
    SavedImageCandidate,
    VerifiedImage,
    facebook_image_url_expiry_utc_ns,
    gallery_references,
    image_network_activity,
    image_reuse_record,
    plan_image_followups,
    verify_image,
)
from carl.core.image_failures import image_acquisition_failure_kind
from carl.core.json import encode_json
from carl.core.models import ExternalFileDraft, JsonValue, NamedInput, NamedOutput, RecordDraft
from carl.core.work import WorkCapability
from carl.core.worker import (
    AttemptContext,
    CompletedWork,
    RetryWork,
    TerminalFailureWork,
    WorkOutcome,
)
from carl.io.httpx import (
    Acquisition,
    AcquisitionFailure,
    HttpAcquirer,
    IdentifierFactory,
    RouteConfigurationFailure,
)
from carl.io.image_files import ImageFileStore
from carl.io.image_reuse import image_artifact_available
from carl.io.network_activity import NetworkActivityScheduler
from carl.io.resource_permits import run_cpu
from carl.io.sqlite import Database
from carl.io.worker import TypedWorkHandler, WorkHandlerRegistry

COLLECT_FACEBOOK_IMAGE = ComponentId(("carl", "facebook", "collect", "gallery_image"))
EXTRACT_FACEBOOK_IMAGE = ComponentId(("carl", "facebook", "extract", "gallery_image"))
PLAN_FACEBOOK_IMAGE_FOLLOWUPS = ComponentId(("carl", "facebook", "plan", "image_followups"))
EXTRACT_FACEBOOK_GALLERY_REFERENCES = ComponentId(
    ("carl", "facebook", "extract", "gallery_references")
)
REUSE_FACEBOOK_GALLERY_IMAGE = ComponentId(("carl", "facebook", "reuse", "gallery_image"))
MAX_IMAGE_TRANSPORT_ATTEMPTS = 3
_RETRYABLE_IMAGE_SESSION_FAILURE_CODES = frozenset(
    {
        "proton_egress_probe_failed",
        "wireproxy_cleanup_failed",
        "wireproxy_device_identity_busy",
        "wireproxy_exited_during_startup",
        "wireproxy_port_allocation_busy",
        "wireproxy_start_failed",
        "wireproxy_startup_timeout",
    }
)


def _collect_component() -> None:
    """Identity anchor for collection workflow."""


def build_image_component_registry() -> Registry:
    return Registry(
        (
            Component(COLLECT_FACEBOOK_IMAGE, 4, _collect_component),
            Component(EXTRACT_FACEBOOK_IMAGE, 1, verify_image),
            Component(PLAN_FACEBOOK_IMAGE_FOLLOWUPS, 3, plan_image_followups),
            Component(EXTRACT_FACEBOOK_GALLERY_REFERENCES, 1, gallery_references),
            Component(REUSE_FACEBOOK_GALLERY_IMAGE, 1, image_reuse_record),
        )
    )


@dataclass(frozen=True, slots=True)
class ImageWorkerDependencies:
    database: Database
    acquirer: HttpAcquirer
    image_files: ImageFileStore
    new_identifier: IdentifierFactory
    network_activity_scheduler: NetworkActivityScheduler | None = None
    network_session_identifier: str | None = None
    utc_now_ns: Callable[[], int] = time_ns


async def validate_saved_image_results(
    database: Database,
    saved: tuple[tuple[str, dict[str, JsonValue]], ...],
    *,
    references: tuple[GalleryImageReference, ...] | None = None,
) -> tuple[tuple[str, dict[str, JsonValue]], ...]:
    """Saved metadata is reusable only while the retained bytes still verify."""
    if references is not None:
        selected = await _validate_selected_image_results(database, saved, references)
        if selected is not None:
            return selected
    available: list[tuple[str, dict[str, JsonValue]]] = []
    verified: dict[str, bool] = {}
    for identifier, value in saved:
        artifact_identifier = value.get("image_artifact_identifier")
        if not isinstance(artifact_identifier, str):
            continue
        if artifact_identifier not in verified:
            verified[artifact_identifier] = await image_artifact_available(
                database, artifact_identifier
            )
        if verified[artifact_identifier]:
            available.append((identifier, value))
    return tuple(available)


async def _validate_selected_image_results(
    database: Database,
    saved: tuple[tuple[str, dict[str, JsonValue]], ...],
    references: tuple[GalleryImageReference, ...],
) -> tuple[tuple[str, dict[str, JsonValue]], ...] | None:
    candidates: list[SavedImageCandidate] = []
    rows: dict[int, tuple[int, str]] = {}
    identifiers: set[str] = set()
    try:
        for position, (identifier, value) in enumerate(saved):
            artifact = value.get("image_artifact_identifier")
            if not isinstance(artifact, str):
                continue
            if identifier in identifiers:
                # Removing failed duplicate IDs can change NULL-photo tie order.
                return None
            identifiers.add(identifier)
            candidate = SavedImageCandidate.model_validate(
                {
                    "image_result_record_identifier": identifier,
                    "source_photo_id": value.get("source_photo_id"),
                    "original_url": value.get("original_url"),
                    "width": value.get("width"),
                    "height": value.get("height"),
                }
            )
            candidates.append(candidate)
            rows[id(candidate)] = position, artifact
    except ValidationError:
        # Previously missing files were discarded before metadata parsing.
        # Preserve that behavior, and available malformed metadata errors, by
        # falling back before performing any selective physical checks.
        return None
    index = ImageReuseCandidateIndex(tuple(candidates))
    verified: dict[str, bool] = {}
    selected: set[int] = set()
    shapes: dict[tuple[str | None, str, int | None, int | None], int | None] = {}
    for reference in references:
        shape = (
            reference.photo_id,
            reference.original_url,
            reference.declared_width,
            reference.declared_height,
        )
        if shape not in shapes:
            winner = None
            for candidate, _ in index.choices(reference):
                position, artifact = rows[id(candidate)]
                if artifact not in verified:
                    verified[artifact] = await image_artifact_available(database, artifact)
                if verified[artifact]:
                    winner = position
                    break
            shapes[shape] = winner
        if (winner := shapes[shape]) is not None:
            selected.add(winner)
    return tuple(value for position, value in enumerate(saved) if position in selected)


async def publish_shared_image_reuses(
    *,
    database: Database,
    context: AttemptContext,
    reference_identifiers: tuple[str, ...],
    checkpoint: dict[str, JsonValue],
    utc_now_ns: Callable[[], int],
) -> None:
    """Bind each consumer's gallery edge after a shared acquisition completes."""
    if not reference_identifiers:
        return
    references: list[tuple[str, GalleryImageReference]] = []
    for identifier in dict.fromkeys(reference_identifiers):
        kind, _, value = await database.get_record(identifier)
        if kind != ("carl", "facebook", "gallery_image_reference") or not isinstance(value, dict):
            raise ValueError("Stored gallery image reference is malformed")
        # Retained reference records also contain extractor/operation provenance.  Only
        # the reference fields belong to this strict model; keep its field validation.
        references.append(
            (
                identifier,
                GalleryImageReference.model_validate_json(
                    encode_json(
                        {
                            field: value[field]
                            for field in GalleryImageReference.model_fields
                            if field in value
                        }
                    )
                ),
            )
        )
    values: dict[str, dict[str, JsonValue]] = {}
    for offset in range(0, len(references), 1000):
        values.update(
            await database.saved_facebook_image_candidates_for_references(
                tuple(reference for _, reference in references[offset : offset + 1000])
            )
        )
    saved = await validate_saved_image_results(
        database,
        tuple(values.items()),
        references=tuple(reference for _, reference in references),
    )
    candidates = tuple(
        SavedImageCandidate.model_validate(
            {
                "image_result_record_identifier": identifier,
                "source_photo_id": value.get("source_photo_id"),
                "original_url": value.get("original_url"),
                "width": value.get("width"),
                "height": value.get("height"),
            }
        )
        for identifier, value in saved
    )
    records: list[RecordDraft] = []
    inputs: list[NamedInput] = []
    outputs: list[NamedOutput] = []
    for reference_identifier, reference in references:
        decisions = plan_image_followups((reference,), candidates, 0).reuse_decisions
        if not decisions:
            continue
        decision = decisions[0]
        source_identifier = decision.candidate.image_result_record_identifier
        if (
            values[source_identifier].get("image_reference_record_identifier")
            == reference_identifier
        ):
            continue
        identifier = str(
            uuid5(
                NAMESPACE_URL,
                "\x1f".join(
                    (
                        context.work_item_identifier,
                        "shared_image_reuse",
                        reference_identifier,
                        source_identifier,
                    )
                ),
            )
        )
        try:
            await database.get_record(identifier)
            continue
        except KeyError:
            pass
        records.append(
            RecordDraft(
                identifier=identifier,
                kind=("carl", "facebook", "image_reuse"),
                schema_version=1,
                value=image_reuse_record(decision.match_kind).model_dump(mode="json"),
            )
        )
        inputs.extend(
            (
                NamedInput(
                    name=("gallery_image_reference", identifier),
                    object_identifier=reference_identifier,
                ),
                NamedInput(
                    name=("source_image_result", identifier), object_identifier=source_identifier
                ),
            )
        )
        outputs.append(NamedOutput(name=("image_reuse", identifier), object_identifier=identifier))
    if records:
        await database.publish_leased_operation_checkpoint(
            work_item_identifier=context.work_item_identifier,
            lease_token=context.lease_token,
            worker_identifier=context.worker_identifier,
            utc_now_ns=utc_now_ns,
            operation_id=context.operation_identifier,
            records=tuple(records),
            artifacts=(),
            inputs=tuple(inputs),
            outputs=tuple(outputs),
            checkpoint_result=checkpoint,
        )


def image_session_failure_work(
    *,
    code: str,
    diagnostic: dict[str, JsonValue],
    exit_code: int | None,
    context: AttemptContext,
) -> RetryWork | TerminalFailureWork:
    """Classify a failure opening or closing a routed image session."""

    retryable = code in _RETRYABLE_IMAGE_SESSION_FAILURE_CODES
    failure: dict[str, JsonValue] = {
        "kind": "facebook_image_session_failure",
        "code": code,
        "diagnostic": diagnostic,
        "exit_code": exit_code,
    }
    result: dict[str, JsonValue] = {
        "state": "image_session_failed",
        "session_failure": failure,
    }
    if retryable and context.retry_attempt() < MAX_IMAGE_TRANSPORT_ATTEMPTS:
        return RetryWork(
            delay_ns=0,
            reason={**failure, "decision": "retry"},
            result=result,
        )
    return TerminalFailureWork(
        error={
            **failure,
            "decision": "retry_exhausted" if retryable else "terminal",
        },
        result=result,
    )


def _terminal_response(acquisition: dict[str, JsonValue]) -> dict[str, JsonValue]:
    hops = acquisition.get("hops")
    if not isinstance(hops, list) or not hops or not isinstance(hops[-1], dict):
        raise ValueError("Image acquisition has no terminal HTTP response")
    response = hops[-1].get("response")
    if not isinstance(response, dict):
        raise ValueError("Image response metadata is malformed")
    return response


def _image_acquisition_record(
    acquisition: dict[str, JsonValue],
    *,
    context: AttemptContext,
    payload: CollectImagePayload,
    retained_image_identifier: str | None,
    failure: str | None,
    discarded_representation: dict[str, JsonValue] | None = None,
) -> dict[str, JsonValue]:
    record = dict(acquisition)
    hops = record.get("hops")
    if not isinstance(hops, list) or not hops or not isinstance(hops[-1], dict):
        raise ValueError("Image acquisition has no terminal HTTP response")
    copied_hops = [dict(hop) if isinstance(hop, dict) else hop for hop in hops]
    terminal = copied_hops[-1]
    if not isinstance(terminal, dict):
        raise ValueError("Image acquisition terminal hop is malformed")
    response = terminal.get("response")
    if not isinstance(response, dict):
        raise ValueError("Image acquisition response is malformed")
    copied_response = dict(response)
    original_body = response.get("body")
    if not isinstance(original_body, dict):
        raise ValueError("Image acquisition response body metadata is malformed")
    if retained_image_identifier is None:
        copied_response["body"] = {
            "state": "unavailable",
            "reason": "image_validation_or_storage_failure",
            "received_content_bytes": original_body.get("received_content_bytes"),
            "discarded_decoded_bytes": original_body.get("bytes"),
            "detail": failure,
            "representation": discarded_representation,
        }
    else:
        retained_body = dict(original_body)
        retained_body["artifact_id"] = retained_image_identifier
        retained_body["retained_as"] = "validated_image_file"
        copied_response["body"] = retained_body
    terminal["response"] = copied_response
    record.update(
        {
            "hops": copied_hops,
            "operation_id": context.operation_identifier,
            "image_reference_record_identifier": payload.reference_record_identifier,
            "source_photo_id": payload.reference.photo_id,
            "original_url": payload.reference.original_url,
        }
    )
    return record


def _saved_image_result(
    *,
    identifier: str,
    acquisition_identifier: str,
    image_identifier: str,
    reference: GalleryImageReference,
    reference_identifier: str,
    operation_identifier: str,
    verified: VerifiedImage,
    locator: str,
    producer: ComponentId,
    producer_output_schema_version: int,
) -> RecordDraft:
    return RecordDraft(
        identifier=identifier,
        kind=("carl", "facebook", "image_result"),
        schema_version=1,
        value={
            "state": "saved",
            "acquisition_record_identifier": acquisition_identifier,
            "image_reference_record_identifier": reference_identifier,
            "listing_id": reference.listing_id,
            "source_photo_id": reference.photo_id,
            "original_url": reference.original_url,
            "image_artifact_identifier": image_identifier,
            "image_file_locator": locator,
            "sha256": verified.sha256,
            "mime_type": verified.media_type,
            "header_mime_type": verified.header_media_type,
            "format": verified.format,
            "width": verified.width,
            "height": verified.height,
            "declared_width": reference.declared_width,
            "declared_height": reference.declared_height,
            "operation_identifier": operation_identifier,
            "producer": {
                "component_parts": list(producer.parts),
                "output_schema_version": producer_output_schema_version,
            },
            "validator": {
                "component_parts": list(EXTRACT_FACEBOOK_IMAGE.parts),
                "output_schema_version": 1,
            },
        },
    )


def image_expired_outcome(
    payload: CollectImagePayload, dependencies: ImageWorkerDependencies
) -> TerminalFailureWork | None:
    checked_at = dependencies.utc_now_ns()
    expiry = facebook_image_url_expiry_utc_ns(payload.reference.original_url)
    if expiry is None or expiry > checked_at:
        return None
    return TerminalFailureWork(
        inputs=(
            NamedInput(
                name=("gallery_image_reference",),
                object_identifier=payload.reference_record_identifier,
            ),
        ),
        error={"kind": "expired_url", "failure_kind": "expired_url"},
        result={
            "state": "gallery_stale",
            "gallery_stale_reason": "expired_url",
            "expired_at_utc_ns": expiry,
            "checked_at_utc_ns": checked_at,
        },
    )


async def prepare_image_collection(
    payload: CollectImagePayload,
    context: AttemptContext,
    dependencies: ImageWorkerDependencies,
) -> WorkOutcome | None:
    saved = await validate_saved_image_results(
        dependencies.database,
        await dependencies.database.saved_facebook_image_candidates_for_references(
            (payload.reference,)
        ),
        references=(payload.reference,),
    )
    values = dict(saved)
    candidates = tuple(
        SavedImageCandidate.model_validate(
            {
                "image_result_record_identifier": identifier,
                "source_photo_id": value.get("source_photo_id"),
                "original_url": value.get("original_url"),
                "width": value.get("width"),
                "height": value.get("height"),
            }
        )
        for identifier, value in saved
    )
    reusable = plan_image_followups((payload.reference,), candidates, 0).reuse_decisions
    if reusable:
        source_identifier = reusable[0].candidate.image_result_record_identifier
        source = values[source_identifier]
        result_identifier = dependencies.new_identifier()
        value = {
            **source,
            "image_reference_record_identifier": payload.reference_record_identifier,
            "listing_id": payload.reference.listing_id,
            "source_photo_id": payload.reference.photo_id,
            "original_url": payload.reference.original_url,
            "declared_width": payload.reference.declared_width,
            "declared_height": payload.reference.declared_height,
            "operation_identifier": context.operation_identifier,
            "reused_image_result_record_identifier": source_identifier,
            "source_producer": source.get("producer"),
            "producer": {
                "component_parts": list(COLLECT_FACEBOOK_IMAGE.parts),
                "output_schema_version": 4,
            },
        }
        return CompletedWork(
            inputs=(
                NamedInput(
                    name=("gallery_image_reference",),
                    object_identifier=payload.reference_record_identifier,
                ),
                NamedInput(name=("source_image_result",), object_identifier=source_identifier),
            ),
            records=(
                RecordDraft(
                    identifier=result_identifier,
                    kind=("carl", "facebook", "image_result"),
                    schema_version=1,
                    value=value,
                ),
            ),
            outputs=(NamedOutput(name=("image_result",), object_identifier=result_identifier),),
            result={
                "state": "saved",
                "acquisition_record_identifier": source["acquisition_record_identifier"],
                "image_result_record_identifier": result_identifier,
                "reused_image_result_record_identifier": source_identifier,
            },
        )

    return image_expired_outcome(payload, dependencies)


async def _collect(
    payload: CollectImagePayload,
    context: AttemptContext,
    dependencies: ImageWorkerDependencies,
) -> WorkOutcome:
    prepared = await prepare_image_collection(payload, context, dependencies)
    if prepared is not None:
        return prepared
    try:
        if dependencies.network_activity_scheduler is None:
            acquisition = await dependencies.acquirer.acquire(
                payload.request_plan, dependencies.new_identifier
            )
        else:
            activity = image_network_activity(
                identifier=dependencies.new_identifier(),
                operation_identifier=context.operation_identifier,
                network_session_identifier=(
                    dependencies.network_session_identifier or dependencies.new_identifier()
                ),
                attempt=context.attempt,
                routing=payload.request_plan.routing,
                url=payload.request_plan.url,
            )
            async with dependencies.network_activity_scheduler.admit(activity) as permit:
                expired = image_expired_outcome(payload, dependencies)
                if expired is not None:
                    return expired
                permit.mark_dispatched()
                acquisition = await dependencies.acquirer.acquire(
                    payload.request_plan, dependencies.new_identifier
                )
    except (RouteConfigurationFailure, TimeoutError, AcquisitionFailure) as error:
        return image_acquisition_failure_work(error, context)

    return await complete_image_collection(payload, context, dependencies, acquisition)


def image_acquisition_failure_work(
    error: RouteConfigurationFailure | TimeoutError | AcquisitionFailure,
    context: AttemptContext,
) -> WorkOutcome:
    if isinstance(error, RouteConfigurationFailure):
        return TerminalFailureWork(
            error={"kind": "route_configuration_failure", "code": error.code},
            result={"state": "route_configuration_failed"},
        )
    if isinstance(error, TimeoutError):
        result = {
            "state": "acquisition_failed",
            "acquisition": {
                "stopping_condition": "transport_failure",
                "exception_type": type(error).__name__,
            },
        }
        if context.retry_attempt() < MAX_IMAGE_TRANSPORT_ATTEMPTS:
            return RetryWork(
                delay_ns=0,
                reason={"kind": "image_transport_failure", "failure_kind": "transport_timeout"},
                result=result,
            )
        return TerminalFailureWork(
            error={"kind": "image_acquisition_failure", "failure_kind": "transport_timeout"},
            result=result,
        )
    if isinstance(error, AcquisitionFailure):
        result: dict[str, JsonValue] = {
            "state": "acquisition_failed",
            "acquisition": error.result,
        }
        if (
            error.result.get("stopping_condition") == "transport_failure"
            and image_acquisition_failure_kind(error.result) != "proxy_quota_exhausted"
            and context.retry_attempt() < MAX_IMAGE_TRANSPORT_ATTEMPTS
        ):
            return RetryWork(
                delay_ns=0,
                reason={"kind": "image_transport_failure", "decision": "retry"},
                result=result,
            )
        return TerminalFailureWork(
            error={
                "kind": "image_acquisition_failure",
                "decision": "terminal",
                "failure_kind": image_acquisition_failure_kind(error.result),
            },
            result=result,
        )

    raise TypeError("Unsupported image acquisition failure")


async def complete_image_collection(
    payload: CollectImagePayload,
    context: AttemptContext,
    dependencies: ImageWorkerDependencies,
    acquisition: Acquisition,
) -> WorkOutcome:
    """Validate and publish an already captured response without network access."""

    acquisition_identifier = dependencies.new_identifier()
    response = _terminal_response(acquisition.record)
    body_metadata = response.get("body")
    transient_identifier = (
        body_metadata.get("artifact_id") if isinstance(body_metadata, dict) else None
    )
    acquired_body = next(
        (body for body in acquisition.bodies if body.identifier == transient_identifier), None
    )
    inputs = (
        NamedInput(
            name=("gallery_image_reference",),
            object_identifier=payload.reference_record_identifier,
        ),
    )
    try:
        if response.get("status_code") != 200:
            raise ValueError("Image HTTP status is not 200")
        if acquisition.record.get("effective_url") != payload.reference.original_url:
            raise ValueError("Image effective URL differs from the signed reference")
        if acquired_body is None:
            raise ValueError("Image acquisition has no complete terminal body")
        verified = await run_cpu(
            verify_image,
            acquired_body.content,
            response.get("headers"),
            acquired_body.representation,
        )
        stored = await dependencies.image_files.publish(
            content=verified.content,
            media_type=verified.media_type,
            sha256=verified.sha256,
        )
    except (OSError, KeyError, ValueError) as error:
        failure_kind = image_acquisition_failure_kind(
            acquisition.record, observed_at_utc_ns=dependencies.utc_now_ns()
        )
        result_identifier = dependencies.new_identifier()
        failed_acquisition = _image_acquisition_record(
            acquisition.record,
            context=context,
            payload=payload,
            retained_image_identifier=None,
            failure=str(error),
            discarded_representation=(
                acquired_body.representation if acquired_body is not None else None
            ),
        )
        failure_record = RecordDraft(
            identifier=result_identifier,
            kind=("carl", "facebook", "image_result"),
            schema_version=1,
            value={
                "state": "failed",
                "acquisition_record_identifier": acquisition_identifier,
                "image_reference_record_identifier": payload.reference_record_identifier,
                "error": {
                    "kind": "image_validation_or_storage_failure",
                    "type": type(error).__name__,
                    "message": str(error),
                    "failure_kind": failure_kind,
                },
                "operation_identifier": context.operation_identifier,
                "producer": {
                    "component_parts": list(COLLECT_FACEBOOK_IMAGE.parts),
                    "output_schema_version": 2,
                },
                "validator": {
                    "component_parts": list(EXTRACT_FACEBOOK_IMAGE.parts),
                    "output_schema_version": 1,
                },
            },
        )
        return TerminalFailureWork(
            inputs=inputs,
            records=(
                RecordDraft(
                    identifier=acquisition_identifier,
                    kind=("carl", "http", "acquisition"),
                    schema_version=1,
                    value=failed_acquisition,
                ),
                failure_record,
            ),
            outputs=(
                NamedOutput(name=("acquisition",), object_identifier=acquisition_identifier),
                NamedOutput(name=("image_result",), object_identifier=result_identifier),
            ),
            error={
                "kind": "image_validation_or_storage_failure",
                "type": type(error).__name__,
                "failure_kind": failure_kind,
            },
            result={
                "state": "failed",
                "acquisition_record_identifier": acquisition_identifier,
                "image_result_record_identifier": result_identifier,
            },
        )

    image_identifier = dependencies.new_identifier()
    result_identifier = dependencies.new_identifier()
    record = _image_acquisition_record(
        acquisition.record,
        context=context,
        payload=payload,
        retained_image_identifier=image_identifier,
        failure=None,
    )
    result_record = _saved_image_result(
        identifier=result_identifier,
        acquisition_identifier=acquisition_identifier,
        image_identifier=image_identifier,
        reference=payload.reference,
        reference_identifier=payload.reference_record_identifier,
        operation_identifier=context.operation_identifier,
        verified=verified,
        locator=stored.locator,
        producer=COLLECT_FACEBOOK_IMAGE,
        producer_output_schema_version=4,
    )
    return CompletedWork(
        inputs=inputs,
        records=(
            RecordDraft(
                identifier=acquisition_identifier,
                kind=("carl", "http", "acquisition"),
                schema_version=1,
                value=record,
            ),
            result_record,
        ),
        artifacts=(
            ExternalFileDraft(
                identifier=image_identifier,
                kind=("carl", "facebook", "image_file"),
                media_type=verified.media_type,
                representation={
                    "kind": "validated_http_image_body",
                    "content_decoded": True,
                    "content_encodings_removed": list(verified.content_encodings_removed),
                    "exact_wire_bytes": False,
                },
                sha256=stored.sha256,
                size=stored.size,
                locator=stored.locator,
            ),
        ),
        outputs=(
            NamedOutput(name=("acquisition",), object_identifier=acquisition_identifier),
            NamedOutput(name=("image_file",), object_identifier=image_identifier),
            NamedOutput(name=("image_result",), object_identifier=result_identifier),
        ),
        result={
            "state": "saved",
            "acquisition_record_identifier": acquisition_identifier,
            "http_status": response.get("status_code"),
            "image_result_record_identifier": result_identifier,
            "image_artifact_identifier": image_identifier,
            "sha256": stored.sha256,
        },
    )


async def _extract(
    payload: ExtractImagePayload,
    context: AttemptContext,
    dependencies: ImageWorkerDependencies,
) -> WorkOutcome:
    inputs = (
        NamedInput(name=("acquisition",), object_identifier=payload.acquisition_record_identifier),
        NamedInput(
            name=("gallery_image_reference",), object_identifier=payload.reference_record_identifier
        ),
    )
    try:
        acquisition_kind, _, acquisition = await dependencies.database.get_record(
            payload.acquisition_record_identifier
        )
        reference_kind, _, reference = await dependencies.database.get_record(
            payload.reference_record_identifier
        )
        if acquisition_kind != ("carl", "http", "acquisition") or not isinstance(acquisition, dict):
            raise ValueError("Image acquisition record is invalid")
        if reference_kind != ("carl", "facebook", "gallery_image_reference") or not isinstance(
            reference, dict
        ):
            raise ValueError("Gallery reference record is invalid")
        reference_model = GalleryImageReference.model_validate_json(
            encode_json(
                {
                    field: reference[field]
                    for field in GalleryImageReference.model_fields
                    if field in reference
                }
            )
        )
        response = _terminal_response(acquisition)
        body = response.get("body")
        if not isinstance(body, dict) or body.get("state") != "available":
            raise ValueError("Image response body is incomplete")
        body_identifier = body.get("artifact_id")
        if not isinstance(body_identifier, str):
            raise ValueError("Image response body reference is invalid")
        body_metadata, stored_body = await dependencies.database.get_artifact(body_identifier)
        inputs = (*inputs, NamedInput(name=("response", "body"), object_identifier=body_identifier))
        if response.get("status_code") != 200:
            raise ValueError("Image HTTP status is not 200")
        if acquisition.get("effective_url") != reference.get("original_url"):
            raise ValueError("Image effective URL differs from the signed reference")
        verified = await run_cpu(
            verify_image,
            stored_body,
            response.get("headers"),
            body_metadata.get("representation"),
        )
        stored = await dependencies.image_files.publish(
            content=verified.content,
            media_type=verified.media_type,
            sha256=verified.sha256,
        )
    except (OSError, KeyError, ValueError) as error:
        result_identifier = dependencies.new_identifier()
        record = RecordDraft(
            identifier=result_identifier,
            kind=("carl", "facebook", "image_result"),
            schema_version=1,
            value={
                "state": "failed",
                "acquisition_record_identifier": payload.acquisition_record_identifier,
                "image_reference_record_identifier": payload.reference_record_identifier,
                "error": {
                    "kind": "image_validation_failure",
                    "type": type(error).__name__,
                    "message": str(error),
                },
                "operation_identifier": context.operation_identifier,
                "producer": {
                    "component_parts": list(EXTRACT_FACEBOOK_IMAGE.parts),
                    "output_schema_version": 1,
                },
            },
        )
        return TerminalFailureWork(
            inputs=inputs,
            records=(record,),
            outputs=(NamedOutput(name=("image_result",), object_identifier=result_identifier),),
            error={"kind": "image_validation_failure", "type": type(error).__name__},
            result={"state": "failed", "image_result_record_identifier": result_identifier},
        )

    image_identifier = dependencies.new_identifier()
    result_identifier = dependencies.new_identifier()
    result_record = _saved_image_result(
        identifier=result_identifier,
        acquisition_identifier=payload.acquisition_record_identifier,
        image_identifier=image_identifier,
        reference=reference_model,
        reference_identifier=payload.reference_record_identifier,
        operation_identifier=context.operation_identifier,
        verified=verified,
        locator=stored.locator,
        producer=EXTRACT_FACEBOOK_IMAGE,
        producer_output_schema_version=1,
    )
    return CompletedWork(
        inputs=inputs,
        records=(result_record,),
        artifacts=(
            ExternalFileDraft(
                identifier=image_identifier,
                kind=("carl", "facebook", "image_file"),
                media_type=verified.media_type,
                representation={
                    "kind": "decoded_image_file",
                    "content_decoded": True,
                    "derived_from_artifact_id": body_identifier,
                    "content_encodings_removed": list(verified.content_encodings_removed),
                    "exact_wire_bytes": False,
                    "source_content_sha256": body_metadata["sha256"],
                },
                sha256=stored.sha256,
                size=stored.size,
                locator=stored.locator,
            ),
        ),
        outputs=(
            NamedOutput(name=("image_file",), object_identifier=image_identifier),
            NamedOutput(name=("image_result",), object_identifier=result_identifier),
        ),
        result={
            "state": "saved",
            "image_result_record_identifier": result_identifier,
            "image_artifact_identifier": image_identifier,
            "sha256": verified.sha256,
        },
    )


def build_image_worker_registry(dependencies: ImageWorkerDependencies) -> WorkHandlerRegistry:
    components = build_image_component_registry()
    return WorkHandlerRegistry(
        handlers=(
            TypedWorkHandler(
                capability=WorkCapability(
                    kind=COLLECT_IMAGE_WORK_KIND,
                    payload_schema_version=LEGACY_COLLECT_IMAGE_WORK_SCHEMA_VERSION,
                ),
                component=components.require(COLLECT_FACEBOOK_IMAGE),
                payload_type=CollectImagePayload,
                handler=lambda payload, context: _collect(payload, context, dependencies),
            ),
            TypedWorkHandler(
                capability=WorkCapability(
                    kind=COLLECT_IMAGE_WORK_KIND,
                    payload_schema_version=COLLECT_IMAGE_WORK_SCHEMA_VERSION,
                ),
                component=components.require(COLLECT_FACEBOOK_IMAGE),
                payload_type=CollectImagePayload,
                handler=lambda payload, context: _collect(payload, context, dependencies),
            ),
            TypedWorkHandler(
                capability=WorkCapability(
                    kind=EXTRACT_IMAGE_WORK_KIND,
                    payload_schema_version=EXTRACT_IMAGE_WORK_SCHEMA_VERSION,
                ),
                component=components.require(EXTRACT_FACEBOOK_IMAGE),
                payload_type=ExtractImagePayload,
                handler=lambda payload, context: _extract(payload, context, dependencies),
            ),
        )
    )
