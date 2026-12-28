"""Publish review retractions atomically while preserving the original evidence."""

# Mutation boundaries own provenance publication and the native transaction.
# pyright: reportPrivateUsage=false

from collections.abc import Callable

from carl.core.json import encode_json
from carl.core.models import CodeProvenance, JsonValue, NamedInput, NamedOutput, RecordDraft
from carl.core.review_errors import ReviewInputError
from carl.core.review_retractions import (
    BULK_REVIEW_REVERSION_KIND,
    LISTING_REVIEW_RETRACTION_KIND,
    BulkReviewReversionReceipt,
    ListingReviewRetraction,
    RevertWorkspaceBulkReviewRequest,
    RevertWorkspaceBulkReviewResult,
    bulk_review_reversion_component,
    bulk_review_reversion_receipt_identifier,
)
from carl.core.review_workspace import (
    LISTING_REVIEW_KIND,
    RECORD_WORKSPACE_BULK_REVIEW,
    ListingReviewRecord,
    RecordWorkspaceBulkReviewResult,
    review_mutation_request_sha256,
)
from carl.io.sqlite import Database


async def revert_workspace_bulk_review(
    database: Database,
    request: RevertWorkspaceBulkReviewRequest,
    *,
    operation_identifier: str,
    new_identifier: Callable[[], str],
    provenance: CodeProvenance,
    invocation: dict[str, JsonValue],
    started_at_utc: str,
    ended_at_utc: str,
    duration_ns: int,
) -> RevertWorkspaceBulkReviewResult:
    """Retract exact source reviews, revealing earlier reviews without erasing history.

    Later reviews are never retracted or rewritten. The request receipt and all
    retraction records commit together; an unchanged request ID replays the exact
    original response even if another operation has since reviewed a listing.
    """

    request_sha256 = review_mutation_request_sha256("revert_workspace_bulk_review", request)
    receipt_identifier = bulk_review_reversion_receipt_identifier(request.request_identifier)
    async with database._connections.writer() as connection:
        row = await (
            await connection.execute(
                """SELECT object.kind_parts_json,record.value_json FROM records AS record
                JOIN objects AS object ON object.id=record.object_id
                WHERE record.object_id=?""",
                (receipt_identifier,),
            )
        ).fetchone()
        if row is not None:
            if row[0] != encode_json(list(BULK_REVIEW_REVERSION_KIND)):
                raise RuntimeError("Review reversion receipt identifier is occupied")
            receipt = BulkReviewReversionReceipt.model_validate_json(str(row[1]))
            if receipt.request_sha256 != request_sha256:
                raise ReviewInputError(
                    "The review reversion request identifier was already used for a different request"
                )
            return receipt.result

        sources = await (
            await connection.execute(
                """SELECT operation.state,operation.component_parts_json,mutation.response_json
                FROM operations AS operation
                JOIN review_mutation_requests AS mutation
                  ON mutation.operation_id=operation.id
                 AND mutation.action='record_workspace_bulk_review'
                WHERE operation.id=?""",
                (request.operation_identifier,),
            )
        ).fetchall()
        if (
            len(sources) != 1
            or sources[0][0] != "completed"
            or sources[0][1] != encode_json(list(RECORD_WORKSPACE_BULK_REVIEW.parts))
        ):
            raise ReviewInputError("Reversion requires an exact completed bulk-review operation")
        source = RecordWorkspaceBulkReviewResult.model_validate_json(str(sources[0][2]))
        if source.operation_identifier != request.operation_identifier:
            raise ReviewInputError("The bulk-review operation receipt has inconsistent identity")
        rows = await (
            await connection.execute(
                """SELECT object.id,record.value_json
                FROM objects AS object
                JOIN records AS record ON record.object_id=object.id
                WHERE object.created_by_operation_id=? AND object.kind_parts_json=?
                ORDER BY object.id LIMIT 10001""",
                (request.operation_identifier, encode_json(list(LISTING_REVIEW_KIND))),
            )
        ).fetchall()
        reviews = tuple(ListingReviewRecord.model_validate_json(str(row[1])) for row in rows)
        if (
            len(rows) != source.recorded_count
            or len(rows) > 10_000
            or len({review.listing_identifier for review in reviews}) != len(reviews)
            or any(
                review.record_identifier != row[0]
                or review.workspace_record_identifier != source.workspace_record_identifier
                for row, review in zip(rows, reviews, strict=True)
            )
        ):
            raise ReviewInputError("The bulk-review operation has inconsistent review evidence")
        excluded = set(request.exclude_listing_identifiers)
        candidates = tuple(
            review for review in reviews if review.listing_identifier not in excluded
        )
        retracted_rows = await (
            await connection.execute(
                """SELECT review_record_id FROM review_listing_retractions
                WHERE review_record_id IN (SELECT value FROM json_each(?))""",
                (encode_json([review.record_identifier for review in candidates]),),
            )
        ).fetchall()
        already_retracted = {str(row[0]) for row in retracted_rows}
        selected = tuple(
            review for review in candidates if review.record_identifier not in already_retracted
        )
        previous = await database._latest_listing_reviews(
            connection,
            workspace_record_identifier=source.workspace_record_identifier,
            listing_identifiers=tuple(review.listing_identifier for review in selected),
        )
        result = RevertWorkspaceBulkReviewResult(
            operation_identifier=operation_identifier,
            source_operation_identifier=request.operation_identifier,
            workspace_record_identifier=source.workspace_record_identifier,
            source_review_count=len(reviews),
            preserved_count=len(reviews) - len(candidates),
            reverted_count=len(selected),
            already_reverted_count=len(candidates) - len(selected),
            review_heads_changed_count=sum(
                review.listing_identifier in previous
                and previous[review.listing_identifier].record_identifier
                == review.record_identifier
                for review in selected
            ),
            reverted_at_utc=ended_at_utc,
        )
        retractions = tuple(
            ListingReviewRetraction(
                record_identifier=new_identifier(),
                review_record_identifier=review.record_identifier,
                workspace_record_identifier=review.workspace_record_identifier,
                listing_identifier=review.listing_identifier,
                source_operation_identifier=request.operation_identifier,
                reversion_operation_identifier=operation_identifier,
                retracted_at_utc=ended_at_utc,
            )
            for review in selected
        )
        drafts = (
            *(
                RecordDraft(
                    identifier=retraction.record_identifier,
                    kind=LISTING_REVIEW_RETRACTION_KIND,
                    schema_version=1,
                    value=retraction.model_dump(mode="json"),
                )
                for retraction in retractions
            ),
            RecordDraft(
                identifier=receipt_identifier,
                kind=BULK_REVIEW_REVERSION_KIND,
                schema_version=1,
                value=BulkReviewReversionReceipt(
                    request_sha256=request_sha256, result=result
                ).model_dump(mode="json"),
            ),
        )
        await database._begin_operation(
            connection,
            operation_id=operation_identifier,
            component=bulk_review_reversion_component(),
            provenance=provenance,
            invocation=invocation,
            configuration={"request_sha256": request_sha256},
            started_at_utc=started_at_utc,
        )
        await database._complete_operation(
            connection,
            operation_id=operation_identifier,
            records=drafts,
            artifacts=(),
            inputs=(
                NamedInput(
                    name=("workspace",), object_identifier=source.workspace_record_identifier
                ),
                *(
                    NamedInput(
                        name=("retracted_review", str(index)),
                        object_identifier=review.record_identifier,
                    )
                    for index, review in enumerate(selected)
                ),
            ),
            outputs=tuple(
                NamedOutput(
                    name=("review_reversion", str(index)), object_identifier=draft.identifier
                )
                for index, draft in enumerate(drafts)
            ),
            result=result.model_dump(mode="json"),
            ended_at_utc=ended_at_utc,
            duration_ns=duration_ns,
        )
        await connection.executemany(
            "INSERT INTO review_listing_retractions(review_record_id,retraction_record_id) VALUES(?,?)",
            (
                (retraction.review_record_identifier, retraction.record_identifier)
                for retraction in retractions
            ),
        )
        return result
