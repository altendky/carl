"""Prepare immutable checkpoint bindings without holding a database writer."""

from __future__ import annotations

import hashlib
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING

from carl.core.acquisition_identity import ebay_image_identity, facebook_image_identity
from carl.core.json import encode_json, snapshot_json
from carl.core.models import (
    ArtifactDraft,
    BytesDraft,
    ExternalFileDraft,
    JsonValue,
    NamedInput,
    NamedOutput,
    RecordDraft,
)
from carl.io.work_progress import MARK_STATEMENTS

if TYPE_CHECKING:
    from apsw import Connection


def saved_image_lookup_rows(
    identifier: str, kind: tuple[str, ...], value: JsonValue
) -> tuple[tuple[str, str, str, str], ...]:
    if (
        kind not in {("carl", "facebook", "image_result"), ("carl", "ebay", "image_result")}
        or not isinstance(value, dict)
        or value.get("state") != "saved"
    ):
        return ()
    marketplace = kind[1]
    url = value.get("original_url" if marketplace == "facebook" else "url")
    photo_id = value.get("source_photo_id") if marketplace == "facebook" else None
    rows: list[tuple[str, str, str, str]] = []
    if isinstance(photo_id, str):
        rows.append((marketplace, "photo_id", photo_id, identifier))
    if isinstance(url, str):
        rows.append((marketplace, "url", url, identifier))
        identity = (
            facebook_image_identity(url, photo_id if isinstance(photo_id, str) else None)
            if marketplace == "facebook"
            else ebay_image_identity(url)
        )
        if identity[2] == "rendition":
            rows.append(
                (marketplace, "path", identity[4 if marketplace == "facebook" else 3], identifier)
            )
    return tuple(rows)


@dataclass(frozen=True, slots=True)
class PreparedCheckpointPublication:
    input_names: tuple[str, ...]
    record_kinds: tuple[str, ...]
    record_values: tuple[str, ...]
    saved_image_lookup_rows: tuple[tuple[str, str, str, str], ...]
    artifact_kinds: tuple[str, ...]
    artifact_representations: tuple[str, ...]
    artifact_digests: tuple[str | None, ...]
    output_names: tuple[str, ...]
    checkpoint_result: str
    record_value_snapshots: tuple[JsonValue, ...] | None = None


def prepare(
    *,
    records: Sequence[RecordDraft],
    artifacts: Sequence[ArtifactDraft],
    outputs: Sequence[NamedOutput],
    inputs: Sequence[NamedInput],
    checkpoint_result: JsonValue,
    saved_image_lookup_rows: Callable[
        [str, tuple[str, ...], JsonValue], tuple[tuple[str, str, str, str], ...]
    ],
    retain_record_snapshots: bool = False,
) -> PreparedCheckpointPublication | None:
    """Cache successful pure work; leave failure ordering to fenced publication.

    Invalid JSON may coexist with an invalid lease or an earlier duplicate
    object. Falling back to the original lazy path preserves which error wins.
    Database validation and all mutations remain in the publication transaction.
    """

    try:
        digests: list[str | None] = []
        for artifact in artifacts:
            if isinstance(artifact, BytesDraft):
                digests.append(hashlib.sha256(artifact.content).hexdigest())
            elif isinstance(artifact, ExternalFileDraft):
                digests.append(None)
            else:
                raise TypeError("Unsupported artifact draft")
        input_names = tuple(encode_json(list(item.name)) for item in inputs)
        record_kinds = tuple(encode_json(list(record.kind)) for record in records)
        if retain_record_snapshots:
            values = tuple(snapshot_json(record.value) for record in records)
            record_values = tuple(value[1] for value in values)
            record_value_snapshots = tuple(value[0] for value in values)
        else:
            record_values = tuple(encode_json(record.value) for record in records)
            record_value_snapshots = None
        return PreparedCheckpointPublication(
            input_names=input_names,
            record_kinds=record_kinds,
            record_values=record_values,
            saved_image_lookup_rows=tuple(
                row
                for record in records
                for row in saved_image_lookup_rows(record.identifier, record.kind, record.value)
            ),
            artifact_kinds=tuple(encode_json(list(artifact.kind)) for artifact in artifacts),
            artifact_representations=tuple(
                encode_json(artifact.representation) for artifact in artifacts
            ),
            artifact_digests=tuple(digests),
            output_names=tuple(encode_json(list(output.name)) for output in outputs),
            checkpoint_result=encode_json(checkpoint_result),
            record_value_snapshots=record_value_snapshots,
        )
    except Exception:
        return None


def publish_objects(
    connection: Connection,
    *,
    operation_id: str,
    records: Sequence[RecordDraft],
    artifacts: Sequence[ArtifactDraft],
    outputs: Sequence[NamedOutput],
    inputs: Sequence[NamedInput],
    prepared: PreparedCheckpointPublication,
) -> None:
    """Publish immutable evidence and progress inside the caller's fenced transaction."""

    for index, operation_input in enumerate(inputs):
        connection.execute(
            "INSERT OR IGNORE INTO operation_inputs VALUES (?, ?, ?)",
            (operation_id, prepared.input_names[index], operation_input.object_identifier),
        )
    if records:
        connection.executemany(
            "INSERT INTO objects VALUES (?, 'record', ?, ?)",
            (
                (record.identifier, prepared.record_kinds[index], operation_id)
                for index, record in enumerate(records)
            ),
        )
        connection.executemany(
            "INSERT INTO records VALUES (?, ?, ?)",
            (
                (record.identifier, record.schema_version, prepared.record_values[index])
                for index, record in enumerate(records)
            ),
        )
        if prepared.saved_image_lookup_rows:
            connection.executemany(
                "INSERT OR IGNORE INTO saved_image_lookup VALUES (?, ?, ?, ?)",
                prepared.saved_image_lookup_rows,
            )
    for index, artifact in enumerate(artifacts):
        connection.execute(
            "INSERT INTO objects VALUES (?, 'artifact', ?, ?)",
            (artifact.identifier, prepared.artifact_kinds[index], operation_id),
        )
        if isinstance(artifact, BytesDraft):
            digest = prepared.artifact_digests[index]
            assert digest is not None
            size = len(artifact.content)
            connection.execute(
                """INSERT OR IGNORE INTO content(
                    sha256, size, storage_backend, inline_bytes, external_locator
                ) VALUES (?, ?, 'sqlite', ?, NULL)""",
                (digest, size, artifact.content),
            )
            connection.execute(
                "INSERT INTO artifacts VALUES (?, ?, ?, ?, ?)",
                (
                    artifact.identifier,
                    digest,
                    size,
                    artifact.media_type,
                    prepared.artifact_representations[index],
                ),
            )
        elif isinstance(artifact, ExternalFileDraft):
            connection.execute(
                "INSERT INTO external_artifacts VALUES (?, ?, ?, ?, ?, ?)",
                (
                    artifact.identifier,
                    artifact.sha256,
                    artifact.size,
                    artifact.media_type,
                    prepared.artifact_representations[index],
                    artifact.locator,
                ),
            )
        else:
            raise TypeError("Unsupported artifact draft")
    if outputs:
        connection.executemany(
            "INSERT INTO operation_outputs VALUES (?, ?, ?)",
            (
                (operation_id, prepared.output_names[index], output.object_identifier)
                for index, output in enumerate(outputs)
            ),
        )
    if records or artifacts or outputs:
        owner = connection.execute(
            "SELECT work_item_id FROM work_operations WHERE operation_id=?", (operation_id,)
        ).fetchone()
        if owner is not None:
            if not isinstance(owner[0], str):
                raise ValueError("Expected SQLite text value")
            for statement in MARK_STATEMENTS:
                connection.execute(statement, (owner[0],) if "?" in statement else ())


def publish(
    connection: Connection,
    *,
    operation_id: str,
    work_item_identifier: str,
    lease_token: str,
    worker_identifier: str,
    records: Sequence[RecordDraft],
    artifacts: Sequence[ArtifactDraft],
    outputs: Sequence[NamedOutput],
    inputs: Sequence[NamedInput],
    prepared: PreparedCheckpointPublication,
) -> bool:
    """Publish prepared bindings inside the caller's already fenced transaction.

    Preserve publication order, including evidence progress before the result
    updates. The caller translates a failed final work update to its lease error.
    """
    publish_objects(
        connection,
        operation_id=operation_id,
        records=records,
        artifacts=artifacts,
        outputs=outputs,
        inputs=inputs,
        prepared=prepared,
    )
    connection.execute(
        "UPDATE operations SET result_json = ? WHERE id = ? AND state = 'started'",
        (prepared.checkpoint_result, operation_id),
    )
    if connection.changes() != 1:
        raise RuntimeError("Operation was not in started state")
    connection.execute(
        """UPDATE work_items SET result_json = ?
        WHERE id = ? AND lease_token = ? AND lease_owner = ?""",
        (prepared.checkpoint_result, work_item_identifier, lease_token, worker_identifier),
    )
    return connection.changes() == 1
