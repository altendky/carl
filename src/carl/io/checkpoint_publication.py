"""Prepare immutable checkpoint bindings without holding a database writer."""

from __future__ import annotations

import hashlib
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING

from carl.core.json import encode_json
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
        return PreparedCheckpointPublication(
            input_names=tuple(encode_json(list(item.name)) for item in inputs),
            record_kinds=tuple(encode_json(list(record.kind)) for record in records),
            record_values=tuple(encode_json(record.value) for record in records),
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
        )
    except Exception:
        return None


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
