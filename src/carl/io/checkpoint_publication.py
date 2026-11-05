"""Prepare immutable checkpoint bindings without holding a database writer."""

from __future__ import annotations

import hashlib
from collections.abc import Callable, Sequence
from dataclasses import dataclass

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
