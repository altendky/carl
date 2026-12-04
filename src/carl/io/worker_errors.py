"""Private worker lifecycle diagnostics retained independently of its database."""

import os
import sys
from contextlib import suppress
from dataclasses import dataclass
from datetime import UTC, datetime
from importlib.metadata import version
from pathlib import Path
from uuid import uuid4

import anyio

from carl.io.mcp_errors import McpFailure, append_failure, diagnostic_traceback


@dataclass(slots=True)
class WorkerFailureContext:
    worker_identifier: str | None = None


@dataclass(frozen=True, slots=True)
class WorkerFailure(McpFailure):
    database_file: str
    worker_identifier: str | None


def unexpected_worker_failure(error: BaseException) -> bool:
    """Ignore ordinary shutdown, including cancellation-only exception groups."""

    if isinstance(error, BaseExceptionGroup):
        return any(unexpected_worker_failure(child) for child in error.exceptions)
    return isinstance(error, Exception) and not isinstance(error, anyio.get_cancelled_exc_class())


async def report_worker_failure(
    error: BaseException,
    *,
    log_path: Path,
    database_path: Path,
    worker_identifier: str | None,
) -> None:
    """Persist the complete redacted cause, without masking the original failure."""

    failure = WorkerFailure(
        error_identifier=str(uuid4()),
        timestamp_utc=datetime.now(UTC).isoformat(),
        process_identifier=os.getpid(),
        stage="worker_pool",
        tool_name=None,
        duration_ns=None,
        server_version=version("carl"),
        source_tree_sha256=None,
        exception_type=type(error).__name__,
        traceback=diagnostic_traceback(error),
        database_file=str(database_path),
        worker_identifier=worker_identifier,
    )
    log_status = f"Error log: {log_path}"
    try:
        with anyio.fail_after(2, shield=True):
            await anyio.to_thread.run_sync(
                lambda: append_failure(log_path, failure), abandon_on_cancel=True
            )
    except Exception as logging_error:
        log_status = f"Error log unavailable: {log_path} ({type(logging_error).__name__})"
    with suppress(OSError, ValueError):
        print(
            f"Carl worker failure {failure.error_identifier}\n"
            f"Worker: {worker_identifier or 'startup'}; database: {database_path}\n"
            f"{log_status}\n{failure.traceback}",
            file=sys.stderr,
            flush=True,
        )
