"""Exclusive execution ownership, independent of SQLite request writers."""

from __future__ import annotations

import fcntl
import os
from dataclasses import dataclass
from pathlib import Path


class ExecutionOwnerBusy(RuntimeError):
    """Another execution owner or its surviving children still owns this database."""


def execution_owner_active(database_path: Path) -> bool:
    """Observe ownership without starting a worker or changing its lock inode."""

    try:
        lease = ExecutionOwnerLease.acquire(database_path)
    except ExecutionOwnerBusy:
        return True
    lease.close()
    return False


@dataclass(slots=True)
class ExecutionOwnerLease:
    database_path: Path
    lock_path: Path
    _descriptor: int | None

    @classmethod
    def acquire(cls, database_path: Path) -> ExecutionOwnerLease:
        resolved = database_path.resolve()
        lock_path = resolved.with_name(f"{resolved.name}.execution-owner.lock")
        descriptor = os.open(
            lock_path, os.O_CREAT | os.O_RDWR | os.O_CLOEXEC | os.O_NOFOLLOW, 0o600
        )
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            os.close(descriptor)
            raise ExecutionOwnerBusy(f"A Carl execution worker already owns {resolved}") from None
        except BaseException:
            os.close(descriptor)
            raise
        return cls(resolved, lock_path, descriptor)

    @property
    def descriptor(self) -> int:
        if self._descriptor is None:
            raise RuntimeError("Execution ownership has closed")
        return self._descriptor

    def close(self) -> None:
        descriptor, self._descriptor = self._descriptor, None
        if descriptor is not None:
            # Do not LOCK_UN or unlink: inherited duplicates keep the same
            # ownership until every physical child has actually exited.
            os.close(descriptor)
