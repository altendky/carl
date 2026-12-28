"""A stale publication identifies its execution without exposing owner tokens."""

import json
from pathlib import Path

import pytest

from carl._tests.test_logical_execution_storage import _setup
from carl._tests.test_stage_storage import NOW
from carl.core.executions import ExecutionFenceError
from carl.io.sqlite import Database

pytestmark = pytest.mark.anyio


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


async def test_stale_revision_reports_expected_and_current_public_identity(tmp_path: Path) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        store, original = await _setup(database)
        updated = await store.checkpoint(
            original,
            command_identifier="advance",
            result=None,
            resume_descriptor=None,
            now_utc_ns=NOW,
        )
        with pytest.raises(ExecutionFenceError) as raised:
            _ = await store.checkpoint(
                original,
                command_identifier="stale",
                result=None,
                resume_descriptor=None,
                now_utc_ns=NOW,
            )
        message = str(raised.value)
        detail = json.loads(message.partition(": ")[2])
        assert detail["expected"] == {
            "work": "work",
            "operation": "operation",
            "owner": "owner",
            "attempt": 1,
            "epoch": 1,
            "revision": original.revision,
        }
        assert detail["current"] == {
            **detail["expected"],
            "revision": updated.revision,
            "state": "active",
        }
        assert "token" not in message
