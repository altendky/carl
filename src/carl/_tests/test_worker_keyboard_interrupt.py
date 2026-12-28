"""SIGINT reaches worker checkpoints without becoming a serialization failure."""

import json
import subprocess
import sys
import textwrap

import pytest


@pytest.mark.parametrize("command", ("work", "monitor"))
def test_worker_interrupt_during_serialization_cleans_up_without_terminal_failure(
    command: str,
) -> None:
    # Isolate the real signal from pytest. Trigger SIGINT inside a synchronous
    # field serializer, precisely where unrestricted delivery can be converted
    # into PydanticSerializationError and mistaken for a terminal work failure.
    program = textwrap.dedent(
        """
        import json
        import os
        import signal
        import sys
        from contextlib import asynccontextmanager
        from types import SimpleNamespace

        import anyio
        from pydantic import BaseModel, field_serializer

        from carl import cli

        events = []

        class InterruptingPayload(BaseModel):
            value: int = 1

            @field_serializer("value")
            def serialize(self, value):
                os.kill(os.getpid(), signal.SIGINT)
                return value

        async def worker(*args):
            try:
                assert InterruptingPayload().model_dump_json() == '{"value":1}'
                events.append("serialized")
                await anyio.lowlevel.checkpoint()
                raise AssertionError("SIGINT did not reach the checkpoint")
            except Exception:
                events.append("terminal_failure")
                raise
            finally:
                events.append("worker_cleanup")

        @asynccontextmanager
        async def database(*args, **kwargs):
            try:
                yield object()
            finally:
                events.append("database_cleanup")

        @asynccontextmanager
        async def pool(*args):
            await worker()
            yield

        if sys.argv[1] == "work":
            cli.work_forever = worker
            cli.work()
        else:
            cli.Database = SimpleNamespace(managed=database)
            cli.managed_worker_pool = pool
            cli.monitor(work=True)
        print(json.dumps(events))
        """
    )
    completed = subprocess.run(
        [sys.executable, "-c", program, command],
        capture_output=True,
        text=True,
        timeout=20,
        check=False,
    )
    assert completed.returncode == 0, completed.stderr
    assert completed.stderr == ""
    expected = ["serialized", "worker_cleanup"]
    if command == "monitor":
        expected.append("database_cleanup")
    assert json.loads(completed.stdout) == expected
