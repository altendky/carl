"""Known physical children retain execution ownership after parent descriptor close."""

# Inspect private subprocess descriptors and terminate only this test's own process group.
# pyright: reportPrivateUsage=false

import os
import signal
import subprocess
import sys
from contextlib import suppress
from pathlib import Path

import anyio
import pytest

from carl._tests.test_native_builds import _spec, _workflow
from carl._tests.test_native_routing_protocol import _start
from carl._tests.test_wireproxy import _configuration
from carl.core.resources import ResourceRequest
from carl.core.routing import NetworkProvider, WireproxyIdentity
from carl.io.execution_owner import ExecutionOwnerBusy, ExecutionOwnerLease
from carl.io.local_resources import local_execution_resources
from carl.io.native_builds import run_native_build_command
from carl.io.resource_permits import (
    current_resource_manager,
    guarded_process_arguments,
    resource_operation,
)
from carl.io.sqlite import Database
from carl.io.wireproxy import WireproxyProcessManager, render_wireguard_configuration

pytestmark = pytest.mark.anyio


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


def _has_descriptor(process_identifier: int, path: Path) -> bool:
    for descriptor in Path(f"/proc/{process_identifier}/fd").iterdir():
        try:
            target = Path(os.readlink(descriptor))
        except FileNotFoundError:
            # The child can close an unrelated startup descriptor between
            # enumerating its directory and reading that symlink.
            continue
        if target == path:
            return True
    return False


@pytest.mark.parametrize("local", (False, True))
async def test_analysis_supervisor_passes_owner_to_command(tmp_path: Path, local: bool) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        manager = current_resource_manager()
        assert manager is not None
        with manager.acquire_active_pool() as owner:

            @resource_operation("analysis")
            async def capture() -> None:
                argv, descriptors = guarded_process_arguments(
                    (
                        sys.executable,
                        "-c",
                        "import os,sys; os.fstat(int(sys.argv[1])); print('inherited')",
                        str(owner.descriptor),
                    ),
                    5,
                )
                assert owner.descriptor in descriptors
                assert len(descriptors) == (1 if local else 2)
                result = await anyio.run_process(argv, pass_fds=descriptors, start_new_session=True)
                assert result.stdout == b"inherited\n"

            if local:
                async with local_execution_resources((ResourceRequest(name="analysis"),), owner):
                    await capture()
            else:
                await capture()
            async with database._connections.reader() as connection:
                row = await (
                    await connection.execute("SELECT count(*) FROM resource_permits")
                ).fetchone()
                assert row == (0 if local else 1,)


async def test_native_routing_supervisor_and_worker_inherit_owner(tmp_path: Path) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True):
        manager = current_resource_manager()
        assert manager is not None
        with manager.acquire_active_pool() as owner:
            process = await _start(tmp_path)
            try:
                assert process.worker_pid is not None
                assert _has_descriptor(process.pid, owner.lock_path)
                assert _has_descriptor(process.worker_pid, owner.lock_path)
            finally:
                await process.aclose()


async def test_native_build_command_inherits_owner(tmp_path: Path) -> None:
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True):
        manager = current_resource_manager()
        assert manager is not None
        with manager.acquire_active_pool() as owner, _workflow(tmp_path) as workflow:
            spec = _spec(tmp_path)
            # The build path duplicates guards, so identify the inherited owner
            # by its stable lock path rather than its parent descriptor number.
            code = (
                "import os,sys; "
                "fds=os.listdir('/proc/self/fd'); "
                "paths=[]\n"
                "for fd in fds:\n"
                " try: paths.append(os.readlink('/proc/self/fd/'+fd))\n"
                " except FileNotFoundError: pass\n"
                "assert sys.argv[1] in paths; print('owner inherited')"
            )
            spec = spec.model_copy(
                update={"argv": (sys.executable, "-c", code, str(owner.lock_path))}
            )
            capture = await run_native_build_command(spec, workflow_lock_fd=workflow)
            assert capture.result.returncode == 0


async def test_wireproxy_process_inherits_owner(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    binary = tmp_path / "wireproxy"
    binary.write_text("#!/bin/sh\nexec sleep 15\n")
    binary.chmod(0o700)
    runtime = tmp_path / "runtime"
    runtime.mkdir(mode=0o700)

    async def verify(**_kwargs: object) -> None:
        pass

    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True):
        manager = current_resource_manager()
        assert manager is not None
        with manager.acquire_active_pool() as owner:

            async def listening(
                process: anyio.abc.Process, _endpoint: object, *, timeout_seconds: float
            ) -> None:
                assert timeout_seconds > 0
                assert _has_descriptor(process.pid, owner.lock_path)

            monkeypatch.setattr("carl.io.wireproxy._verify_wireproxy", verify)
            monkeypatch.setattr("carl.io.wireproxy._wait_until_listening", listening)
            async with WireproxyProcessManager().open(
                provider=NetworkProvider.PROTON,
                wireproxy=WireproxyIdentity(version="1.1.3", binary_sha256="a" * 64),
                wireproxy_path=binary,
                runtime_directory=runtime,
                device_lock_identity=b"execution-owner",
                render_configuration=lambda port: render_wireguard_configuration(
                    _configuration(), port=port
                ),
                startup_timeout_seconds=2,
                shutdown_timeout_seconds=2,
            ) as opened:
                assert opened.child is not None
                assert _has_descriptor(opened.child.pid, owner.lock_path)


async def test_parent_death_does_not_release_surviving_child_owner(tmp_path: Path) -> None:
    database_path = tmp_path / "carl.sqlite3"
    ready = tmp_path / "child-ready"
    release = tmp_path / "release-child"
    parent_code = """
import subprocess,sys,time
from carl.io.execution_owner import ExecutionOwnerLease
owner=ExecutionOwnerLease.acquire(__import__('pathlib').Path(sys.argv[1]))
code='''import os,sys,time
from pathlib import Path
os.fstat(int(sys.argv[1]))
Path(sys.argv[2]).touch()
deadline=time.monotonic()+15
while not Path(sys.argv[3]).exists() and time.monotonic()<deadline: time.sleep(.01)
'''
child=subprocess.Popen((sys.executable,'-c',code,str(owner.descriptor),sys.argv[2],sys.argv[3]),pass_fds=(owner.descriptor,))
sys.stdin.buffer.read()
"""
    parent = subprocess.Popen(
        (sys.executable, "-c", parent_code, str(database_path), str(ready), str(release)),
        stdin=subprocess.PIPE,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        start_new_session=True,
    )
    try:
        with anyio.fail_after(5):
            while not ready.exists():
                assert parent.poll() is None, (
                    "Private owner fixture exited before its child was ready"
                )
                await anyio.sleep(0.01)
        parent.kill()
        await anyio.to_thread.run_sync(parent.wait)
        with pytest.raises(ExecutionOwnerBusy):
            ExecutionOwnerLease.acquire(database_path)
        release.touch()
        with anyio.fail_after(5):
            while True:
                try:
                    replacement = ExecutionOwnerLease.acquire(database_path)
                    break
                except ExecutionOwnerBusy:
                    await anyio.sleep(0.01)
        replacement.close()
    finally:
        with suppress(ProcessLookupError):
            os.killpg(parent.pid, signal.SIGKILL)
        await anyio.to_thread.run_sync(parent.wait)
        if parent.stdin is not None:
            parent.stdin.close()
        if parent.stderr is not None:
            parent.stderr.close()
