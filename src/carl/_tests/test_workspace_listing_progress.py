"""Workspace listing calls keep progress alive and stop it with the request."""

import sys
import textwrap
from pathlib import Path

import anyio
import pytest
from mcp import Client, StdioServerParameters

from carl import mcp_server
from carl.core.review_errors import ReviewInputError
from carl.core.review_workspace import ListWorkspaceListingsRequest, WorkspaceListingPage
from carl.io.sqlite import Database
from carl.mcp_server import build_server
from carl.review import ReviewApplication

pytestmark = pytest.mark.anyio


@pytest.fixture(params=("trio", "asyncio"))
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


def _page() -> WorkspaceListingPage:
    return WorkspaceListingPage(
        as_of_completion_sequence=1,
        selected_search_run_record_identifier="run",
        included_ancestry_run_count=1,
        older_ancestry_truncated=False,
        examined_candidate_listing_count=17,
        candidate_examination_limit_reached=False,
        listings=(),
        next_cursor="following",
    )


async def _wait_for_count(values: list[tuple[float, float | None, str | None]], count: int) -> None:
    with anyio.fail_after(3):
        while len(values) < count:
            await anyio.sleep(0.005)


async def test_progress_covers_readiness_and_scan_then_reports_completion(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(mcp_server, "_WORKSPACE_LISTING_PROGRESS_INTERVAL_SECONDS", 0.01)
    ready_started, ready_release = anyio.Event(), anyio.Event()
    scan_started, scan_release = anyio.Event(), anyio.Event()
    finished = anyio.Event()
    reports: list[tuple[float, float | None, str | None]] = []

    async def ready() -> None:
        ready_started.set()
        await ready_release.wait()

    async def scan(
        _application: ReviewApplication, request: ListWorkspaceListingsRequest
    ) -> WorkspaceListingPage:
        assert request.workspace_record_identifier == "workspace"
        scan_started.set()
        await scan_release.wait()
        return _page()

    async def report_progress(progress: float, total: float | None, message: str | None) -> None:
        reports.append((progress, total, message))

    monkeypatch.setattr(ReviewApplication, "list_workspace_listings", scan)
    async with Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database:
        application = ReviewApplication(database, tmp_path)
        async with Client(build_server(application, before_tool_call=ready)) as client:

            async def call() -> None:
                result = await client.call_tool(
                    "list_workspace_listings",
                    {"request": {"workspace_record_identifier": "workspace"}},
                    progress_callback=report_progress,
                )
                assert not result.is_error
                finished.set()

            async with anyio.create_task_group() as tasks:
                tasks.start_soon(call)
                with anyio.fail_after(3):
                    await ready_started.wait()
                await _wait_for_count(reports, 3)
                assert not scan_started.is_set()
                ready_release.set()
                with anyio.fail_after(3):
                    await scan_started.wait()
                await _wait_for_count(reports, len(reports) + 2)
                scan_release.set()
                with anyio.fail_after(3):
                    await finished.wait()
            assert reports[0] == (0, None, "Scanning retained workspace listings")
            assert all(total is None for _, total, _ in reports)
            assert [value for value, _, _ in reports] == sorted(value for value, _, _ in reports)
            assert reports[-1][2] == (
                "Examined 17 candidate listings; returned 0; continue with next_cursor"
            )
            count = len(reports)
            await anyio.sleep(0.05)
            assert len(reports) == count
            # Reporting is optional; calls without a progress token still work.
            result = await client.call_tool(
                "list_workspace_listings", {"request": {"workspace_record_identifier": "workspace"}}
            )
            assert not result.is_error and len(reports) == count


async def test_expected_error_stops_progress_without_exception_group(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(mcp_server, "_WORKSPACE_LISTING_PROGRESS_INTERVAL_SECONDS", 0.01)
    reports: list[tuple[float, float | None, str | None]] = []

    async def scan(
        _application: ReviewApplication, _request: ListWorkspaceListingsRequest
    ) -> WorkspaceListingPage:
        await _wait_for_count(reports, 3)
        raise ReviewInputError("Workspace scope is invalid")

    async def report_progress(progress: float, total: float | None, message: str | None) -> None:
        reports.append((progress, total, message))

    monkeypatch.setattr(ReviewApplication, "list_workspace_listings", scan)
    async with (
        Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database,
        Client(build_server(ReviewApplication(database, tmp_path))) as client,
    ):
        result = await client.call_tool(
            "list_workspace_listings",
            {"request": {"workspace_record_identifier": "workspace"}},
            progress_callback=report_progress,
        )
        assert result.is_error
        assert "Workspace scope is invalid" in str(result.content)
        assert "ExceptionGroup" not in str(result.content)
        assert "Examined" not in (reports[-1][2] or "")
        count = len(reports)
        await anyio.sleep(0.05)
        assert len(reports) == count


async def test_client_cancellation_drains_scan_and_heartbeat(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(mcp_server, "_WORKSPACE_LISTING_PROGRESS_INTERVAL_SECONDS", 0.01)
    reports: list[tuple[float, float | None, str | None]] = []
    scan_stopped, call_stopped = anyio.Event(), anyio.Event()

    async def scan(
        _application: ReviewApplication, _request: ListWorkspaceListingsRequest
    ) -> WorkspaceListingPage:
        try:
            await anyio.sleep_forever()
        finally:
            scan_stopped.set()
        raise AssertionError("The cancelled listing scan returned unexpectedly")

    async def report_progress(progress: float, total: float | None, message: str | None) -> None:
        reports.append((progress, total, message))

    monkeypatch.setattr(ReviewApplication, "list_workspace_listings", scan)
    async with (
        Database.managed(tmp_path / "carl.sqlite3", initialize=True) as database,
        Client(build_server(ReviewApplication(database, tmp_path))) as client,
    ):
        with anyio.CancelScope() as call_scope:

            async def cancel_after_progress() -> None:
                await _wait_for_count(reports, 3)
                call_scope.cancel()

            async with anyio.create_task_group() as tasks:
                tasks.start_soon(cancel_after_progress)
                try:
                    await client.call_tool(
                        "list_workspace_listings",
                        {"request": {"workspace_record_identifier": "workspace"}},
                        progress_callback=report_progress,
                    )
                finally:
                    call_stopped.set()
        with anyio.fail_after(3):
            await scan_stopped.wait()
            await call_stopped.wait()
        count = len(reports)
        await anyio.sleep(0.05)
        assert len(reports) == count


async def test_progress_notifications_cross_the_stdio_transport(tmp_path: Path) -> None:
    program = textwrap.dedent(
        """
        import sys
        from pathlib import Path

        import anyio

        from carl import mcp_server
        from carl.core.review_workspace import WorkspaceListingPage
        from carl.io.sqlite import Database
        from carl.review import ReviewApplication

        async def scan(self, request):
            await anyio.sleep(0.05)
            return WorkspaceListingPage(
                as_of_completion_sequence=1,
                selected_search_run_record_identifier="run",
                included_ancestry_run_count=1,
                older_ancestry_truncated=False,
                examined_candidate_listing_count=17,
                candidate_examination_limit_reached=False,
                listings=(),
                next_cursor=None,
            )

        ReviewApplication.list_workspace_listings = scan
        mcp_server._WORKSPACE_LISTING_PROGRESS_INTERVAL_SECONDS = 0.01

        async def main():
            async with Database.managed(Path(sys.argv[1]), initialize=True) as database:
                await mcp_server.build_server(
                    ReviewApplication(database, Path.cwd())
                ).run_stdio_async()

        anyio.run(main, backend="trio")
        """
    )
    reports: list[tuple[float, float | None, str | None]] = []

    async def report_progress(progress: float, total: float | None, message: str | None) -> None:
        reports.append((progress, total, message))

    parameters = StdioServerParameters(
        command=sys.executable,
        args=["-c", program, str(tmp_path / "carl.sqlite3")],
        cwd=Path(__file__).resolve().parents[3],
    )
    async with Client(parameters) as client:
        result = await client.call_tool(
            "list_workspace_listings",
            {"request": {"workspace_record_identifier": "workspace"}},
            progress_callback=report_progress,
        )
        assert not result.is_error
    assert len(reports) >= 3
    assert reports[0] == (0, None, "Scanning retained workspace listings")
    assert reports[-1][2] == "Examined 17 candidate listings; returned 0"
