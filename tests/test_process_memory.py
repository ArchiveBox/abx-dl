"""Memory admission observes real native hook processes without replacing hooks."""

import asyncio
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import psutil
from pytest_httpserver import HTTPServer

from abx_dl.catalog import PluginCatalog
from abx_dl.events import ProcessEvent, ProcessStartedEvent, ProcessCompletedEvent
from abx_dl.execution import execute_hook
from abx_dl.orchestrator import create_bus
from abx_dl.services.process_service import ProcessService


def test_memory_guard_includes_uncapped_chrome(tmp_path: Path, httpserver: HTTPServer) -> None:
    httpserver.expect_request("/favicon.ico").respond_with_data("", status=204)
    httpserver.expect_request("/article").respond_with_data(
        "<!doctype html><title>Memory guard article</title><p>Preserved article</p>",
        content_type="text/html",
    )
    # Exercise the real monitor against real Chrome without exhausting the test
    # host: an intentionally oversized reserve makes real available RAM fail
    # the configured threshold. No memory readings or processes are replaced.
    reserve = psutil.virtual_memory().total * 2
    container_limit = Path("/sys/fs/cgroup/memory.max")
    if container_limit.is_file() and container_limit.read_text().strip() != "max":
        # A real Docker memory limit is invisible to psutil's host reading.
        # Exceed that limit rather than host RAM to exercise this boundary too.
        reserve = min(reserve, int(container_limit.read_text()) + 64 * 1024**2)
    environment = {
        **os.environ,
        "CHROME_HEADLESS": "true",
        "CHROME_ISOLATION": "crawl",
        "CHROME_DELAY_AFTER_LOAD": "5",
        "CHROME_MEMORY_LIMIT": "0",
        "MEMORY_MIN_FREE": str(reserve),
    }
    sibling = subprocess.Popen(["sleep", "120"])
    try:
        limited_dir = tmp_path / "limited-chrome"
        limited_dir.mkdir()
        limited = subprocess.run(
            [sys.executable, "-m", "abx_dl", "dl", "--plugins=title", httpserver.url_for("/article")],
            cwd=limited_dir,
            env=environment,
            capture_output=True,
            text=True,
            timeout=90,
        )
        assert limited.returncode != 0, limited.stdout + limited.stderr
        diagnostics = "\n".join(path.read_text() for path in limited_dir.rglob("*.stderr.log"))
        assert "memory headroom" in diagnostics, limited.stdout + limited.stderr + diagnostics
        if reserve < psutil.virtual_memory().available:
            assert "Container memory headroom" in diagnostics
        assert "chrome_launch" in diagnostics
        assert sibling.poll() is None

        normal_dir = tmp_path / "normal-chrome"
        normal_dir.mkdir()
        normal = subprocess.run(
            [sys.executable, "-m", "abx_dl", "dl", "--plugins=title", httpserver.url_for("/article")],
            cwd=normal_dir,
            env={**environment, "MEMORY_MIN_FREE": "0"},
            capture_output=True,
            text=True,
            timeout=90,
        )
        assert normal.returncode == 0, normal.stdout + normal.stderr
        titles = list(normal_dir.rglob("title.txt"))
        assert len(titles) == 1
        assert titles[0].read_text().strip() == "Memory guard article"
        assert sibling.poll() is None
    finally:
        sibling.terminate()
        sibling.wait()


def test_hook_memory_limit_preserves_parent_and_next_capture(tmp_path: Path) -> None:
    hook = PluginCatalog.discover()["parse_txt_urls"].filter_hooks("Snapshot")[0]
    source = tmp_path / "links.txt"
    source.write_text("https://example.com/preserved\n" * 100_000)

    async def run():
        sibling = await asyncio.create_subprocess_exec("sleep", "30")
        bus = create_bus(total_timeout=30, name=f"memory_followup_{tmp_path.name}")
        try:
            failed = await execute_hook(
                hook,
                output_dir=tmp_path / "limited" / hook.plugin_name,
                env={**os.environ, "SNAP_DIR": str(tmp_path / "limited"), "MEMORY_LIMIT": "1"},
                arguments={"url": source.as_uri()},
                bus=bus,
            )
            assert failed.exit_code != 0, failed
            assert failed.status == "failed"
            assert "memory limit exceeded" in failed.stderr
            assert not failed.cancelled
            assert sibling.returncode is None
            source.write_text("https://example.com/preserved\n")
            for overrides in (
                {},
                {"MEMORY_LIMIT": "1", "PARSE_TXT_URLS_MEMORY_LIMIT": "0"},
                {"MEMORY_LIMIT": "1", "PARSE_TXT_URLS_MEMORY_LIMIT": str(2 * 1024**3)},
                {"MEMORY_LIMIT": "0", "MEMORY_MIN_FREE": str(psutil.virtual_memory().total * 2)},
            ):
                succeeded = await execute_hook(
                    hook,
                    output_dir=tmp_path / "normal" / hook.plugin_name,
                    env={**os.environ, "SNAP_DIR": str(tmp_path / "normal"), **overrides},
                    arguments={"url": source.as_uri()},
                    bus=bus,
                )
                assert succeeded.exit_code == 0, succeeded.stderr
                assert sibling.returncode is None
        finally:
            sibling.terminate()
            await sibling.wait()
            await bus.destroy(clear=False)
        return failed

    failed = asyncio.run(run())
    logs = list(Path(failed.output_dir).glob("*.stderr.log"))
    assert len(logs) == 1
    assert "memory limit exceeded" in logs[0].read_text()
    rows = (tmp_path / "normal" / hook.plugin_name / "urls.jsonl").read_text().splitlines()
    assert [json.loads(row)["url"] for row in rows] == ["https://example.com/preserved"]


def test_background_hook_memory_limit_kills_real_downloader_child(tmp_path: Path, httpserver: HTTPServer) -> None:
    wget = shutil.which("wget")
    assert wget, "Real wget must be installed for native subprocess coverage"
    httpserver.expect_request("/large.txt").respond_with_data("saved content\n" * 10_000)
    hook = PluginCatalog.discover()["wget"].filter_hooks("Snapshot")[0]
    bus = create_bus(total_timeout=30, name=f"memory_children_{tmp_path.name}")
    service = ProcessService(bus, emit_jsonl=False, interactive_tty=False)
    children = []

    async def observe_child(event: ProcessStartedEvent) -> None:
        root = psutil.Process(event.pid)
        deadline = asyncio.get_running_loop().time() + 5
        while asyncio.get_running_loop().time() < deadline:
            children[:] = [child for child in root.children(recursive=True) if "wget" in child.name()]
            if children:
                return
            await asyncio.sleep(0.01)
        raise AssertionError("Real wget child did not start")

    bus.on(ProcessStartedEvent, observe_child)

    async def run():
        event = bus.emit(
            ProcessEvent(
                plugin_name=hook.plugin_name,
                hook_name=hook.name,
                hook_path=str(hook.path),
                hook_args=[f"--url={httpserver.url_for('/large.txt')}"],
                is_background=hook.is_background,
                output_dir=str(tmp_path / "wget"),
                env={
                    **os.environ,
                    "SNAP_DIR": str(tmp_path),
                    "MEMORY_LIMIT": "1",
                    "WGET_BINARY": wget,
                    "WGET_ARGS_EXTRA": '["--limit-rate=1024"]',
                    "WGET_WARC_ENABLED": "false",
                },
                timeout=20,
            ),
        )
        await event.now()
        await service.wait_for_background_completions()
        completed = await bus.find(ProcessCompletedEvent, child_of=event, past=True, future=False)
        assert completed is not None
        assert completed.exit_code != 0
        assert "memory limit exceeded" in completed.stderr
        assert children
        for child in children:
            assert not child.is_running() or child.status() == psutil.STATUS_ZOMBIE
        await bus.destroy(clear=False)

    asyncio.run(run())


def test_shared_memory_check_stops_only_the_tree_that_grows(tmp_path: Path) -> None:
    bus = create_bus(total_timeout=30, name=f"memory_shared_{tmp_path.name}")
    service = ProcessService(bus, emit_jsonl=False, interactive_tty=False)
    grow = (
        "import time\ntime.sleep(1.5)\ndata = bytearray(144 * 1024**2)\nfor i in range(0, len(data), 4096): data[i] = 1\ntime.sleep(10)\n"
    )
    loader = (
        f"import subprocess, sys\nchild = subprocess.Popen([sys.executable, '-c', {grow!r}])\nprint(child.pid, flush=True)\nchild.wait()\n"
    )

    async def run() -> None:
        env = {**os.environ, "MEMORY_LIMIT": str(96 * 1024**2)}
        events = [
            bus.emit(
                ProcessEvent(
                    plugin_name="memory_test",
                    hook_name=name,
                    hook_path=sys.executable,
                    hook_args=["-c", program],
                    is_background=False,
                    output_dir=str(tmp_path / name),
                    env=env,
                    timeout=12,
                ),
            )
            for name, program in (
                ("grows", loader),
                ("quiet", "import time; time.sleep(3); print('quiet finished')"),
                ("short", "print('short finished')"),
            )
        ]
        try:
            await asyncio.gather(*(event.now() for event in events))
            completed = [await bus.find(ProcessCompletedEvent, child_of=event, past=True, future=False) for event in events]
            large, quiet, short = completed
            assert large is not None and quiet is not None and short is not None
            assert large.exit_code != 0
            assert "memory limit exceeded" in large.stderr
            assert quiet.exit_code == 0 and "quiet finished" in quiet.stdout
            assert short.exit_code == 0 and "short finished" in short.stdout
            assert not service._memory_checks
            child_pid = int(large.stdout.splitlines()[0])
            try:
                assert psutil.Process(child_pid).status() == psutil.STATUS_ZOMBIE
            except psutil.NoSuchProcess:
                pass
        finally:
            await service.stop()
            await bus.destroy(clear=False)

    asyncio.run(run())


def test_concurrent_snapshots_keep_their_own_memory_results(tmp_path: Path) -> None:
    hook = PluginCatalog.discover()["parse_txt_urls"].filter_hooks("Snapshot")[0]
    source = tmp_path / "links.txt"
    url = "https://www.wikipedia.org/"
    source.write_text(f"{url}\n" * 100_000)

    async def capture(number: int) -> None:
        root = tmp_path / str(number)
        bus = create_bus(total_timeout=30, name=f"memory_concurrent_{number}")
        try:
            result = await execute_hook(
                hook,
                output_dir=root / hook.plugin_name,
                env={**os.environ, "SNAP_DIR": str(root), "MEMORY_LIMIT": "1" if number % 2 else str(2 * 1024**3)},
                arguments={"url": source.as_uri()},
                bus=bus,
            )
            if number % 2:
                assert result.exit_code != 0
                assert "memory limit exceeded" in result.stderr
            else:
                assert result.exit_code == 0, result.stderr
                lines = (root / hook.plugin_name / "urls.jsonl").read_text().splitlines()
                assert [json.loads(line)["url"] for line in lines] == [url]
        finally:
            await bus.destroy()

    async def run() -> None:
        # Separate buses run the same hook, but only half should be stopped.
        await asyncio.gather(*(capture(i) for i in range(4)))

    asyncio.run(run())
