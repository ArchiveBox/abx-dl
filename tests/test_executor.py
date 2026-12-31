import asyncio
from datetime import datetime
import hashlib
import json
import logging
import os
import signal
import shutil
import sys
import threading
from pathlib import Path
from uuid import uuid4

import pytest
from abxbus import BaseEvent

from abx_dl.config import GlobalConfig, RuntimeConfig, get_explicit_user_env, get_initial_env, get_required_binary_requests
from abx_dl.events import (
    ArchiveResultEvent,
    CrawlAbortEvent,
    CrawlCleanupEvent,
    CrawlCompletedEvent,
    CrawlEvent,
    CrawlSetupEvent,
    CrawlStartEvent,
    MachineEvent,
    ProcessCompletedEvent,
    ProcessEvent,
    ProcessKillEvent,
    ProcessStartedEvent,
    ProcessStderrEvent,
    ProcessStdoutEvent,
    SnapshotCleanupEvent,
    SnapshotCompletedEvent,
    SnapshotDiscoveredEvent,
    SnapshotEvent,
)
from abx_dl.execution import build_hook_args, execute_hook, iter_plugin_command
from abx_dl.catalog import PluginCatalog, PluginConfigResolver
from abx_dl.models import Hook, PluginCommand, Snapshot
from abx_dl.orchestrator import create_bus, download as execute_download, install_plugins, parse_input
from abx_dl.process_utils import validate_pid_file
from abx_dl.services.archive_result_service import ArchiveResultService
from abx_dl.services.binary_service import PluginBinaryEnvService
from abx_dl.services.base import wait_for_process_ready
from abx_dl.services.crawl_service import CrawlService
from abx_dl.services.crawl_lifecycle_service import SnapshotAttemptError
from abx_dl.services.process_service import ProcessService, _process_command
from abx_dl.services.snapshot_service import SnapshotService, _matches_input_url, _read_input_urls
from abxpkg.binary_service import BinaryEvent, BinaryRequestEvent, BinaryService
from pytest_httpserver import HTTPServer
from werkzeug import Response


def test_build_hook_args_uses_standalone_cli_contract():
    assert build_hook_args({"url": "https://example.com", "depth": 2, "enabled": True, "skip": False}) == [
        "--url=https://example.com",
        "--depth=2",
        "--enabled",
    ]


@pytest.mark.parametrize("capture_bus", [False, True])
def test_execute_hook_runs_without_application_framework(tmp_path, caplog, capture_bus):
    script = tmp_path / "on_Snapshot__10_example.py"
    script.write_text('#!/bin/sh\nprintf \'{"type":"ArchiveResult","status":"succeeded"}\\n\'\n')
    script.chmod(0o755)
    hook = Hook(
        name=script.name,
        event="SnapshotEvent",
        plugin_name="example",
        path=script,
        order=10,
        is_background=False,
    )

    bus = None
    if capture_bus:
        bus = create_bus(total_timeout=60.0, name=f"standalone_hook_{tmp_path.name}")
        ArchiveResultService(bus, emit_jsonl=False, catalog=PluginCatalog({}))

    completed = asyncio.run(
        execute_hook(
            hook,
            output_dir=tmp_path / "output",
            env={"PATH": os.environ["PATH"]},
            arguments={"url": "https://example.com"},
            bus=bus,
        ),
    )

    assert completed.exit_code == 0
    assert '"status":"succeeded"' in completed.stdout
    records = [json.loads(line) for line in (tmp_path / "index.jsonl").read_text().splitlines()]
    assert [record["type"] for record in records] == ["Process"]
    assert not [record for record in caplog.records if record.levelno >= logging.ERROR]


def test_index_append_never_blocks_the_event_loop(tmp_path):
    """A slow index.jsonl append must not stall every other hook's work.

    On a remote mount, opening and appending to the snapshot's index.jsonl can
    wait seconds behind sibling plugin-dir mkdirs. The runner's event loop is
    shared by all hooks' readiness, output and completion, so the append has to
    happen off it. A FIFO in place of the index blocks the open for real until
    a reader appears, which happens only after the loop proved it stayed live.
    """
    hook = PluginCatalog.discover()["parse_txt_urls"].filter_hooks("Snapshot")[0]
    source = tmp_path / "input.txt"
    source.write_text("https://example.com/discovered\n")
    index_path = tmp_path / "snapshot" / "index.jsonl"
    index_path.parent.mkdir()
    os.mkfifo(index_path)
    index_lines: list[bytes] = []

    def read_index_after_blocking() -> None:
        with index_path.open("rb") as index_file:
            index_lines.extend(index_file.read().splitlines())

    reader = threading.Timer(1.5, read_index_after_blocking)

    async def run() -> tuple[ProcessCompletedEvent, float]:
        loop = asyncio.get_running_loop()
        hook_task = asyncio.create_task(
            execute_hook(
                hook,
                output_dir=index_path.parent / hook.plugin_name,
                env={**os.environ, "SNAP_DIR": str(index_path.parent)},
                arguments={"url": source.as_uri()},
            ),
        )
        reader.start()
        longest_tick = 0.0
        last_tick = loop.time()
        while not hook_task.done():
            await asyncio.sleep(0.01)
            longest_tick = max(longest_tick, loop.time() - last_tick)
            last_tick = loop.time()
        return await hook_task, longest_tick

    try:
        completed, longest_tick = asyncio.run(run())
    finally:
        reader.cancel()
        reader.join()

    assert completed.exit_code == 0, completed.stderr
    # The append waited ~1.5s for its reader; the loop never did.
    assert longest_tick < 0.5
    assert [json.loads(line)["hook_name"] for line in index_lines] == [hook.name]

    records = [json.loads(line) for line in (index_path.parent / hook.plugin_name / "urls.jsonl").read_text().splitlines()]
    assert [record["url"] for record in records] == ["https://example.com/discovered"]


def test_silent_hook_completion_is_not_delayed_by_output_polling(tmp_path, httpserver: HTTPServer):
    """Real parsers wait for HTTP bodies long enough to enter idle backoff.

    Staggered response completion covers the polling interval. The parser writes
    urls.jsonl before emitting its result and shutting down Python. Measure from
    the last observation of the live child so interpreter shutdown isn't counted
    as a delay in the runner.
    """
    hook = PluginCatalog.discover()["parse_txt_urls"].filter_hooks("Snapshot")[0]
    responses = [
        _streaming_http_response(httpserver, f"/slow-{index}.txt", payload=b"https://example.com/discovered\n") for index in range(5)
    ]

    async def run() -> list[tuple[ProcessCompletedEvent, float]]:
        async def parse(index, response):
            url, started, release = response
            snapshot_dir = tmp_path / f"snapshot-{index}"
            bus = create_bus(total_timeout=60.0, name=f"silent_hook_{index}_{tmp_path.name}")
            task = asyncio.create_task(
                execute_hook(
                    hook,
                    bus=bus,
                    output_dir=snapshot_dir / hook.plugin_name,
                    env={**os.environ, "SNAP_DIR": str(snapshot_dir)},
                    arguments={"url": url},
                ),
            )
            try:
                while not started.is_set():
                    assert not task.done(), (await task).stderr
                    await asyncio.sleep(0.01)
                await asyncio.sleep(2 + index / 10)
                child = await bus.find(ProcessStartedEvent, past=True, future=False)
                assert isinstance(child, ProcessStartedEvent) and child.pid > 0
                last_alive = datetime.now().timestamp()
                assert _pid_is_alive(child.pid)
            finally:
                release.set()
            # Sample independently of the runner's output and wait tasks.
            # Timestamp before probing so the interval includes the full delay.
            while not task.done():
                await asyncio.sleep(0.01)
                sampled_at = datetime.now().timestamp()
                if not _pid_is_alive(child.pid):
                    break
                last_alive = sampled_at
            completed = await task
            assert completed.pid == child.pid and not _pid_is_alive(child.pid)
            return completed, last_alive

        tasks = [parse(index, response) for index, response in enumerate(responses)]
        return await asyncio.gather(*tasks)

    delays = []
    for completed, last_alive in asyncio.run(run()):
        assert completed.exit_code == 0, completed.stderr
        output = Path(completed.output_dir) / "urls.jsonl"
        records = [json.loads(line) for line in output.read_text().splitlines()]
        assert [record["url"] for record in records] == ["https://example.com/discovered"]
        assert any(json.loads(line).get("status") == "succeeded" for line in completed.stdout.splitlines() if line.startswith("{"))
        delays.append(datetime.fromisoformat(completed.end_ts).timestamp() - last_alive)
    assert len(delays) == 5 and min(delays) >= 0, delays
    assert max(delays) < 0.2, delays


def test_execute_hook_reuses_one_process_service_per_bus(tmp_path):
    counter = tmp_path / "runs.txt"
    script = tmp_path / "on_Snapshot__10_example.py"
    script.write_text(f"#!/bin/sh\nprintf 'run\\n' >> '{counter}'\n")
    script.chmod(0o755)
    hook = Hook(
        name=script.name,
        event="SnapshotEvent",
        plugin_name="example",
        path=script,
        order=10,
        is_background=False,
    )

    async def run_twice() -> None:
        bus = create_bus(total_timeout=5, name=f"execute_hook_reuse_{uuid4().hex[:8]}")
        for index in range(2):
            await execute_hook(
                hook,
                output_dir=tmp_path / f"output-{index}",
                env={"PATH": os.environ["PATH"]},
                bus=bus,
            )
        await bus.wait_until_idle()

    asyncio.run(run_twice())

    assert counter.read_text().splitlines() == ["run", "run"]


def test_iter_plugin_command_returns_stdout_and_accepts_stdin(tmp_path):
    script = tmp_path / "command.sh"
    script.write_text('#!/bin/sh\nprintf "%s\\n" "$@"\nwhile IFS= read -r line; do printf "stdin:%s\\n" "$line"; done\n')
    script.chmod(0o755)
    command = PluginCommand(
        name="example",
        plugin_name="example",
        path=script,
        args=["fixed"],
    )

    lines = list(
        iter_plugin_command(
            command,
            arguments={"query": "needle", "deep": True, "disabled": False},
            stdin=["one", "two"],
            env={"PATH": os.environ["PATH"]},
            timeout=5,
        ),
    )

    assert lines == ["fixed", "--query=needle", "--deep", "stdin:one", "stdin:two"]


def _binary_extra_context(
    *,
    plugin_name: str,
    hook_name: str = "",
    output_dir: str = "",
    binary_id: str = "",
    machine_id: str = "",
) -> dict[str, str]:
    return {
        "plugin_name": plugin_name,
        "hook_name": hook_name,
        "output_dir": output_dir,
        "binary_id": binary_id,
        "machine_id": machine_id,
    }


async def _download(
    url,
    catalog,
    output_dir,
    selected_plugins=None,
    config_overrides=None,
    *,
    derived_config_overrides=None,
    dry_run=False,
    **kwargs,
):
    catalog = catalog if isinstance(catalog, PluginCatalog) else PluginCatalog(dict(catalog))
    selected = catalog.select(selected_plugins if selected_plugins is not None else list(catalog))
    config = {**get_explicit_user_env(), **dict(config_overrides or {})}
    if dry_run:
        config["DRY_RUN"] = True
    return await execute_download(
        url,
        selected,
        output_dir,
        config=config,
        derived_config=derived_config_overrides,
        **kwargs,
    )


def _run_download(*args, **kwargs):
    url = args[0] if args else kwargs.pop("url")
    plugins = args[1] if len(args) > 1 else kwargs.pop("catalog")
    output_dir = args[2] if len(args) > 2 else kwargs.pop("output_dir")
    positional = args[3:]
    selected_plugins = positional[0] if positional else kwargs.pop("selected_plugins", None)
    config_overrides = positional[1] if len(positional) > 1 else kwargs.pop("config_overrides", None)
    derived_config_overrides = kwargs.pop("derived_config_overrides", None)
    dry_run = kwargs.pop("dry_run", False)
    bus = kwargs.get("bus")
    if bus is None:
        bus = create_bus(total_timeout=120.0, name=f"test_executor_download_{uuid4().hex[:8]}")
        kwargs["bus"] = bus
    results = []

    async def on_ArchiveResultEvent(event: ArchiveResultEvent) -> None:
        if event.snapshot_id:
            results.append(event)

    bus.on(ArchiveResultEvent, on_ArchiveResultEvent)

    async def run() -> None:
        try:
            await _download(
                url,
                plugins,
                output_dir,
                selected_plugins,
                config_overrides,
                derived_config_overrides=derived_config_overrides,
                dry_run=dry_run,
                **kwargs,
            )
        finally:
            await bus.wait_until_idle()

    asyncio.run(run())
    return results


async def _install_plugins(catalog: PluginCatalog, config: dict, output_dir: Path) -> None:
    install_bus = create_bus(total_timeout=300.0, name=f"test_crawl_setup_install_{uuid4().hex[:8]}")
    try:
        await install_plugins(catalog, config=config, output_dir=output_dir, emit_jsonl=False, bus=install_bus)
    finally:
        await install_bus.destroy(clear=False)


async def _run_crawl_setup_hooks(
    *,
    bus,
    catalog: PluginCatalog,
    url: str,
    output_dir: Path,
    config_overrides=None,
) -> tuple[CrawlEvent, Snapshot]:
    """Attach only the plugin crawl-hook suite and emit its setup phase."""
    config = {**get_explicit_user_env(), **dict(config_overrides or {}), "ABX_RUNTIME": "abx-dl"}
    await _install_plugins(catalog, config, output_dir)
    snapshot = Snapshot(url=url)
    PluginBinaryEnvService(bus, catalog=catalog)
    BinaryService(bus, auto_install=True)
    ProcessService(bus, emit_jsonl=False, interactive_tty=False)
    CrawlService(bus, url=url, snapshot=snapshot, output_dir=output_dir, catalog=catalog)
    await bus.emit(MachineEvent(config=config, config_type="user")).now()
    crawl_event = CrawlEvent(url=url, snapshot_id=snapshot.id, output_dir=str(output_dir))
    await bus.emit(crawl_event).now()
    setup_event = bus.emit(
        CrawlSetupEvent(
            url=url,
            snapshot_id=snapshot.id,
            output_dir=str(output_dir),
            event_parent_id=crawl_event.event_id,
        ),
    )
    await setup_event.now()
    await setup_event.wait()
    await setup_event.event_results_list()
    return crawl_event, snapshot


def test_process_command_executes_hooks_through_declared_shebang(tmp_path: Path) -> None:
    hook_path = tmp_path / "on_Snapshot__57_mercury.py"
    hook_path.write_text("print('ok')\n", encoding="utf-8")
    event = ProcessEvent(
        plugin_name="mercury",
        hook_name=hook_path.name,
        hook_path=str(hook_path),
        hook_args=["--url=https://example.com"],
        is_background=False,
        output_dir=str(tmp_path / "mercury"),
        env={"PYTHON3_BINARY": sys.executable},
        timeout=5,
    )

    assert _process_command(event) == [str(hook_path), "--url=https://example.com"]

    node_hook_path = tmp_path / "on_CrawlSetup__90_chrome_launch.daemon.bg.js"
    node_event = event.model_copy(
        update={
            "hook_path": str(node_hook_path),
            "hook_name": node_hook_path.name,
            "env": {"NODE_BINARY": "/opt/abx/node"},
        },
    )

    assert _process_command(node_event) == [str(node_hook_path), "--url=https://example.com"]


def test_runtime_setup_hooks_run_before_dependent_extractors() -> None:
    plugins = PluginCatalog.discover().select(["archivewebpage"])
    setup_hooks = [
        (plugin.name, hook.name)
        for plugin, hook in sorted(
            ((plugin, hook) for plugin in plugins.values() for hook in plugin.filter_hooks("CrawlSetup")),
            key=lambda item: item[1].sort_key,
        )
    ]

    assert setup_hooks.index(("archivewebpage", "on_CrawlSetup__80_archivewebpage_prepare")) < setup_hooks.index(
        ("chrome", "on_CrawlSetup__90_chrome_launch.daemon.bg"),
    )

    snapshot_hooks = [
        (plugin.name, hook.name)
        for plugin, hook in sorted(
            ((plugin, hook) for plugin in PluginCatalog.discover().values() for hook in plugin.filter_hooks("Snapshot")),
            key=lambda item: item[1].sort_key,
        )
    ]
    # Archive.org only needs the URL, so its remote wait overlaps browser setup.
    # Browser-dependent extractors must still follow launch, tab, and recording.
    assert snapshot_hooks[:4] == [
        ("archivedotorg", "on_Snapshot__00_archivedotorg.finite.bg"),
        ("chrome", "on_Snapshot__00_chrome_launch.daemon.bg"),
        ("chrome", "on_Snapshot__01_chrome_tab.daemon.bg"),
        ("chrome_screencast", "on_Snapshot__02_chrome_screencast.daemon.bg"),
    ]


def _pid_is_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def _resolve_real_wget_binary(tmp_path: Path) -> BinaryEvent:
    plugins = PluginCatalog.discover()
    selected = plugins.select(["wget"])
    bus = create_bus(total_timeout=30.0, name=f"resolve_real_wget_binary_{tmp_path.name}")
    PluginBinaryEnvService(bus, catalog=selected)
    BinaryService(bus, auto_install=True)
    ProcessService(bus, emit_jsonl=False, interactive_tty=False)
    installed_events: list[BinaryEvent] = []

    async def on_BinaryEvent(event: BinaryEvent) -> None:
        installed_events.append(event)

    bus.on(BinaryEvent, on_BinaryEvent)

    async def run() -> None:
        await bus.emit(MachineEvent(config=get_initial_env(), config_type="user")).now()
        await bus.emit(
            BinaryRequestEvent(
                name="wget",
                binproviders="env,apt,brew",
                extra_context=_binary_extra_context(plugin_name="wget", output_dir=str(tmp_path / "resolve-wget")),
            ),
        ).now()
        await bus.wait_until_idle()

    asyncio.run(run())

    return next(event for event in reversed(installed_events) if event.name == "wget")


def _streaming_http_response(
    httpserver: HTTPServer,
    path: str,
    *,
    payload: bytes = b"complete\n",
) -> tuple[str, threading.Event, threading.Event]:
    response_started = threading.Event()
    release_response = threading.Event()

    def stream_response(_request) -> Response:
        def body():
            response_started.set()
            yield b"ready\n"
            release_response.wait()
            yield payload

        return Response(body(), content_type="text/plain")

    httpserver.expect_request(path).respond_with_handler(stream_response)
    return httpserver.url_for(path), response_started, release_response


def _real_hook_path(plugin_name: str, hook_name: str) -> str:
    plugin = PluginCatalog.discover()[plugin_name]
    hook = next(hook for hook in plugin.hooks if hook.name == hook_name)
    assert hook.path.is_file()
    return str(hook.path)


def _runtime_config(**user_config) -> RuntimeConfig:
    return RuntimeConfig(user=GlobalConfig(**user_config), derived={})


def test_binary_installed_event_preserves_child_provider_metadata(tmp_path: Path) -> None:
    plugins = PluginCatalog.discover()
    selected = plugins.select(["wget"])
    bus = create_bus(total_timeout=30.0, name=f"binary_installed_metadata_{tmp_path.name}")
    PluginBinaryEnvService(bus, catalog=selected)
    BinaryService(bus, auto_install=True)
    ProcessService(bus, emit_jsonl=False, interactive_tty=False)
    installed_events: list[BinaryEvent] = []

    async def on_BinaryEvent(event: BinaryEvent) -> None:
        installed_events.append(event)

    bus.on(BinaryEvent, on_BinaryEvent)

    async def run() -> None:
        await bus.emit(MachineEvent(config=get_initial_env(), config_type="user")).now()
        await bus.emit(
            BinaryRequestEvent(
                name="wget",
                binproviders="env,apt,brew",
                extra_context=_binary_extra_context(plugin_name="wget", output_dir=str(tmp_path / "run")),
            ),
        ).now()
        await bus.wait_until_idle()

    asyncio.run(run())

    wget_events = [event for event in installed_events if event.name == "wget"]
    assert wget_events
    assert all(event.extra_context.get("plugin_name") == "wget" for event in wget_events)
    assert all(event.binproviders == "env,apt,brew" for event in wget_events)
    assert all(event.binprovider == "env" for event in wget_events)
    assert all("binary_id" in event.extra_context for event in wget_events)


def test_binary_installed_event_uses_machine_config_seeded_from_persistent_config(tmp_path: Path) -> None:
    from abx_dl.config import set_user_config

    plugins = PluginCatalog.discover()
    resolved_binary = _resolve_real_wget_binary(tmp_path)
    set_user_config(PluginConfigResolver(plugins), WGET_BINARY=resolved_binary.abspath)

    async def run() -> list[BinaryEvent]:
        bus = create_bus(total_timeout=10.0, name=f"machine_config_seeded_{tmp_path.name}")
        PluginBinaryEnvService(bus, catalog=PluginCatalog({"wget": plugins["wget"]}))
        BinaryService(bus, auto_install=True)
        installed_events: list[BinaryEvent] = []

        async def on_BinaryEvent(event: BinaryEvent) -> None:
            installed_events.append(event)

        bus.on(BinaryEvent, on_BinaryEvent)
        try:
            await bus.emit(MachineEvent(config=get_initial_env(), config_type="user")).now()
            await bus.emit(
                BinaryRequestEvent(
                    name=resolved_binary.abspath,
                    binproviders="env,apt,brew",
                    extra_context=_binary_extra_context(plugin_name="wget", output_dir="."),
                ),
            ).now()
            await bus.wait_until_idle()
            return installed_events
        finally:
            await bus.wait_until_idle()

    wget_events = [event for event in asyncio.run(run()) if event.name == resolved_binary.abspath]
    assert wget_events
    assert wget_events[-1].abspath == resolved_binary.abspath
    assert wget_events[-1].binproviders == "env,apt,brew"


def test_binary_installed_event_resolves_config_backed_command_name(tmp_path: Path) -> None:
    resolved_binary = _resolve_real_wget_binary(tmp_path)
    plugins = PluginCatalog.discover()

    async def run() -> list[BinaryEvent]:
        bus = create_bus(total_timeout=10.0, name=f"config_backed_command_{tmp_path.name}")
        PluginBinaryEnvService(bus, catalog=PluginCatalog({"wget": plugins["wget"]}))
        BinaryService(bus, auto_install=True)
        installed_events: list[BinaryEvent] = []

        async def on_BinaryEvent(event: BinaryEvent) -> None:
            installed_events.append(event)

        bus.on(BinaryEvent, on_BinaryEvent)
        try:
            await bus.emit(MachineEvent(config=get_initial_env(), config_type="user")).now()
            await bus.emit(MachineEvent(config={"WGET_BINARY": resolved_binary.abspath}, config_type="derived")).now()
            await bus.emit(
                BinaryRequestEvent(
                    name="wget",
                    binproviders="env,apt,brew",
                    extra_context=_binary_extra_context(plugin_name="wget", output_dir="."),
                ),
            ).now()
            await bus.wait_until_idle()
            return installed_events
        finally:
            await bus.wait_until_idle()

    wget_events = [event for event in asyncio.run(run()) if event.name == "wget"]
    assert wget_events
    assert wget_events[-1].abspath == resolved_binary.abspath
    assert wget_events[-1].version
    assert wget_events[-1].binprovider == "env"


def test_binary_installed_event_uses_user_absolute_path_for_real_plugin(tmp_path: Path) -> None:
    resolved_binary = _resolve_real_wget_binary(tmp_path)
    plugins = PluginCatalog.discover()

    async def run() -> list[BinaryEvent]:
        bus = create_bus(total_timeout=10.0, name=f"user_absolute_path_{tmp_path.name}")
        PluginBinaryEnvService(bus, catalog=PluginCatalog({"wget": plugins["wget"]}))
        BinaryService(bus, auto_install=True)
        installed_events: list[BinaryEvent] = []

        async def on_BinaryEvent(event: BinaryEvent) -> None:
            installed_events.append(event)

        bus.on(BinaryEvent, on_BinaryEvent)
        try:
            await bus.emit(MachineEvent(config={"WGET_BINARY": resolved_binary.abspath}, config_type="user")).now()
            await bus.emit(
                BinaryRequestEvent(
                    name=resolved_binary.abspath,
                    binproviders="env,apt,brew",
                    extra_context=_binary_extra_context(plugin_name="wget", output_dir="."),
                ),
            ).now()
            await bus.wait_until_idle()
            return installed_events
        finally:
            await bus.wait_until_idle()

    wget_events = [event for event in asyncio.run(run()) if event.name == resolved_binary.abspath]
    assert wget_events
    assert wget_events[-1].abspath == resolved_binary.abspath
    assert wget_events[-1].version
    assert wget_events[-1].binprovider == "env"


def test_binary_installed_event_validates_real_plugin_derived_paths_through_abxpkg(tmp_path: Path) -> None:
    resolved_binary = _resolve_real_wget_binary(tmp_path)
    plugins = PluginCatalog.discover()

    async def run() -> list[BinaryEvent]:
        bus = create_bus(total_timeout=10.0, name=f"reuses_cached_paths_{tmp_path.name}")
        PluginBinaryEnvService(bus, catalog=PluginCatalog({"wget": plugins["wget"]}))
        BinaryService(bus, auto_install=True)
        installed_events: list[BinaryEvent] = []

        async def on_BinaryEvent(event: BinaryEvent) -> None:
            installed_events.append(event)

        bus.on(BinaryEvent, on_BinaryEvent)
        try:
            await bus.emit(MachineEvent(config=get_initial_env(), config_type="user")).now()
            await bus.emit(MachineEvent(config={"WGET_BINARY": resolved_binary.abspath}, config_type="derived")).now()
            await bus.emit(
                BinaryRequestEvent(
                    name="wget",
                    binproviders="env,apt,brew",
                    extra_context=_binary_extra_context(plugin_name="wget", output_dir="."),
                ),
            ).now()
            await bus.wait_until_idle()
            return installed_events
        finally:
            await bus.wait_until_idle()

    wget_events = [event for event in asyncio.run(run()) if event.name == "wget"]
    assert wget_events
    assert wget_events[-1].abspath == resolved_binary.abspath
    assert wget_events[-1].version
    assert wget_events[-1].binprovider == "env"


def test_binary_event_validates_derived_config_binary_through_abxpkg_resolution(tmp_path: Path) -> None:
    resolved_binary = _resolve_real_wget_binary(tmp_path)
    plugins = PluginCatalog.discover()
    selected = plugins.select(["wget"])
    bus = create_bus(total_timeout=60.0, name=f"cached_binary_before_provider_{tmp_path.name}")
    PluginBinaryEnvService(bus, catalog=selected)
    BinaryService(bus, auto_install=True)
    ProcessService(bus, emit_jsonl=False, interactive_tty=False)
    installed_events: list[BinaryEvent] = []
    process_events: list[ProcessEvent] = []

    async def on_BinaryEvent(event: BinaryEvent) -> None:
        installed_events.append(event)

    async def on_ProcessEvent(event: ProcessEvent) -> None:
        process_events.append(event)

    bus.on(BinaryEvent, on_BinaryEvent)
    bus.on(ProcessEvent, on_ProcessEvent)

    async def run() -> None:
        await bus.emit(MachineEvent(config=get_initial_env(), config_type="user")).now()
        await bus.emit(MachineEvent(config={"WGET_BINARY": resolved_binary.abspath}, config_type="derived")).now()
        await bus.emit(
            BinaryRequestEvent(
                name="wget",
                binproviders="env,apt,brew",
                extra_context=_binary_extra_context(plugin_name="wget", output_dir=str(tmp_path / "run")),
            ),
        ).now()
        await bus.wait_until_idle()

    asyncio.run(run())

    wget_events = [event for event in installed_events if event.name == "wget"]
    assert wget_events
    assert wget_events[-1].abspath == resolved_binary.abspath
    assert wget_events[-1].version
    assert wget_events[-1].binprovider == "env"


def test_required_binary_requests_preserve_extra_config_fields() -> None:
    plugins = PluginCatalog.discover()
    plugin = plugins["papersdl"]

    requests = get_required_binary_requests(
        plugin,
        plugin.config.required_binaries,
        overrides=get_initial_env(),
        derived_overrides={},
        run_output_dir=Path.cwd(),
    )

    papersdl_request = next(request for request in requests if request["name"] == "papers-dl")
    assert papersdl_request["postinstall_scripts"] is True
    install_args = papersdl_request["overrides"]["uv"]["install_args"]
    assert install_args[:3] == [
        "--no-deps",
        "--only-binary=PyMuPDF",
        "papers-dl==0.0.25",
    ]
    assert "aiohttp==3.14.5" in install_args
    assert Path(papersdl_request["overrides"]["uv"]["install_root"]) == (
        Path(os.environ["ABXPKG_LIB_DIR"]) / "uv" / "packages" / "papers-dl"
    )

    sonic_plugin = PluginCatalog.discover(runtime="archivebox")["search_backend_sonic"]
    sonic_request = get_required_binary_requests(
        sonic_plugin,
        sonic_plugin.config.required_binaries,
        overrides=get_initial_env(),
        derived_overrides={},
        run_output_dir=Path.cwd(),
    )[0]
    install_script = sonic_request["overrides"]["bash"]["install"]
    assert "{'x86_64', 'amd64'}" in install_script
    assert "{'User-Agent': 'abxpkg sonic bootstrap/1.10.2'}" in install_script


def test_binary_service_stops_after_successful_provider_result(tmp_path: Path) -> None:
    bus = create_bus(total_timeout=30.0, name=f"binary_provider_result_{tmp_path.name}")
    PluginBinaryEnvService(bus, catalog=PluginCatalog({}))
    BinaryService(bus, auto_install=True)
    ProcessService(bus, emit_jsonl=False, interactive_tty=False)
    process_events: list[ProcessEvent] = []
    binary_events: list[BinaryEvent] = []

    async def on_ProcessEvent(event: ProcessEvent) -> None:
        process_events.append(event)

    async def on_BinaryEvent(event: BinaryEvent) -> None:
        binary_events.append(event)

    bus.on(ProcessEvent, on_ProcessEvent)
    bus.on(BinaryEvent, on_BinaryEvent)

    async def run() -> None:
        await bus.emit(MachineEvent(config=get_initial_env(), config_type="user")).now()
        request = bus.emit(
            BinaryRequestEvent(
                name="python3",
                binproviders="env,apt,brew",
                extra_context=_binary_extra_context(plugin_name="python", output_dir=str(tmp_path / "run")),
            ),
        )
        await request.now(first_result=True)
        assert await request.event_result() is not None
        await bus.wait_until_idle()

    asyncio.run(run())

    assert process_events == []
    python_events = [event for event in binary_events if event.name == "python3"]
    assert python_events
    assert python_events[-1].binprovider == "env"
    assert Path(python_events[-1].abspath).samefile(sys.executable)


def test_binary_service_concurrent_real_requests_preserve_env_projection(tmp_path: Path) -> None:
    async def run() -> list[BinaryEvent]:
        bus = create_bus(total_timeout=10.0, name=f"binary_install_lock_{tmp_path.name}")
        BinaryService(bus, auto_install=True)
        binary_events: list[BinaryEvent] = []

        async def on_BinaryEvent(event: BinaryEvent) -> None:
            binary_events.append(event)

        bus.on(BinaryEvent, on_BinaryEvent)
        lib_dir = tmp_path / "lib"
        await bus.emit(MachineEvent(config={**get_initial_env(), "ABXPKG_LIB_DIR": str(lib_dir)}, config_type="user")).now()
        await asyncio.gather(
            bus.emit(
                BinaryRequestEvent(
                    name="wget",
                    binproviders="env",
                    lib_dir=lib_dir,
                    extra_context=_binary_extra_context(plugin_name="wget", output_dir=str(tmp_path / "wget")),
                ),
            ).now(),
            bus.emit(
                BinaryRequestEvent(
                    name="node",
                    binproviders="env",
                    lib_dir=lib_dir,
                    extra_context=_binary_extra_context(plugin_name="node", output_dir=str(tmp_path / "node")),
                ),
            ).now(),
        )
        await bus.wait_until_idle()
        return binary_events

    binary_events = asyncio.run(run())
    resolved = {event.name: event for event in binary_events if event.name in {"wget", "node"}}
    assert set(resolved) == {"wget", "node"}
    for name, event in resolved.items():
        binary_path = Path(event.abspath)
        assert event.binprovider == "env"
        assert event.version
        assert binary_path == tmp_path / "lib" / "env" / "bin" / name
        assert binary_path.is_symlink()


def test_binary_event_ignores_unknown_request_plugin_when_projecting_config(tmp_path: Path) -> None:
    async def run() -> list[BinaryEvent]:
        bus = create_bus(total_timeout=10.0, name=f"unknown_binary_request_plugin_{tmp_path.name}")
        PluginBinaryEnvService(bus, catalog=PluginCatalog({}))
        BinaryService(bus, auto_install=True)
        installed_events: list[BinaryEvent] = []

        async def on_BinaryEvent(event: BinaryEvent) -> None:
            installed_events.append(event)

        bus.on(BinaryEvent, on_BinaryEvent)
        try:
            await bus.emit(MachineEvent(config=get_initial_env(), config_type="user")).now()
            binary_id = str(uuid4())
            machine_id = str(uuid4())
            await bus.emit(
                BinaryRequestEvent(
                    name=sys.executable,
                    binproviders="env",
                    extra_context=_binary_extra_context(
                        plugin_name="archivebox",
                        hook_name="install:archivebox",
                        output_dir=str(tmp_path / "run"),
                        binary_id=binary_id,
                        machine_id=machine_id,
                    ),
                ),
            ).now()
            await bus.emit(
                BinaryEvent(
                    name=sys.executable,
                    abspath=sys.executable,
                    binproviders="env",
                    binprovider="env",
                    extra_context=_binary_extra_context(
                        plugin_name="archivebox",
                        hook_name="install:archivebox",
                        binary_id=binary_id,
                        machine_id=machine_id,
                    ),
                ),
            ).now()
            await bus.wait_until_idle()
            return installed_events
        finally:
            await bus.wait_until_idle()

    installed_events = asyncio.run(run())
    assert installed_events
    assert installed_events[-1].abspath == sys.executable
    assert installed_events[-1].extra_context.get("plugin_name") == "archivebox"


def test_binary_event_delegates_stale_cached_config_binary_to_abxpkg_resolution(tmp_path: Path) -> None:
    managed_lib_dir = tmp_path / "lib"
    stale_binary = managed_lib_dir / "pip" / "venv" / "bin" / "wget"
    plugins = PluginCatalog.discover()
    selected = plugins.select(["wget"])
    bus = create_bus(total_timeout=60.0, name=f"stale_cached_binary_{tmp_path.name}")
    PluginBinaryEnvService(bus, catalog=selected)
    BinaryService(bus, auto_install=True)
    ProcessService(bus, emit_jsonl=False, interactive_tty=False)
    installed_events: list[BinaryEvent] = []
    process_events: list[ProcessEvent] = []

    async def on_BinaryEvent(event: BinaryEvent) -> None:
        installed_events.append(event)

    async def on_ProcessEvent(event: ProcessEvent) -> None:
        process_events.append(event)

    bus.on(BinaryEvent, on_BinaryEvent)
    bus.on(ProcessEvent, on_ProcessEvent)

    async def run() -> None:
        await bus.emit(
            MachineEvent(
                config={
                    **get_initial_env(),
                    "ABXPKG_LIB_DIR": str(managed_lib_dir),
                },
                config_type="user",
            ),
        ).now()
        await bus.emit(MachineEvent(config={"WGET_BINARY": str(stale_binary)}, config_type="derived")).now()
        await bus.emit(
            BinaryRequestEvent(
                name="wget",
                binproviders="env,apt,brew",
                extra_context=_binary_extra_context(plugin_name="wget", output_dir=str(tmp_path / "run")),
            ),
        ).now()
        await bus.wait_until_idle()

    asyncio.run(run())

    wget_events = [event for event in installed_events if event.name == "wget"]
    assert wget_events
    assert wget_events[-1].binprovider == "env"
    assert Path(wget_events[-1].abspath).name == "wget"
    assert process_events == []
    derived_update = next(
        event
        for event in reversed(asyncio.run(bus.filter(MachineEvent, past=True)))
        if event.config_type == "derived" and event.key == "config/WGET_BINARY" and event.method == "update" and event.value
    )
    assert Path(str(derived_update.value)).name == "wget"


def test_binary_event_preserves_missing_user_binary_abspath_override(tmp_path: Path) -> None:
    broken_binary = tmp_path / "broken" / "wget"
    assert not broken_binary.exists()
    assert shutil.which("wget") is not None
    selected = PluginCatalog.discover().select(["wget"])
    bus = create_bus(total_timeout=60.0, name=f"user_abspath_override_{tmp_path.name}")
    PluginBinaryEnvService(bus, catalog=selected)
    BinaryService(bus, auto_install=True)
    ProcessService(bus, emit_jsonl=False, interactive_tty=False)
    installed_events: list[BinaryEvent] = []
    process_events: list[ProcessEvent] = []
    bus.on(BinaryEvent, lambda event: installed_events.append(event))
    bus.on(ProcessEvent, lambda event: process_events.append(event))

    async def run() -> None:
        await bus.emit(MachineEvent(config={"WGET_BINARY": str(broken_binary)}, config_type="user")).now()
        request = bus.emit(
            BinaryRequestEvent(
                name=str(broken_binary),
                binproviders="env,apt,brew",
                extra_context=_binary_extra_context(plugin_name="wget", output_dir=str(tmp_path / "run")),
            ),
        )
        await request.now()
        await bus.wait_until_idle()
        assert request.name == str(broken_binary)

    asyncio.run(run())
    assert installed_events == []
    assert process_events == []


def test_papers_download_starts_after_dom_before_article_parsing(tmp_path: Path) -> None:
    catalog = PluginCatalog.discover()
    output_dir = tmp_path / "capture"
    bus = create_bus(total_timeout=120.0, name=f"papers_article_overlap_{tmp_path.name}")
    lifecycle: list[tuple[str, str]] = []
    dom_at_papers_start: list[str] = []

    async def on_ProcessStartedEvent(event: ProcessStartedEvent) -> None:
        lifecycle.append(("started", event.plugin_name))
        if event.plugin_name == "papersdl":
            dom_at_papers_start.append((output_dir / "dom/output.html").read_text())

    async def on_ProcessCompletedEvent(event: ProcessCompletedEvent) -> None:
        lifecycle.append(("completed", event.plugin_name))

    bus.on(ProcessStartedEvent, on_ProcessStartedEvent)
    bus.on(ProcessCompletedEvent, on_ProcessCompletedEvent)
    results = _run_download(
        "https://huggingface.co/papers/1706.03762",
        catalog,
        output_dir,
        selected_plugins=["dom", "papersdl", "readability"],
        config_overrides={"TIMEOUT": 120},
        bus=bus,
        emit_jsonl=False,
        interactive_tty=False,
    )
    for plugin in ("dom", "papersdl", "readability"):
        result = next(result for result in results if result.plugin == plugin)
        assert result.status == "succeeded", result
    assert (output_dir / "readability/content.html").is_file()
    pdfs = list((output_dir / "papersdl").glob("*.pdf"))
    assert len(pdfs) == 1
    assert pdfs[0].read_bytes().startswith(b"%PDF-")
    assert pdfs[0].stat().st_size > 1_000_000
    assert len(dom_at_papers_start) == 1
    assert "1706.03762" in dom_at_papers_start[0]
    assert lifecycle.index(("completed", "dom")) < lifecycle.index(("started", "papersdl"))
    assert lifecycle.index(("started", "papersdl")) < lifecycle.index(("started", "readability"))


@pytest.mark.parametrize("enabled", [True, False])
def test_readability_keeps_images_completed_after_live_dom_hooks(tmp_path: Path, enabled: bool) -> None:
    """Article rendering consumes finished responses, without closing live DOM hooks early."""
    release_image = threading.Event()
    image_loaded = threading.Event()
    image = b'<svg xmlns="http://www.w3.org/2000/svg" width="100" height="100"><rect width="100" height="100" fill="red"/></svg>'

    def image_body():
        yield image[:30]
        assert release_image.wait(30)
        yield image[30:]

    output_dir = tmp_path / "capture"
    lifecycle: list[tuple[str, str]] = []
    cleanup_events: list[SnapshotCleanupEvent] = []
    bus = create_bus(total_timeout=120.0, name=f"article_image_consumer_{tmp_path.name}")

    async def on_ProcessStartedEvent(event: ProcessStartedEvent) -> None:
        lifecycle.append(("started", event.plugin_name))

    async def on_ProcessCompletedEvent(event: ProcessCompletedEvent) -> None:
        lifecycle.append(("completed", event.plugin_name))
        if event.plugin_name == "parse_dom_outlinks":
            release_image.set()
            # Releasing the origin does not mean Chrome has received the body.
            # Complete the real browser load before permitting cleanup; open
            # response streams deliberately do not hold snapshot shutdown open.
            assert await asyncio.to_thread(image_loaded.wait, 30)

    bus.on(ProcessStartedEvent, on_ProcessStartedEvent)
    bus.on(ProcessCompletedEvent, on_ProcessCompletedEvent)
    bus.on(SnapshotCleanupEvent, lambda event: cleanup_events.append(event))
    with HTTPServer(threaded=True) as server:

        def acknowledge_image(request):
            image_loaded.set()
            return Response(status=204)

        server.expect_request("/image-loaded").respond_with_handler(acknowledge_image)
        server.expect_request("/image.svg").respond_with_response(Response(image_body(), content_type="image/svg+xml"))
        paragraphs = (
            "<p>Archived articles must retain their photographs after all captured responses finish saving. This paragraph supplies real article content for Mozilla Readability extraction.</p>"
            * 12
        )
        server.expect_request("/").respond_with_data(
            f"""<!doctype html><title>Preserved article image</title><article><h1>Preserved article image</h1>{paragraphs}<img src="/image.svg" alt="Captured red square" onload="fetch('/image-loaded')"><a href="/related">Related article</a></article>""",
            content_type="text/html",
        )
        try:
            results = _run_download(
                server.url_for("/"),
                PluginCatalog.discover(),
                output_dir,
                selected_plugins=["dom", "responses", "readability", "parse_dom_outlinks"],
                config_overrides={"TIMEOUT": 30, "CHROME_WAIT_FOR": "domcontentloaded", "READABILITY_ENABLED": enabled},
                bus=bus,
                emit_jsonl=False,
                interactive_tty=False,
            )
        finally:
            release_image.set()
    for plugin in ("dom", "responses", "parse_dom_outlinks"):
        assert next(result for result in results if result.plugin == plugin).status == "succeeded"
    assert (output_dir / "parse_dom_outlinks/urls.jsonl").stat().st_size > 0
    if not enabled:
        assert ("started", "readability") not in lifecycle
        assert not (output_dir / "readability/content.html").exists()
        assert len(cleanup_events) == 1
        assert cleanup_events[0].finalize_snapshot is True
        return
    assert next(result for result in results if result.plugin == "readability").status == "succeeded"
    content = (output_dir / "readability/content.html").read_text()
    assert 'alt="Captured red square"' in content
    # Readability links to the retained response body so the article also
    # renders on peers where the local URL aliases aren't uploaded.
    images = list((output_dir / "responses/image").rglob("*.svg"))
    assert len(images) == 1
    assert images[0].is_symlink()
    body = images[0].resolve(strict=True)
    assert body.parent == (output_dir / "responses/all").resolve()
    assert f'src="../responses/all/{body.name}"' in content
    assert body.read_bytes() == image
    assert lifecycle.index(("completed", "parse_dom_outlinks")) < lifecycle.index(("started", "readability"))
    assert lifecycle.index(("completed", "responses")) < lifecycle.index(("started", "readability"))


@pytest.mark.parametrize("parser", ["opendataloader", "liteparse"])
def test_pdf_parsers_consume_completed_background_downloads(tmp_path: Path, parser: str) -> None:
    output_dir = tmp_path / "capture"
    bus = create_bus(total_timeout=180.0, name=f"papers_pdf_consumer_{tmp_path.name}")
    lifecycle: list[tuple[str, str]] = []

    async def on_ProcessStartedEvent(event: ProcessStartedEvent) -> None:
        lifecycle.append(("started", event.plugin_name))

    async def on_ProcessCompletedEvent(event: ProcessCompletedEvent) -> None:
        lifecycle.append(("completed", event.plugin_name))

    bus.on(ProcessStartedEvent, on_ProcessStartedEvent)
    bus.on(ProcessCompletedEvent, on_ProcessCompletedEvent)
    results = _run_download(
        "https://huggingface.co/papers/1706.03762",
        PluginCatalog.discover(),
        output_dir,
        selected_plugins=["dom", "papersdl", "parse_dom_outlinks", parser, "hashes"],
        config_overrides={"TIMEOUT": 120, f"{parser.upper()}_ENABLED": True},
        bus=bus,
        emit_jsonl=False,
        interactive_tty=False,
    )
    for plugin in ("dom", "papersdl", "parse_dom_outlinks", parser, "hashes"):
        result = next(result for result in results if result.plugin == plugin)
        assert result.status == "succeeded", result
    # Live DOM extraction must finish before final-file consumers close the
    # snapshot tab; the PDF consumer must see the completed background output.
    assert lifecycle.index(("completed", "parse_dom_outlinks")) < lifecycle.index(("started", parser))
    assert lifecycle.index(("completed", "papersdl")) < lifecycle.index(("started", parser))
    pdfs = list((output_dir / "papersdl").glob("*.pdf"))
    assert len(pdfs) == 1
    assert pdfs[0].read_bytes().startswith(b"%PDF-")
    texts = list((output_dir / parser).rglob("*.txt"))
    assert texts
    text = " ".join(" ".join(path.read_text() for path in texts).lower().split())
    assert "attention is all you need" in text
    assert "vaswani" in text
    assert (output_dir / "parse_dom_outlinks/urls.jsonl").stat().st_size > 0
    manifest = json.loads((output_dir / "hashes/hashes.json").read_text())
    hashes = {item["path"]: item["hash"] for item in manifest["files"]}
    for path in [*pdfs, *texts]:
        assert hashes[str(path.relative_to(output_dir))] == hashlib.sha256(path.read_bytes()).hexdigest()


def test_download_creates_default_persona_dir(tmp_path: Path) -> None:
    personas_dir = Path(os.environ["PERSONAS_DIR"])

    assert not (personas_dir / "Default").exists()

    _run_download("https://example.com", {}, tmp_path / "run", auto_install=True)

    assert (personas_dir / "Default").is_dir()


def test_plugin_directory_failure_preserves_other_hooks_and_hashes(tmp_path: Path) -> None:
    source = tmp_path / "source.html"
    source.write_text('<a href="https://archivebox.io/tests/">ArchiveBox test</a>')
    output_dir = tmp_path / "run"
    output_dir.mkdir()
    blocked = output_dir / "parse_html_urls"
    blocked.write_bytes(b"existing output must survive")
    selected = PluginCatalog.discover().select(["parse_html_urls", "parse_txt_urls", "hashes"])

    bus = create_bus(total_timeout=120.0, name=f"preparation_failure_{tmp_path.name}")
    results: list[ArchiveResultEvent] = []
    bus.on(ArchiveResultEvent, lambda event: results.append(event))
    with pytest.raises(SnapshotAttemptError, match="1 snapshot attempt\\(s\\) failed"):
        _run_download(source.as_uri(), selected, output_dir, auto_install=True, bus=bus)

    failed = next(result for result in results if result.plugin == "parse_html_urls")
    assert failed.status == "failed"
    assert "FileExistsError" in failed.error
    assert blocked.read_bytes() == b"existing output must survive"
    indexed = [json.loads(line) for line in (output_dir / "index.jsonl").read_text().splitlines()]
    process = next(row for row in indexed if row.get("type") == "Process" and row.get("plugin") == "parse_html_urls")
    assert "pid" not in process
    assert process["exit_code"] == -1
    assert process["status"] == "failed"
    assert next(result for result in results if result.plugin == "parse_txt_urls").status == "succeeded"
    records = [json.loads(line) for line in (output_dir / "parse_txt_urls/urls.jsonl").read_text().splitlines()]
    assert [record["url"] for record in records] == ["https://archivebox.io/tests/"]
    assert next(result for result in results if result.plugin == "hashes").status == "succeeded"
    manifest = json.loads((output_dir / "hashes/hashes.json").read_text())
    hashes = {item["path"]: item["hash"] for item in manifest["files"]}
    assert hashes["parse_txt_urls/urls.jsonl"] == hashlib.sha256((output_dir / "parse_txt_urls/urls.jsonl").read_bytes()).hexdigest()


def test_download_sets_plugin_specific_binary_env_from_binary_default(tmp_path: Path) -> None:
    plugins = PluginCatalog.discover()
    selected = plugins.select(["wget"])
    bus = create_bus(total_timeout=120.0, name=f"real_wget_binary_env_{tmp_path.name}")
    snapshot_processes: list[ProcessEvent] = []

    async def on_ProcessEvent(event: ProcessEvent) -> None:
        if event.plugin_name == "wget" and event.hook_name == "on_Snapshot__35_wget.finite.bg":
            snapshot_processes.append(event)

    bus.on(ProcessEvent, on_ProcessEvent)
    _run_download(
        "https://archivebox.io/tests/",
        selected,
        tmp_path / "run",
        auto_install=True,
        bus=bus,
    )

    assert snapshot_processes
    assert Path(snapshot_processes[-1].env["WGET_BINARY"]).name == "wget"


def test_snapshot_background_only_hook_finishes_before_cleanup_without_filename_special_case(tmp_path: Path) -> None:
    plugins = PluginCatalog.discover()
    selected = plugins.select(["wget"])
    bus = create_bus(total_timeout=120.0, name=f"real_wget_background_cleanup_{tmp_path.name}")
    completed_processes: list[ProcessCompletedEvent] = []

    async def on_ProcessCompletedEvent(event: ProcessCompletedEvent) -> None:
        if event.plugin_name == "wget" and event.hook_name == "on_Snapshot__35_wget.finite.bg":
            completed_processes.append(event)

    bus.on(ProcessCompletedEvent, on_ProcessCompletedEvent)
    results = _run_download(
        "https://archivebox.io/tests/",
        selected,
        tmp_path / "run",
        auto_install=True,
        emit_jsonl=False,
        bus=bus,
    )

    result = next(r for r in results if r.plugin == "wget")
    assert result.hook_name == "on_Snapshot__35_wget.finite.bg"
    assert result.status == "succeeded"
    assert result.output_str == "wget/archivebox.io/tests/index.html"
    assert completed_processes
    assert completed_processes[-1].status == "succeeded"
    assert completed_processes[-1].exit_code == 0
    assert "ArchiveResult" in completed_processes[-1].stdout
    assert "ArchiveResult" not in completed_processes[-1].stderr
    assert (tmp_path / "run" / "wget" / "archivebox.io" / "tests" / "index.html").exists()
    assert not list((tmp_path / "run" / "wget").glob("*.pid"))


def test_timed_out_wget_preserves_original_stderr(tmp_path: Path, httpserver: HTTPServer) -> None:
    release = threading.Event()

    def response_body():
        yield b"<!doctype html><title>Unfinished transfer</title>"
        release.wait(15)

    httpserver.expect_request("/unfinished").respond_with_handler(
        lambda _request: Response(response_body(), content_type="text/html"),
    )
    output = tmp_path / "run"
    wget = shutil.which("wget")
    assert wget is not None

    async def run() -> ProcessCompletedEvent:
        bus = create_bus(total_timeout=30, name=f"wget_timeout_{tmp_path.name}")
        ProcessService(bus, emit_jsonl=False, interactive_tty=False)
        emitted = bus.emit(
            ProcessEvent(
                plugin_name="wget",
                hook_name="wget",
                hook_path=wget,
                hook_args=["--tries=1", "--timeout=10", httpserver.url_for("/unfinished")],
                is_background=False,
                output_dir=str(output / "wget"),
                env=dict(os.environ),
                timeout=5,
            ),
        )
        await emitted.now()
        completed = await bus.find(ProcessCompletedEvent, child_of=emitted, past=True, future=True)
        assert completed is not None
        return completed

    try:
        completed = asyncio.run(run())
    finally:
        release.set()
    records = [json.loads(line) for line in (output / "index.jsonl").read_text().splitlines()]
    process = next(row for row in reversed(records) if row.get("type") == "Process" and row.get("exit_code") == -1)
    stderr_files = list((output / "wget").glob("*.stderr.log"))
    assert len(stderr_files) == 1
    original = stderr_files[0].read_text()
    assert "/unfinished" in original
    assert completed.exit_code == -1
    assert original in completed.stderr
    assert original in process["stderr"]
    assert "Hook timed out after 5 seconds" in process["stderr"]


def test_real_js_snapshot_hook_replays_early_sigterm_to_late_cleanup_handler(tmp_path: Path, httpserver: HTTPServer) -> None:
    release_response = threading.Event()

    def response_body():
        # Hold the real HTTP response until cleanup: a fast public website can
        # finish before SIGTERM and legitimately produce an HTML result.
        assert release_response.wait(60.0)
        yield b"<!doctype html><title>Cleanup test</title>"

    httpserver.expect_request("/pending-response").respond_with_handler(
        lambda _request: Response(response_body(), content_type="text/html"),
    )
    plugin = PluginCatalog.discover()["staticfile"]
    chrome = PluginCatalog.discover()["chrome"]
    selected = {chrome.name: chrome, plugin.name: plugin}
    hook = plugin.hooks[0]
    navigate_hook = next(hook for hook in chrome.filter_hooks("Snapshot") if not hook.is_background)
    bus = create_bus(total_timeout=120.0, name=f"real_js_early_sigterm_{tmp_path.name}")
    output_dir = tmp_path / "run"

    async def run() -> ProcessCompletedEvent | None:
        download_task = asyncio.create_task(
            _download(
                httpserver.url_for("/pending-response"),
                selected,
                output_dir,
                selected_plugins=list(selected),
                auto_install=True,
                emit_jsonl=False,
                interactive_tty=False,
                bus=bus,
            ),
        )
        ready = await bus.find(
            ProcessStdoutEvent,
            past=True,
            future=60.0,
            plugin_name=plugin.name,
            hook_name=hook.name,
            where=lambda event: (
                event.line.startswith("{")
                and json.loads(event.line) == {"type": "Process", "status": "ready", "output_str": "staticfile listener attached"}
            ),
        )
        assert isinstance(ready, ProcessStdoutEvent)
        # The hook-ready waiter above and SnapshotService both resume from the
        # same stdout event. Wait until the next foreground hook is published
        # so scheduler order cannot make cleanup misclassify this as a
        # background-only snapshot and intentionally await its natural result.
        foreground = await bus.find(
            ProcessEvent,
            past=True,
            future=60.0,
            plugin_name=chrome.name,
            hook_name=navigate_hook.name,
        )
        assert isinstance(foreground, ProcessEvent)
        snapshot_event = await bus.find(SnapshotEvent, past=True, future=False)
        assert isinstance(snapshot_event, SnapshotEvent)
        crawl = await bus.find(CrawlEvent, past=True, future=False)
        assert isinstance(crawl, CrawlEvent)
        await bus.emit(
            SnapshotCleanupEvent(
                url=snapshot_event.url,
                snapshot_id=snapshot_event.snapshot_id,
                output_dir=snapshot_event.output_dir,
                event_parent_id=snapshot_event.event_id,
            ),
        ).now()
        await bus.emit(CrawlAbortEvent(event_parent_id=crawl.event_id)).now()
        await download_task
        completed = await bus.find(
            ProcessCompletedEvent,
            past=True,
            future=False,
            plugin_name=plugin.name,
            hook_name=hook.name,
        )
        await bus.wait_until_idle()
        return completed if isinstance(completed, ProcessCompletedEvent) else None

    try:
        completed = asyncio.run(run())
    finally:
        release_response.set()
    assert isinstance(completed, ProcessCompletedEvent)
    assert completed.status == "succeeded", (completed.exit_code, completed.stdout, completed.stderr)
    assert completed.exit_code == 0
    records = [json.loads(line) for line in completed.stdout.splitlines() if line.startswith("{")]
    ready, result = records
    assert ready == {"type": "Process", "status": "ready", "output_str": "staticfile listener attached"}
    assert result["type"] == "ArchiveResult"
    assert result["plugin"] == "staticfile"
    # Cleanup before a main response is an empty optional result, not a
    # static-file download failure. The cleanup handler must still emit it.
    assert result["status"] == "noresults"
    assert result["output_str"] == "No main response captured"
    assert "Received SIGTERM, emitting final results" in completed.stderr
    assert not list((tmp_path / "run" / plugin.name).glob(f"{hook.name}.*.pid"))


def test_snapshot_service_emits_background_process_without_extra_wait(tmp_path: Path) -> None:
    plugin = PluginCatalog.discover()["wget"]
    bus = create_bus(total_timeout=120.0, name=f"make_hook_handler_background_{tmp_path.name}")
    started_processes: list[ProcessStartedEvent] = []
    process_events: list[ProcessEvent] = []

    async def on_ProcessEvent(event: ProcessEvent) -> None:
        if event.plugin_name == "wget":
            process_events.append(event)

    async def on_ProcessStartedEvent(event: ProcessStartedEvent) -> None:
        if event.plugin_name == "wget":
            started_processes.append(event)

    bus.on(ProcessEvent, on_ProcessEvent)
    bus.on(ProcessStartedEvent, on_ProcessStartedEvent)
    results = _run_download(
        "https://archivebox.io/tests/",
        {plugin.name: plugin},
        tmp_path / "run",
        auto_install=True,
        emit_jsonl=False,
        bus=bus,
    )

    result = next(result for result in results if result.plugin == "wget")
    assert result.status == "succeeded"
    assert len(started_processes) == 1
    assert len(process_events) == 1
    assert process_events[0].is_background is True
    assert process_events[0].event_blocks_parent_completion is False
    assert process_events[0].event_timeout is None
    assert process_events[0].event_handler_timeout is None


def test_download_preserves_plugin_timeout_when_global_timeout_is_only_a_default(tmp_path: Path) -> None:
    plugin = PluginCatalog.discover()["claudecodecleanup"]
    bus = create_bus(total_timeout=300.0, name=f"plugin_default_timeout_{tmp_path.name}")
    process_events: list[ProcessEvent] = []

    async def on_ProcessEvent(event: ProcessEvent) -> None:
        if event.plugin_name == plugin.name:
            process_events.append(event)

    bus.on(ProcessEvent, on_ProcessEvent)
    _run_download(
        "https://example.com",
        PluginCatalog.discover(),
        tmp_path / "run",
        selected_plugins=[plugin.name],
        config_overrides={"CLAUDECODECLEANUP_ENABLED": True},
        auto_install=False,
        emit_jsonl=False,
        bus=bus,
    )

    assert len(process_events) == 1
    assert process_events[0].timeout == 180
    assert process_events[0].event_handler_timeout == 210.0


@pytest.mark.parametrize("plugin_name", ["claudecodecleanup", "hashes", "opendataloader", "liteparse"])
def test_download_does_not_spawn_disabled_plugin_hooks(tmp_path: Path, plugin_name: str) -> None:
    plugin = PluginCatalog.discover()[plugin_name]
    bus = create_bus(total_timeout=30.0, name=f"disabled_plugin_{tmp_path.name}")
    process_events: list[ProcessEvent] = []
    cleanup_events: list[SnapshotCleanupEvent] = []
    bus.on(ProcessEvent, lambda event: process_events.append(event))
    bus.on(SnapshotCleanupEvent, lambda event: cleanup_events.append(event))

    _run_download(
        "https://example.com",
        PluginCatalog.discover(),
        tmp_path / "run",
        selected_plugins=[plugin.name],
        config_overrides={plugin.enabled_key: False},
        auto_install=False,
        emit_jsonl=False,
        bus=bus,
    )

    assert process_events == []
    assert len(cleanup_events) == 1
    assert cleanup_events[0].finalize_snapshot is True


@pytest.mark.parametrize("observer", [False, True])
def test_snapshot_service_selected_hooks_by_plugin_runs_only_named_hooks(tmp_path: Path, observer: bool) -> None:
    catalog = PluginCatalog.discover().select(["chrome", "twocaptcha"])
    plugin = catalog["chrome"]
    selected_hook = next(hook for hook in plugin.hooks if hook.name == "on_Snapshot__30_chrome_navigate")
    selected: dict[str, set[str] | None] = {plugin.name: {selected_hook.name}}
    if observer:
        selected["twocaptcha"] = {"on_Snapshot__14_twocaptcha.daemon.bg"}
    bus = create_bus(total_timeout=20.0, name=f"selected_snapshot_hooks_{tmp_path.name}")
    ProcessService(bus, emit_jsonl=False, interactive_tty=False)
    snapshot = Snapshot(url="https://www.djangoproject.com/start/", id="snap-123")
    SnapshotService(
        bus,
        url=snapshot.url,
        snapshot=snapshot,
        output_dir=tmp_path / "run",
        catalog=catalog,
        config=_runtime_config(CHROME_TIMEOUT=5, TWOCAPTCHA_API_KEY=""),
        snapshot_phase_timeout=5.0,
        selected_hooks_by_plugin=selected,
    )

    async def run() -> tuple[list[ProcessEvent], dict[str, ProcessCompletedEvent]]:
        # Both scripts declare the Chrome dependencies. This test dispatches a
        # snapshot directly, bypassing the usual crawl setup installation.
        await _install_plugins(catalog.select([plugin.name]), get_explicit_user_env(), tmp_path / "run")
        await bus.emit(MachineEvent(config={"CHROME_TIMEOUT": 5}, config_type="user")).now()
        crawl_start_event = CrawlStartEvent(url=snapshot.url, snapshot_id=snapshot.id, output_dir=str(tmp_path / "run"))
        root_event = SnapshotEvent(
            url=snapshot.url,
            snapshot_id=snapshot.id,
            output_dir=str(tmp_path / "run"),
            event_parent_id=crawl_start_event.event_id,
        )
        await bus.emit(crawl_start_event).now()
        await bus.emit(root_event).now()
        await bus.wait_until_idle()
        await root_event.event_results_list()
        started = await bus.filter(ProcessEvent, child_of=root_event, past=True, future=False)
        completed = await bus.filter(ProcessCompletedEvent, child_of=root_event, past=True, future=False)
        return started, {event.hook_name: event for event in completed}

    process_events, completed = asyncio.run(run())
    process_events.sort(key=lambda event: event.event_created_at)
    expected = ["on_Snapshot__14_twocaptcha.daemon.bg", selected_hook.name] if observer else [selected_hook.name]
    assert [event.hook_name for event in process_events] == expected
    assert process_events[-1].timeout == (95 if observer else 5)
    assert process_events[-1].env["CHROME_TIMEOUT"] == "5"
    assert {event.hook_name for event in process_events}.isdisjoint(hook.name for hook in plugin.hooks if hook != selected_hook)

    # A process can start and exit in the shebang before reaching either hook.
    # Navigation runs without a browser because session setup was excluded.
    assert set(completed) == set(expected)
    navigation = completed[selected_hook.name]
    assert navigation.exit_code == 1
    assert navigation.stdout, navigation.stderr
    assert "No Chrome session found" in json.loads(navigation.stdout)["output_str"]
    if observer:
        daemon = completed["on_Snapshot__14_twocaptcha.daemon.bg"]
        assert daemon.exit_code == 0
        result = json.loads(daemon.stdout)
        assert result["status"] == "skipped"
        assert result["output_str"] == "TWOCAPTCHA_API_KEY=None"


@pytest.mark.parametrize("disabled", [{"PARSE_RSS_URLS_ENABLED": False}, {"USE_PARSE_RSS_URLS": "false"}])
def test_snapshot_creates_runnable_plugin_output_dirs_before_first_hook_finishes(
    tmp_path: Path,
    httpserver: HTTPServer,
    disabled: dict[str, bool | str],
) -> None:
    httpserver.expect_request("/no-links").respond_with_data("No links here.", content_type="text/plain")
    output_dir = tmp_path / "capture"
    selected_plugins = ["parse_html_urls", "parse_txt_urls", "parse_rss_urls", "parse_jsonl_urls"]
    bus = create_bus(total_timeout=60.0, name=f"snapshot_output_dirs_{tmp_path.name}")
    dirs_while_first_hook_queued: list[set[str]] = []

    async def on_ProcessEvent(event: ProcessEvent) -> None:
        if event.plugin_name != "parse_html_urls":
            return
        # Hooks run serially, so the last hook cannot create its own directory
        # while the first hook's event is still being handled.
        for _ in range(200):
            if (output_dir / "parse_jsonl_urls").is_dir():
                break
            await asyncio.sleep(0.05)
        dirs_while_first_hook_queued.append({path.name for path in output_dir.iterdir() if path.is_dir()})

    bus.on(ProcessEvent, on_ProcessEvent)
    results = _run_download(
        httpserver.url_for("/no-links"),
        PluginCatalog.discover(),
        output_dir,
        selected_plugins=selected_plugins,
        config_overrides=disabled,
        emit_jsonl=False,
        interactive_tty=False,
        bus=bus,
    )

    assert dirs_while_first_hook_queued == [{"parse_html_urls", "parse_txt_urls", "parse_jsonl_urls"}]
    assert {result.plugin: result.status for result in results} == {
        "parse_html_urls": "noresults",
        "parse_txt_urls": "noresults",
        "parse_jsonl_urls": "noresults",
    }
    # Unused pre-created directories are still removed at snapshot completion.
    assert not [path for path in output_dir.iterdir() if path.is_dir()]


def test_snapshot_service_repins_snapshot_persona_after_global_config_merge(tmp_path: Path) -> None:
    bus = create_bus(total_timeout=30.0, name=f"snapshot_chrome_env_{tmp_path.name}")
    output_dir = tmp_path / "archive" / "users" / "system" / "snapshots" / "20260603" / "example.com" / "current"
    stale_dir = tmp_path / "archive" / "users" / "system" / "snapshots" / "20260603" / "example.com" / "stale"
    plugin = PluginCatalog.discover()["chrome"]
    real_hook = next(hook for hook in plugin.hooks if hook.name == "on_Snapshot__30_chrome_navigate")
    snapshot = Snapshot(url="https://example.com", id="snap-current")
    ProcessService(bus, emit_jsonl=False, interactive_tty=False)
    SnapshotService(
        bus,
        url=snapshot.url,
        snapshot=snapshot,
        output_dir=output_dir,
        catalog=PluginCatalog({plugin.name: plugin}),
        config=_runtime_config(
            ABX_RUNTIME="archivebox",
            CHROME_ISOLATION="snapshot",
            CHROME_TIMEOUT=10,
            ACTIVE_PERSONA="Default",
            CHROME_USER_DATA_DIR=stale_dir / ".persona" / "Default" / "chrome_profile",
            CHROME_DOWNLOADS_DIR=stale_dir / ".persona" / "Default" / "chrome_downloads",
        ),
        snapshot_phase_timeout=10.0,
        selected_hooks_by_plugin={plugin.name: {real_hook.name}},
    )

    async def run() -> ProcessEvent | None:
        await bus.emit(
            MachineEvent(
                config={
                    "ABX_RUNTIME": "archivebox",
                    "CHROME_ISOLATION": "snapshot",
                    "CHROME_TIMEOUT": "10",
                    "ACTIVE_PERSONA": "Default",
                    "CHROME_USER_DATA_DIR": str(stale_dir / ".persona" / "Default" / "chrome_profile"),
                    "CHROME_DOWNLOADS_DIR": str(stale_dir / ".persona" / "Default" / "chrome_downloads"),
                },
                config_type="user",
            ),
        ).now()
        crawl_start_event = CrawlStartEvent(
            url=snapshot.url,
            snapshot_id=snapshot.id,
            output_dir=str(output_dir),
        )
        root_event = SnapshotEvent(
            url=snapshot.url,
            snapshot_id=snapshot.id,
            output_dir=str(output_dir),
            event_parent_id=crawl_start_event.event_id,
        )
        await bus.emit(crawl_start_event).now()
        await bus.emit(root_event).now()
        process_event = await bus.find(
            ProcessEvent,
            past=True,
            future=False,
            child_of=root_event,
            plugin_name=plugin.name,
            hook_name=real_hook.name,
        )
        return process_event if isinstance(process_event, ProcessEvent) else None

    try:
        emitted = asyncio.run(run())
    finally:
        asyncio.run(bus.wait_until_idle())

    assert emitted is not None
    assert emitted.env["SNAP_DIR"] == str(output_dir)
    assert Path(emitted.env["PERSONAS_DIR"]).is_relative_to(Path(emitted.env["TMP_DIR"]))
    assert not Path(emitted.env["PERSONAS_DIR"]).is_relative_to(output_dir)
    assert emitted.env["ACTIVE_PERSONA"] == "Default"
    assert "CHROME_USER_DATA_DIR" not in emitted.env
    assert "CHROME_DOWNLOADS_DIR" not in emitted.env


def test_concurrent_snapshot_services_use_their_injected_runtime_config(tmp_path: Path) -> None:
    bus = create_bus(total_timeout=30.0, name=f"snapshot_config_isolation_{tmp_path.name}")
    ProcessService(bus, emit_jsonl=False, interactive_tty=False)
    plugin = PluginCatalog.discover()["parse_txt_urls"]
    snapshots = [
        Snapshot(url="https://example.com/first", id="snap-config-first"),
        Snapshot(url="https://example.com/second", id="snap-config-second"),
    ]
    output_dirs = [tmp_path / "first", tmp_path / "second"]
    crawl_dir = tmp_path / "crawl"

    for snapshot, output_dir in zip(snapshots, output_dirs, strict=True):
        SnapshotService(
            bus,
            url=snapshot.url,
            snapshot=snapshot,
            output_dir=output_dir,
            catalog=PluginCatalog({plugin.name: plugin}),
            config=_runtime_config(
                CRAWL_DIR=crawl_dir,
                EXTRA_CONTEXT=json.dumps({"snapshot_url": snapshot.url}),
                TIMEOUT=10,
            ),
            snapshot_phase_timeout=10.0,
        )

    async def run() -> list[ProcessEvent]:
        # Shared-bus history deliberately ends with a conflicting snapshot URL,
        # matching the state that raced in concurrent ArchiveBox runs.
        await bus.emit(
            MachineEvent(
                config={
                    "CRAWL_DIR": str(crawl_dir),
                    "EXTRA_CONTEXT": json.dumps({"snapshot_url": "https://example.com/conflicting"}),
                    "TIMEOUT": 10,
                },
                config_type="user",
            ),
        ).now()
        crawl_start_events = [
            CrawlStartEvent(url=snapshot.url, snapshot_id=snapshot.id, output_dir=str(output_dir))
            for snapshot, output_dir in zip(snapshots, output_dirs, strict=True)
        ]
        for crawl_start_event in crawl_start_events:
            await bus.emit(crawl_start_event).now()
        snapshot_events = [
            SnapshotEvent(
                url=snapshot.url,
                snapshot_id=snapshot.id,
                output_dir=str(output_dir),
                event_parent_id=crawl_start_event.event_id,
            )
            for snapshot, output_dir, crawl_start_event in zip(
                snapshots,
                output_dirs,
                crawl_start_events,
                strict=True,
            )
        ]
        await asyncio.gather(*(bus.emit(event).now() for event in snapshot_events))
        await bus.wait_until_idle()
        process_events = []
        for snapshot_event in snapshot_events:
            process_event = await bus.find(
                ProcessEvent,
                child_of=snapshot_event,
                past=True,
                future=False,
                plugin_name=plugin.name,
            )
            assert isinstance(process_event, ProcessEvent)
            process_events.append(process_event)
        return process_events

    process_events = asyncio.run(run())

    assert [event.env["CRAWL_DIR"] for event in process_events] == [str(crawl_dir), str(crawl_dir)]
    assert [json.loads(event.env["EXTRA_CONTEXT"])["snapshot_url"] for event in process_events] == [snapshot.url for snapshot in snapshots]


def test_snapshot_hook_binary_event_env_replay_applies_newest_last(tmp_path: Path) -> None:
    plugin = PluginCatalog.discover()["parse_txt_urls"]
    snapshot = Snapshot(url="https://example.com", id="snap-env-check")
    output_dir = tmp_path / "run"
    bus = create_bus(total_timeout=30.0, name=f"snapshot_binary_env_order_{tmp_path.name}")
    ProcessService(bus, emit_jsonl=False, interactive_tty=False)
    SnapshotService(
        bus,
        url=snapshot.url,
        snapshot=snapshot,
        output_dir=output_dir,
        catalog=PluginCatalog({plugin.name: plugin}),
        config=_runtime_config(CRAWL_DIR=output_dir, ABX_TEST_BINARY_MARKER="runtime-stale"),
        snapshot_phase_timeout=10.0,
    )
    wget_binary = _resolve_real_wget_binary(tmp_path)

    async def run() -> ProcessEvent:
        await bus.emit(
            BinaryEvent(
                name="env-check-tool",
                abspath=str(wget_binary.abspath),
                env={"ABX_TEST_BINARY_MARKER": "old"},
                extra_context=_binary_extra_context(plugin_name=plugin.name),
            ),
        ).now()
        await bus.emit(
            BinaryEvent(
                name="env-check-tool",
                abspath=str(wget_binary.abspath),
                env={"ABX_TEST_BINARY_MARKER": "new"},
                extra_context=_binary_extra_context(plugin_name=plugin.name),
            ),
        ).now()
        crawl_start_event = CrawlStartEvent(url=snapshot.url, snapshot_id=snapshot.id, output_dir=str(output_dir))
        snapshot_event = SnapshotEvent(
            url=snapshot.url,
            snapshot_id=snapshot.id,
            output_dir=str(output_dir),
            event_parent_id=crawl_start_event.event_id,
        )
        await bus.emit(crawl_start_event).now()
        await bus.emit(snapshot_event).now()
        process_event = await bus.find(ProcessEvent, child_of=snapshot_event, past=True, future=False, plugin_name=plugin.name)
        assert isinstance(process_event, ProcessEvent)
        return process_event

    try:
        process_event = asyncio.run(run())
    finally:
        asyncio.run(bus.wait_until_idle())

    assert process_event.env["ABX_TEST_BINARY_MARKER"] == "new"


def test_crawl_setup_hook_binary_event_env_replay_applies_newest_last(tmp_path: Path) -> None:
    plugin = PluginCatalog.discover()["twocaptcha"]
    snapshot = Snapshot(url="https://example.com", id="snap-setup-env-check")
    output_dir = tmp_path / "run"
    bus = create_bus(total_timeout=30.0, name=f"crawl_setup_binary_env_order_{tmp_path.name}")
    ProcessService(bus, emit_jsonl=False, interactive_tty=False)
    CrawlService(
        bus,
        url=snapshot.url,
        snapshot=snapshot,
        output_dir=output_dir,
        catalog=PluginCatalog({plugin.name: plugin}),
    )
    wget_binary = _resolve_real_wget_binary(tmp_path)

    async def run() -> ProcessEvent:
        await bus.emit(
            MachineEvent(config={"ABX_TEST_BINARY_MARKER": "runtime-stale"}, config_type="user"),
        ).now()
        await bus.emit(
            BinaryEvent(
                name="setup-env-check-tool",
                abspath=str(wget_binary.abspath),
                env={"ABX_TEST_BINARY_MARKER": "old"},
                extra_context=_binary_extra_context(plugin_name=plugin.name),
            ),
        ).now()
        await bus.emit(
            BinaryEvent(
                name="setup-env-check-tool",
                abspath=str(wget_binary.abspath),
                env={"ABX_TEST_BINARY_MARKER": "new"},
                extra_context=_binary_extra_context(plugin_name=plugin.name),
            ),
        ).now()
        crawl_event = CrawlEvent(url=snapshot.url, snapshot_id=snapshot.id, output_dir=str(output_dir))
        setup_event = CrawlSetupEvent(
            url=snapshot.url,
            snapshot_id=snapshot.id,
            output_dir=str(output_dir),
            event_parent_id=crawl_event.event_id,
        )
        await bus.emit(crawl_event).now()
        await bus.emit(setup_event).now()
        process_event = await bus.find(ProcessEvent, child_of=setup_event, past=True, future=False, plugin_name=plugin.name)
        assert isinstance(process_event, ProcessEvent)
        return process_event

    try:
        process_event = asyncio.run(run())
    finally:
        asyncio.run(bus.wait_until_idle())

    assert process_event.env["ABX_TEST_BINARY_MARKER"] == "new"


def test_snapshot_background_daemon_stays_alive_until_cleanup(tmp_path: Path) -> None:
    plugin = PluginCatalog.discover()["wget"]
    bus = create_bus(total_timeout=120.0, name=f"snapshot_real_background_lifecycle_{tmp_path.name}")
    started: list[ProcessStartedEvent] = []
    completed: list[ProcessCompletedEvent] = []

    async def on_ProcessStartedEvent(event: ProcessStartedEvent) -> None:
        if event.plugin_name == plugin.name:
            started.append(event)

    async def on_ProcessCompletedEvent(event: ProcessCompletedEvent) -> None:
        if event.plugin_name == plugin.name:
            completed.append(event)

    bus.on(ProcessStartedEvent, on_ProcessStartedEvent)
    bus.on(ProcessCompletedEvent, on_ProcessCompletedEvent)
    results = _run_download(
        "https://archivebox.io/tests/",
        {plugin.name: plugin},
        tmp_path / "run",
        auto_install=True,
        emit_jsonl=False,
        bus=bus,
    )
    assert [result.status for result in results if result.plugin == plugin.name] == ["succeeded"]
    assert len(started) == 1 and started[0].is_background is True
    assert len(completed) == 1 and completed[0].status == "succeeded" and completed[0].exit_code == 0
    assert not _pid_is_alive(started[0].pid)


@pytest.mark.parametrize("keep_frames", [0, 2])
def test_hash_manifest_matches_files_after_browser_cleanup(tmp_path: Path, httpserver: HTTPServer, keep_frames: int) -> None:
    httpserver.expect_request("/").respond_with_data(
        "<html><head><title>Final archive hashes</title></head><body>Saved content</body></html>",
        content_type="text/html",
    )
    catalog = PluginCatalog.discover().select(["screenshot", "consolelog", "chrome_screencast", "hashes"])
    output_dir = tmp_path / "capture"
    results = _run_download(
        httpserver.url_for("/"),
        catalog,
        output_dir,
        config_overrides={"CHROME_HEADLESS": True, "CHROME_SCREENCAST_KEEP": keep_frames},
        auto_install=True,
        emit_jsonl=False,
    )
    assert {result.plugin for result in results if result.status == "succeeded"} >= {"screenshot", "hashes"}
    manifest = json.loads((output_dir / "hashes" / "hashes.json").read_text())
    assert "screenshot/screenshot.png" in {item["path"] for item in manifest["files"]}
    retained_frames = list((output_dir / "chrome_screencast").glob("frame-*.jpg"))
    assert bool(retained_frames) is bool(keep_frames)
    assert {str(path.relative_to(output_dir)) for path in retained_frames} <= {item["path"] for item in manifest["files"]}
    for item in manifest["files"]:
        path = output_dir / item["path"]
        assert path.is_file(), item["path"]
        assert hashlib.sha256(path.read_bytes()).hexdigest() == item["hash"], item["path"]


def test_snapshot_abort_stops_scheduling_later_hooks(tmp_path: Path, httpserver: HTTPServer) -> None:
    stream_url, response_started, release_response = _streaming_http_response(httpserver, "/snapshot-abort")
    plugins = PluginCatalog.discover()
    selected = {name: plugins[name] for name in ("chrome", "title")}
    output_dir = tmp_path / "run"
    bus = create_bus(total_timeout=300.0, name=f"snapshot_abort_{tmp_path.name}")

    async def run() -> tuple[
        ProcessCompletedEvent | None,
        ProcessCompletedEvent | None,
        SnapshotCompletedEvent | None,
        ProcessStartedEvent | None,
        int,
    ]:
        task = asyncio.create_task(
            _download(
                stream_url,
                catalog=PluginCatalog(selected),
                output_dir=output_dir,
                selected_plugins=list(selected),
                auto_install=True,
                emit_jsonl=False,
                interactive_tty=False,
                bus=bus,
            ),
        )
        navigate_started = await bus.find(
            ProcessStartedEvent,
            past=True,
            future=180.0,
            hook_name="on_Snapshot__30_chrome_navigate",
        )
        assert isinstance(navigate_started, ProcessStartedEvent)
        tab_started = await bus.find(
            ProcessStartedEvent,
            past=True,
            future=False,
            hook_name="on_Snapshot__01_chrome_tab.daemon.bg",
        )
        assert isinstance(tab_started, ProcessStartedEvent)
        assert tab_started.stdout_file.stat().st_size > 0
        assert _pid_is_alive(tab_started.pid)
        assert await asyncio.to_thread(response_started.wait, 60.0)
        crawl = await bus.find(CrawlEvent, past=True, future=False)
        assert isinstance(crawl, CrawlEvent)
        await bus.emit(CrawlAbortEvent(event_parent_id=crawl.event_id)).now()
        await task
        first_completed = await bus.find(
            ProcessCompletedEvent,
            past=True,
            future=False,
            hook_name="on_Snapshot__30_chrome_navigate",
        )
        tab_completed = await bus.find(
            ProcessCompletedEvent,
            past=True,
            future=False,
            hook_name="on_Snapshot__01_chrome_tab.daemon.bg",
        )
        snapshot_completed = await bus.find(
            SnapshotCompletedEvent,
            past=True,
            future=False,
        )
        second_started = await bus.find(ProcessStartedEvent, past=True, future=False, hook_name="on_Snapshot__54_title")
        await bus.wait_until_idle()
        return (
            first_completed if isinstance(first_completed, ProcessCompletedEvent) else None,
            tab_completed if isinstance(tab_completed, ProcessCompletedEvent) else None,
            snapshot_completed if isinstance(snapshot_completed, SnapshotCompletedEvent) else None,
            second_started if isinstance(second_started, ProcessStartedEvent) else None,
            tab_started.pid,
        )

    try:
        first_completed, tab_completed, snapshot_completed, second_started, tab_pid = asyncio.run(run())
    finally:
        release_response.set()

    assert first_completed is not None
    assert first_completed.status == "failed"
    assert first_completed.cancelled
    assert first_completed.exit_code == 130
    assert tab_completed is not None
    # Cleanup closes the background tab cleanly, while cancellation withdraws
    # its unfinished capture result. A clean Process exit is not a completed
    # ArchiveResult when the whole crawl was aborted.
    assert tab_completed.status == "succeeded"
    assert tab_completed.cancelled
    assert tab_completed.exit_code == 0
    assert not _pid_is_alive(tab_pid)
    assert not (output_dir / "chrome" / "target_id.txt").exists()
    assert not (output_dir / "chrome" / "url.txt").exists()
    assert snapshot_completed is not None
    assert second_started is None

    records = [json.loads(line) for line in (output_dir / "index.jsonl").read_text().splitlines()]
    results = {record["hook_name"]: record for record in records if record.get("type") == "ArchiveResult"}
    assert results[first_completed.hook_name]["status"] == "cancelled"
    assert results[tab_completed.hook_name]["status"] == "cancelled"
    assert "on_Snapshot__54_title" not in results


def test_snapshot_completed_waits_for_cleanup_process_listeners(tmp_path: Path) -> None:
    plugin = PluginCatalog.discover()["wget"]
    daemon_hook_name = plugin.hooks[0].name

    output_dir = tmp_path / "run"
    side_effect = output_dir / "process-completed-listener.txt"
    bus = create_bus(total_timeout=20.0, name=f"snapshot_cleanup_wait_{tmp_path.name}")
    ProcessService(bus, emit_jsonl=False, interactive_tty=False)
    SnapshotService(
        bus,
        url="https://example.com",
        snapshot=Snapshot(url="https://example.com", id="snap-cleanup-wait"),
        output_dir=output_dir,
        catalog=PluginCatalog({plugin.name: plugin}),
        config=_runtime_config(CRAWL_DIR=output_dir),
        snapshot_phase_timeout=10.0,
        snapshot_cleanup_phase_timeout=5.0,
    )
    completed_saw_side_effect: list[bool] = []
    listener_started = asyncio.Event()
    release_listener = asyncio.Event()

    async def on_ProcessCompletedEvent(event: ProcessCompletedEvent) -> None:
        if event.hook_name == daemon_hook_name:
            listener_started.set()
            await release_listener.wait()
            side_effect.parent.mkdir(parents=True, exist_ok=True)
            side_effect.write_text("done")

    async def on_SnapshotCompletedEvent(event: SnapshotCompletedEvent) -> None:
        completed_saw_side_effect.append(side_effect.exists())

    bus.on(ProcessCompletedEvent, on_ProcessCompletedEvent)
    bus.on(SnapshotCompletedEvent, on_SnapshotCompletedEvent)

    async def run() -> None:
        crawl_start_event = CrawlStartEvent(
            url="https://example.com",
            snapshot_id="snap-cleanup-wait",
            output_dir=str(output_dir),
        )
        root_event = SnapshotEvent(
            url="https://example.com",
            snapshot_id="snap-cleanup-wait",
            output_dir=str(output_dir),
            event_parent_id=crawl_start_event.event_id,
        )
        await bus.emit(crawl_start_event).now()
        snapshot_task = asyncio.create_task(bus.emit(root_event).now())
        await asyncio.wait_for(listener_started.wait(), timeout=5.0)
        assert await bus.find(SnapshotCompletedEvent, past=True, future=False) is None
        release_listener.set()
        await snapshot_task
        await bus.wait_until_idle()

    asyncio.run(run())

    assert side_effect.read_text() == "done"
    assert completed_saw_side_effect == [True]


def test_snapshot_missing_process_completion_finishes_with_error(tmp_path: Path) -> None:
    plugin = PluginCatalog.discover()["title"]
    later_plugin = PluginCatalog.discover()["hashes"]
    output_dir = tmp_path / "run"
    output_dir.mkdir()
    (output_dir / plugin.name).symlink_to(plugin.name)
    bus = create_bus(total_timeout=10.0, name=f"snapshot_filesystem_failure_{tmp_path.name}")
    later_dir_seen_during_failed_hook: list[bool] = []

    async def on_ProcessEvent(event: ProcessEvent) -> None:
        if event.plugin_name != plugin.name:
            return
        for _ in range(100):
            if (output_dir / later_plugin.name).is_dir():
                break
            await asyncio.sleep(0.05)
        later_dir_seen_during_failed_hook.append((output_dir / later_plugin.name).is_dir())

    bus.on(ProcessEvent, on_ProcessEvent)
    SnapshotService(
        bus,
        url="https://example.com",
        snapshot=Snapshot(url="https://example.com", id="snap-filesystem-failure"),
        output_dir=output_dir,
        catalog=PluginCatalog({plugin.name: plugin, later_plugin.name: later_plugin}),
        config=_runtime_config(CRAWL_DIR=output_dir),
        snapshot_phase_timeout=5.0,
        snapshot_cleanup_phase_timeout=5.0,
    )

    async def run() -> tuple[SnapshotCleanupEvent | None, SnapshotCompletedEvent | None]:
        await bus.emit(
            MachineEvent(
                config={"CRAWL_DIR": str(output_dir)},
                config_type="user",
            ),
        ).now()
        crawl_start_event = CrawlStartEvent(
            url="https://example.com",
            snapshot_id="snap-filesystem-failure",
            output_dir=str(output_dir),
        )
        root_event = SnapshotEvent(
            url="https://example.com",
            snapshot_id="snap-filesystem-failure",
            output_dir=str(output_dir),
            event_parent_id=crawl_start_event.event_id,
        )
        await bus.emit(crawl_start_event).now()
        await bus.emit(root_event).now()
        cleanup = await bus.find(SnapshotCleanupEvent, child_of=root_event, past=True, future=False)
        completed = await bus.find(SnapshotCompletedEvent, child_of=root_event, past=True, future=False)
        await bus.wait_until_idle()
        # This isolated owner has no ProcessService: it exercises missing
        # foreground completion, not subprocess termination. A handled error
        # still finishes the attempt; real recorder shutdown is tested separately.
        assert not await bus.filter(ProcessStartedEvent, child_of=root_event, past=True, future=False)
        assert len(await bus.filter(SnapshotCompletedEvent, child_of=root_event, past=True, future=False)) == 1
        if completed is not None:
            await completed.wait()
            await completed.event_results_list()
        return (
            cleanup if isinstance(cleanup, SnapshotCleanupEvent) else None,
            completed if isinstance(completed, SnapshotCompletedEvent) else None,
        )

    cleanup, completed = asyncio.run(run())

    assert cleanup is not None
    assert completed is not None
    assert "RuntimeError: Foreground hook on_Snapshot__54_title did not complete" in completed.error
    assert cleanup.error == completed.error
    # One unusable dir does not stop later dirs being created ahead of time,
    # and the hooks the failure skipped do not leave theirs behind.
    assert later_dir_seen_during_failed_hook == [True]
    assert not (output_dir / later_plugin.name).exists()
    assert (output_dir / plugin.name).is_symlink()


@pytest.mark.parametrize("iteration", range(5))
def test_snapshot_isolation_crawl_setup_completes_with_removed_logs(tmp_path: Path, iteration: int) -> None:
    """The real fast-exiting launch hook can finish during the readiness check."""
    plugin = PluginCatalog.discover()["chrome"]
    hook_name = "on_CrawlSetup__90_chrome_launch.daemon.bg"
    bus = create_bus(total_timeout=300.0, name=f"crawl_snapshot_ready_{iteration}_{tmp_path.name}")

    async def run() -> None:
        try:
            await _run_crawl_setup_hooks(
                bus=bus,
                catalog=PluginCatalog({plugin.name: plugin}),
                url="https://example.com",
                output_dir=tmp_path / "run",
                config_overrides={"CHROME_ISOLATION": "snapshot"},
            )
            started = await bus.find(ProcessStartedEvent, past=True, future=False, hook_name=hook_name)
            completed = await bus.find(ProcessCompletedEvent, past=True, future=60.0, hook_name=hook_name)
            assert isinstance(started, ProcessStartedEvent)
            assert isinstance(completed, ProcessCompletedEvent)
            assert completed.exit_code == 0, completed.stderr
            assert completed.status == "succeeded"
            assert "skipping crawl-scoped browser launch" in completed.stderr
            assert not started.stdout_file.exists()
            assert not started.stderr_file.exists()
            # Successful completion remains readiness even after log cleanup.
            await wait_for_process_ready(started, timeout=1.0)
        finally:
            await bus.destroy(clear=False)

    asyncio.run(run())


def test_crawl_setup_background_daemon_survives_until_explicit_cleanup(tmp_path: Path) -> None:
    plugin = PluginCatalog.discover()["chrome"]
    daemon_hook_name = "on_CrawlSetup__90_chrome_launch.daemon.bg"
    output_dir = tmp_path / "run"
    bus = create_bus(total_timeout=300.0, name=f"crawl_bg_lifetime_{tmp_path.name}")

    async def run() -> ProcessCompletedEvent | None:
        crawl_event, _snapshot = await _run_crawl_setup_hooks(
            bus=bus,
            catalog=PluginCatalog({plugin.name: plugin}),
            url="https://example.com",
            output_dir=output_dir,
        )
        started = await bus.find(ProcessStartedEvent, past=True, future=False, hook_name=daemon_hook_name)
        assert isinstance(started, ProcessStartedEvent)
        os.kill(started.pid, 0)
        assert started.stdout_file.is_file()
        started.stdout_file.unlink()
        await bus.emit(
            CrawlCleanupEvent(
                url=crawl_event.url,
                snapshot_id=crawl_event.snapshot_id,
                output_dir=str(output_dir),
                event_parent_id=crawl_event.event_id,
            ),
        ).now()
        completed = await bus.find(
            ProcessCompletedEvent,
            past=True,
            future=60.0,
            hook_name=daemon_hook_name,
        )
        await bus.wait_until_idle()
        return completed if isinstance(completed, ProcessCompletedEvent) else None

    daemon_completed = asyncio.run(run())

    assert daemon_completed is not None
    assert daemon_completed.status == "succeeded", (
        f"exit_code={daemon_completed.exit_code} stdout={daemon_completed.stdout!r} stderr={daemon_completed.stderr!r}"
    )
    assert daemon_completed.exit_code == 0
    # Chrome reports readiness as JSONL and confirms local shutdown on stderr.
    ready = json.loads(daemon_completed.stdout)
    assert (ready["type"], ready["status"]) == ("Process", "ready")
    assert daemon_completed.stderr.rstrip().endswith(" exited successfully")


def test_crawl_completed_waits_for_cleanup_process_listeners(tmp_path: Path) -> None:
    output_dir = tmp_path / "run"
    side_effect = output_dir / "process-completed-listener.txt"
    plugin = PluginCatalog.discover()["chrome"]
    hook_name = "on_CrawlSetup__90_chrome_launch.daemon.bg"
    bus = create_bus(total_timeout=300.0, name=f"crawl_cleanup_wait_{tmp_path.name}")
    completed_saw_side_effect: list[bool] = []
    listener_started = asyncio.Event()
    release_listener = asyncio.Event()

    async def on_ProcessCompletedEvent(event: ProcessCompletedEvent) -> None:
        if event.hook_name == hook_name:
            listener_started.set()
            await release_listener.wait()
            side_effect.parent.mkdir(parents=True, exist_ok=True)
            side_effect.write_text("done")

    async def on_CrawlCompletedEvent(event: CrawlCompletedEvent) -> None:
        completed_saw_side_effect.append(side_effect.exists())

    bus.on(ProcessCompletedEvent, on_ProcessCompletedEvent)
    bus.on(CrawlCompletedEvent, on_CrawlCompletedEvent)

    async def run() -> None:
        async def run_setup_and_cleanup() -> None:
            crawl_event, snapshot = await _run_crawl_setup_hooks(
                bus=bus,
                catalog=PluginCatalog({plugin.name: plugin}),
                url="https://example.com",
                output_dir=output_dir,
            )
            cleanup_event = bus.emit(
                CrawlCleanupEvent(
                    url=crawl_event.url,
                    snapshot_id=snapshot.id,
                    output_dir=str(output_dir),
                    event_parent_id=crawl_event.event_id,
                ),
            )
            await cleanup_event.now()
            await cleanup_event.wait()
            await cleanup_event.event_results_list()
            await bus.emit(
                CrawlCompletedEvent(url=crawl_event.url, snapshot_id=snapshot.id, output_dir=str(output_dir)),
            ).now()

        download_task = asyncio.create_task(run_setup_and_cleanup())
        await asyncio.wait_for(listener_started.wait(), timeout=240.0)
        assert await bus.find(CrawlCompletedEvent, past=True, future=False) is None
        release_listener.set()
        await download_task
        await bus.wait_until_idle()

    asyncio.run(run())

    assert side_effect.read_text() == "done"
    assert completed_saw_side_effect == [True]


def test_crawl_abort_during_setup_cleans_background_daemon(tmp_path: Path) -> None:
    plugin = PluginCatalog.discover()["chrome"]
    daemon_hook_name = "on_CrawlSetup__90_chrome_launch.daemon.bg"
    output_dir = tmp_path / "run"
    bus = create_bus(total_timeout=300.0, name=f"crawl_setup_abort_{tmp_path.name}")

    async def run() -> ProcessCompletedEvent | None:
        task = asyncio.create_task(
            _download(
                "https://example.com",
                catalog=PluginCatalog({plugin.name: plugin}),
                output_dir=output_dir,
                selected_plugins=[plugin.name],
                auto_install=True,
                emit_jsonl=False,
                interactive_tty=False,
                bus=bus,
            ),
        )
        started = await bus.find(ProcessStartedEvent, past=True, future=180.0, hook_name=daemon_hook_name)
        assert isinstance(started, ProcessStartedEvent)
        crawl = await bus.find(CrawlEvent, past=True, future=False)
        assert isinstance(crawl, CrawlEvent)
        await bus.emit(CrawlAbortEvent(event_parent_id=crawl.event_id)).now()
        await task
        completed = await bus.find(
            ProcessCompletedEvent,
            past=True,
            future=False,
            hook_name=daemon_hook_name,
        )
        await bus.wait_until_idle()
        return completed if isinstance(completed, ProcessCompletedEvent) else None

    daemon_completed = asyncio.run(run())

    assert daemon_completed is not None
    assert daemon_completed.status == "succeeded"


def test_crawl_abort_during_foreground_setup_interrupts_hook_and_stops_later_setup(
    tmp_path: Path,
) -> None:
    plugins = PluginCatalog.discover()
    selected = {name: plugins[name] for name in ("chrome", "claudechrome")}
    daemon_hook_name = "on_CrawlSetup__90_chrome_launch.daemon.bg"
    foreground_hook_name = "on_CrawlSetup__91_chrome_wait"
    later_hook_name = "on_CrawlSetup__96_claudechrome_config"
    output_dir = tmp_path / "run"
    bus = create_bus(total_timeout=300.0, name=f"crawl_setup_abort_foreground_{tmp_path.name}")

    async def run() -> tuple[ProcessCompletedEvent | None, ProcessCompletedEvent | None, list[ProcessStartedEvent]]:
        crawl_task = asyncio.create_task(
            _download(
                "https://example.com",
                catalog=PluginCatalog(selected),
                output_dir=output_dir,
                selected_plugins=list(selected),
                config_overrides={"CLAUDECHROME_ENABLED": True},
                auto_install=True,
                emit_jsonl=False,
                interactive_tty=False,
                bus=bus,
            ),
        )
        daemon_started = await bus.find(ProcessStartedEvent, past=True, future=180.0, hook_name=daemon_hook_name)
        foreground_started = await bus.find(ProcessStartedEvent, past=True, future=180.0, hook_name=foreground_hook_name)
        assert isinstance(daemon_started, ProcessStartedEvent)
        assert isinstance(foreground_started, ProcessStartedEvent)
        crawl_event = await bus.find(CrawlEvent, past=True, future=False)
        assert isinstance(crawl_event, CrawlEvent)
        await bus.emit(CrawlAbortEvent(event_parent_id=crawl_event.event_id)).now()
        await crawl_task
        daemon_completed = await bus.find(
            ProcessCompletedEvent,
            past=True,
            future=False,
            hook_name=daemon_hook_name,
        )
        foreground_completed = await bus.find(
            ProcessCompletedEvent,
            past=True,
            future=False,
            hook_name=foreground_hook_name,
        )
        later_started = await bus.filter(
            ProcessStartedEvent,
            past=True,
            hook_name=later_hook_name,
        )
        await bus.wait_until_idle()
        return (
            daemon_completed if isinstance(daemon_completed, ProcessCompletedEvent) else None,
            foreground_completed if isinstance(foreground_completed, ProcessCompletedEvent) else None,
            later_started,
        )

    daemon_completed, foreground_completed, later_started = asyncio.run(run())

    assert daemon_completed is not None
    assert daemon_completed.status == "succeeded"
    assert foreground_completed is not None
    assert foreground_completed.status == "failed"
    assert "Hook interrupted by user" in foreground_completed.stderr
    assert later_started == []


@pytest.mark.parametrize("history_pressure", [False, True])
def test_crawl_abort_cleans_real_chrome_process_tree_and_foreground_hook(
    chrome_pid_file,
    tmp_path: Path,
    httpserver: HTTPServer,
    history_pressure: bool,
) -> None:
    plugin = PluginCatalog.discover()["chrome"]
    stream_url, response_started, release_response = _streaming_http_response(httpserver, "/chrome-abort")
    output_dir = tmp_path / "run"
    bus = create_bus(total_timeout=300.0, name=f"real_chrome_abort_{tmp_path.name}")
    diagnostics: list[str] = []
    completed_events: list[ProcessCompletedEvent] = []
    kill_events: list[ProcessKillEvent] = []

    def record_diagnostic(event: ProcessStderrEvent) -> None:
        diagnostics.append(event.line)

    bus.on(ProcessStderrEvent, record_diagnostic)

    def record_completed(event: ProcessCompletedEvent) -> None:
        completed_events.append(event)

    def record_kill(event: ProcessKillEvent) -> None:
        kill_events.append(event)

    bus.on(ProcessCompletedEvent, record_completed)
    bus.on(ProcessKillEvent, record_kill)

    async def run() -> tuple[int, int, int, list[ProcessCompletedEvent], list[ProcessKillEvent]]:
        download_task = asyncio.create_task(
            _download(
                stream_url,
                catalog=PluginCatalog({plugin.name: plugin}),
                output_dir=output_dir,
                selected_plugins=[plugin.name],
                auto_install=True,
                emit_jsonl=False,
                interactive_tty=False,
                bus=bus,
            ),
        )
        navigate_started = await bus.find(
            ProcessStartedEvent,
            past=True,
            future=180.0,
            hook_name="on_Snapshot__30_chrome_navigate",
        )
        assert isinstance(navigate_started, ProcessStartedEvent)
        assert await asyncio.to_thread(response_started.wait, 60.0)

        launch_started = await bus.find(
            ProcessStartedEvent,
            past=True,
            future=False,
            hook_name="on_CrawlSetup__90_chrome_launch.daemon.bg",
        )
        tab_started = await bus.find(
            ProcessStartedEvent,
            past=True,
            future=False,
            hook_name="on_Snapshot__01_chrome_tab.daemon.bg",
        )
        assert isinstance(launch_started, ProcessStartedEvent)
        assert isinstance(tab_started, ProcessStartedEvent)
        chrome_pid = int(chrome_pid_file(output_dir).read_text().strip())
        assert all(_pid_is_alive(pid) for pid in (launch_started.pid, chrome_pid, navigate_started.pid))

        crawl = await bus.find(CrawlEvent, past=True, future=False)
        assert isinstance(crawl, CrawlEvent)
        if history_pressure:
            bus.event_history.max_history_size = 32
            # Fill the real history without letting unrelated subprocess
            # startup spend the blocked navigation's capture deadline.
            history = []
            for _ in range(64):
                event = bus.emit(BaseEvent())
                await event.now()
                history.append(event)
            assert history[0].event_id not in bus.event_history
            assert launch_started.event_id in bus.event_history
            assert tab_started.event_id in bus.event_history
        assert not list(output_dir.rglob("on_*.sh"))
        assert (output_dir / plugin.name / "cmd.sh").is_file()
        for started in (launch_started, tab_started, navigate_started):
            assert validate_pid_file(started.pid_file, [started.hook_path, *started.hook_args]), (
                f"{started.hook_name}: expected PID {started.pid} to own {started.pid_file} "
                f"(file exists: {started.pid_file.exists()}, process alive: {_pid_is_alive(started.pid)})"
            )
        await bus.emit(CrawlAbortEvent(event_parent_id=crawl.event_id)).now()
        await download_task
        await bus.wait_until_idle()
        assert diagnostics
        assert await bus.filter(ProcessStderrEvent, past=True, future=False) == []
        return launch_started.pid, chrome_pid, navigate_started.pid, completed_events, kill_events

    try:
        launch_pid, chrome_pid, navigate_pid, completed, kills = asyncio.run(run())
    finally:
        release_response.set()

    by_hook = {event.hook_name: event for event in completed}
    launch_completed = by_hook["on_CrawlSetup__90_chrome_launch.daemon.bg"]
    tab_completed = by_hook["on_Snapshot__01_chrome_tab.daemon.bg"]
    navigate_completed = by_hook["on_Snapshot__30_chrome_navigate"]
    assert launch_completed.status == "succeeded"
    assert launch_completed.exit_code == 0
    assert tab_completed.status == "succeeded"
    assert tab_completed.exit_code == 0
    assert navigate_completed.status == "failed"
    assert navigate_completed.stderr == "Hook interrupted by user"
    assert {event.hook_name for event in kills} >= {
        "on_CrawlSetup__90_chrome_launch.daemon.bg",
        "on_Snapshot__01_chrome_tab.daemon.bg",
        "on_Snapshot__30_chrome_navigate",
    }
    assert not any(_pid_is_alive(pid) for pid in (launch_pid, chrome_pid, navigate_pid))
    assert not (output_dir / "chrome" / "chrome.pid").exists()
    assert not list((tmp_path / "tmp").rglob("chrome.pid"))


def test_real_chrome_keepalive_daemon_cleanup_preserves_child_until_adopted_cleanup(tmp_path: Path, chrome_pid_file) -> None:
    plugin = PluginCatalog.discover()["chrome"]
    output_dir = tmp_path / "run"

    async def run() -> tuple[ProcessCompletedEvent, int, ProcessCompletedEvent]:
        keepalive_bus = create_bus(total_timeout=300.0, name=f"chrome_keepalive_parent_{tmp_path.name}")
        keepalive_crawl, keepalive_snapshot = await _run_crawl_setup_hooks(
            bus=keepalive_bus,
            catalog=PluginCatalog({plugin.name: plugin}),
            url="https://example.com",
            output_dir=output_dir,
            config_overrides={"CHROME_KEEPALIVE": True},
        )
        await keepalive_bus.wait_until_idle()
        first_started = await keepalive_bus.find(
            ProcessStartedEvent,
            past=True,
            future=False,
            hook_name="on_CrawlSetup__90_chrome_launch.daemon.bg",
        )
        assert isinstance(first_started, ProcessStartedEvent)
        chrome_pid = int(chrome_pid_file(output_dir).read_text().strip())
        assert _pid_is_alive(first_started.pid)
        assert _pid_is_alive(chrome_pid)
        keepalive_cleanup = keepalive_bus.emit(
            CrawlCleanupEvent(
                url=keepalive_crawl.url,
                snapshot_id=keepalive_snapshot.id,
                output_dir=str(output_dir),
                event_parent_id=keepalive_crawl.event_id,
            ),
        )
        await keepalive_cleanup.now()
        await keepalive_cleanup.wait()
        await keepalive_cleanup.event_results_list()
        await keepalive_bus.wait_until_idle()
        first_completed = await keepalive_bus.find(
            ProcessCompletedEvent,
            past=True,
            future=False,
            hook_name="on_CrawlSetup__90_chrome_launch.daemon.bg",
        )
        assert isinstance(first_completed, ProcessCompletedEvent)
        assert not _pid_is_alive(first_started.pid)
        assert _pid_is_alive(chrome_pid)

        cleanup_bus = create_bus(total_timeout=300.0, name=f"chrome_adopt_cleanup_{tmp_path.name}")
        crawl_event, snapshot = await _run_crawl_setup_hooks(
            bus=cleanup_bus,
            catalog=PluginCatalog({plugin.name: plugin}),
            url="https://example.com",
            output_dir=output_dir,
            config_overrides={"CHROME_KEEPALIVE": False},
        )
        cleanup_event = cleanup_bus.emit(
            CrawlCleanupEvent(
                url=crawl_event.url,
                snapshot_id=snapshot.id,
                output_dir=str(output_dir),
                event_parent_id=crawl_event.event_id,
            ),
        )
        await cleanup_event.now()
        await cleanup_event.wait()
        await cleanup_event.event_results_list()
        await cleanup_bus.wait_until_idle()
        second_completed = await cleanup_bus.find(
            ProcessCompletedEvent,
            past=True,
            future=False,
            hook_name="on_CrawlSetup__90_chrome_launch.daemon.bg",
        )
        assert isinstance(second_completed, ProcessCompletedEvent)
        return first_completed, chrome_pid, second_completed

    first_completed, chrome_pid, second_completed = asyncio.run(run())

    assert first_completed.status == "succeeded"
    assert first_completed.exit_code == 0
    assert second_completed.status == "succeeded", second_completed.stderr
    assert second_completed.exit_code == 0
    assert not _pid_is_alive(chrome_pid)
    assert not (output_dir / "chrome" / "chrome.pid").exists()
    assert not list((tmp_path / "tmp").rglob("chrome.pid"))


def test_crawl_abort_from_crawl_event_interrupts_active_setup_hook(tmp_path: Path) -> None:
    plugins = PluginCatalog.discover()
    selected = {name: plugins[name] for name in ("chrome", "twocaptcha")}
    foreground_hook_name = "on_CrawlSetup__91_chrome_wait"
    later_hook_name = "on_CrawlSetup__95_twocaptcha_config"
    output_dir = tmp_path / "run"
    bus = create_bus(total_timeout=300.0, name=f"crawl_setup_abort_from_root_{tmp_path.name}")

    async def run() -> tuple[ProcessCompletedEvent | None, list[ProcessStartedEvent]]:
        task = asyncio.create_task(
            _download(
                "https://example.com",
                catalog=PluginCatalog(selected),
                output_dir=output_dir,
                selected_plugins=list(selected),
                auto_install=True,
                emit_jsonl=False,
                interactive_tty=False,
                bus=bus,
            ),
        )
        started = await bus.find(ProcessStartedEvent, past=True, future=180.0, hook_name=foreground_hook_name)
        assert isinstance(started, ProcessStartedEvent)
        crawl = await bus.find(CrawlEvent, past=True, future=False)
        assert isinstance(crawl, CrawlEvent)
        await bus.emit(CrawlAbortEvent(event_parent_id=crawl.event_id)).now()
        await task
        foreground_completed = await bus.find(
            ProcessCompletedEvent,
            past=True,
            future=False,
            hook_name=foreground_hook_name,
        )
        later_started = await bus.filter(
            ProcessStartedEvent,
            past=True,
            hook_name=later_hook_name,
        )
        await bus.wait_until_idle()
        return foreground_completed if isinstance(foreground_completed, ProcessCompletedEvent) else None, later_started

    foreground_completed, later_started = asyncio.run(run())

    assert foreground_completed is not None
    assert foreground_completed.status == "failed"
    assert "Hook interrupted by user" in foreground_completed.stderr
    assert later_started == []


def test_crawl_runs_real_background_wget_through_cleanup(tmp_path: Path) -> None:
    plugin = PluginCatalog.discover()["wget"]
    output_dir = tmp_path / "run"
    bus = create_bus(total_timeout=120.0, name=f"crawl_real_background_lifecycle_{tmp_path.name}")
    started: list[ProcessStartedEvent] = []
    completed: list[ProcessCompletedEvent] = []

    async def on_ProcessStartedEvent(event: ProcessStartedEvent) -> None:
        if event.plugin_name == plugin.name:
            started.append(event)

    async def on_ProcessCompletedEvent(event: ProcessCompletedEvent) -> None:
        if event.plugin_name == plugin.name:
            completed.append(event)

    bus.on(ProcessStartedEvent, on_ProcessStartedEvent)
    bus.on(ProcessCompletedEvent, on_ProcessCompletedEvent)
    _run_download("https://archivebox.io/tests/", {plugin.name: plugin}, output_dir, auto_install=True, emit_jsonl=False, bus=bus)
    assert len(started) == 1 and started[0].is_background is True
    assert len(completed) == 1 and completed[0].status == "succeeded"
    assert (output_dir / "wget" / "archivebox.io" / "tests" / "index.html").is_file() and not _pid_is_alive(started[0].pid)


@pytest.mark.parametrize("abort_during_cleanup", [False, True])
def test_process_kill_uses_live_subprocess_handle_when_pid_file_validation_fails(
    tmp_path: Path,
    httpserver: HTTPServer,
    abort_during_cleanup: bool,
) -> None:
    plugin = PluginCatalog.discover()["wget"]
    stream_url, response_started, release_response = _streaming_http_response(httpserver, "/live-handle")
    output_dir = tmp_path / "run"
    bus = create_bus(total_timeout=60.0, name=f"process_kill_live_handle_{tmp_path.name}")

    async def run() -> ProcessCompletedEvent:
        download_task = asyncio.create_task(
            _download(
                stream_url,
                catalog=PluginCatalog({plugin.name: plugin}),
                output_dir=output_dir,
                selected_plugins=[plugin.name],
                auto_install=True,
                emit_jsonl=False,
                interactive_tty=False,
                bus=bus,
            ),
        )
        process_event = await bus.find(
            ProcessEvent,
            past=True,
            future=30.0,
            plugin_name=plugin.name,
            hook_name=plugin.hooks[0].name,
        )
        assert isinstance(process_event, ProcessEvent)
        started_process = await bus.find(
            ProcessStartedEvent,
            child_of=process_event,
            past=True,
            future=30.0,
        )
        assert isinstance(started_process, ProcessStartedEvent)
        assert await asyncio.to_thread(response_started.wait, 30.0)

        os.utime(started_process.pid_file, (1, 1))
        try:
            kill = bus.emit(
                ProcessKillEvent(
                    plugin_name=started_process.plugin_name,
                    hook_name=started_process.hook_name,
                    pid=started_process.pid,
                    grace_period=60.0 if abort_during_cleanup else 1.0,
                    event_timeout=70.0 if abort_during_cleanup else 10.0,
                    event_parent_id=started_process.event_id,
                ),
            )
            if abort_during_cleanup:
                # wget ignores the normal cleanup SIGTERM. Interrupt that
                # already-running wait while the HTTP response is still open.
                stopping = asyncio.ensure_future(kill.now())
                done, _ = await asyncio.wait([stopping], timeout=0.2)
                assert not done and started_process.subprocess.returncode is None
                crawl = await bus.find(CrawlEvent, past=True, future=False)
                assert isinstance(crawl, CrawlEvent)
                await bus.emit(CrawlAbortEvent(event_parent_id=crawl.event_id)).now()
                await asyncio.wait_for(stopping, timeout=25)
            else:
                await kill.now()
        finally:
            release_response.set()

        await download_task
        completed_process = await bus.find(
            ProcessCompletedEvent,
            child_of=process_event,
            past=True,
            future=10.0,
        )
        assert isinstance(completed_process, ProcessCompletedEvent)
        await bus.wait_until_idle()
        return completed_process

    completed = asyncio.run(run())

    assert completed.status == "failed"
    assert completed.exit_code == -signal.SIGKILL
    assert not list(output_dir.rglob(f"{plugin.hooks[0].name}.*.pid"))


def test_download_cleanup_records_real_background_process_without_failure(tmp_path: Path) -> None:
    plugin = PluginCatalog.discover()["wget"]
    output_dir = tmp_path / "run"
    _run_download(
        "https://archivebox.io/tests/",
        catalog=PluginCatalog({plugin.name: plugin}),
        output_dir=output_dir,
        selected_plugins=[plugin.name],
        auto_install=True,
        emit_jsonl=False,
        interactive_tty=False,
    )
    records = [json.loads(line) for line in (output_dir / "index.jsonl").read_text().splitlines() if line.startswith("{")]
    processes = [r for r in records if r.get("type") == "Process" and r.get("hook_name") == plugin.hooks[0].name]
    results = [r for r in records if r.get("type") == "ArchiveResult" and r.get("plugin") == plugin.name]
    assert processes[-1]["status"] == "succeeded" and processes[-1]["exit_code"] == 0 and results[-1]["status"] == "succeeded"
    assert not [r for r in records if r.get("status") == "failed"]


def test_background_process_event_returns_after_real_hook_start(tmp_path: Path, httpserver: HTTPServer) -> None:
    plugin = PluginCatalog.discover()["wget"]
    stream_url, response_started, release_response = _streaming_http_response(httpserver, "/background-process")
    output_dir = tmp_path / "run"
    bus = create_bus(total_timeout=60.0, name=f"background_returns_after_start_{tmp_path.name}")
    process_services: list[ProcessService] = []

    async def run() -> ProcessCompletedEvent:
        download_task = asyncio.create_task(
            _download(
                stream_url,
                catalog=PluginCatalog({plugin.name: plugin}),
                output_dir=output_dir,
                selected_plugins=[plugin.name],
                auto_install=True,
                emit_jsonl=False,
                interactive_tty=False,
                bus=bus,
                on_process_service_created=process_services.append,
            ),
        )
        process_event = await bus.find(
            ProcessEvent,
            past=True,
            future=30.0,
            plugin_name=plugin.name,
            hook_name=plugin.hooks[0].name,
        )
        assert isinstance(process_event, ProcessEvent)
        started_process = await bus.find(
            ProcessStartedEvent,
            child_of=process_event,
            past=True,
            future=30.0,
        )
        assert isinstance(started_process, ProcessStartedEvent)
        assert await asyncio.to_thread(response_started.wait, 30.0)
        assert await asyncio.wait_for(process_event.event_result(), timeout=5.0) is not None
        assert _pid_is_alive(started_process.pid)

        completion_drain = asyncio.create_task(process_services[0].wait_for_background_completions())
        await asyncio.sleep(0)
        assert not completion_drain.done(), "background hook completion ended before the streaming response"
        release_response.set()
        await completion_drain
        await download_task
        completed_process = await bus.find(
            ProcessCompletedEvent,
            child_of=process_event,
            past=True,
            future=10.0,
        )
        assert isinstance(completed_process, ProcessCompletedEvent)
        await bus.wait_until_idle()
        await bus.destroy(clear=False)
        return completed_process

    try:
        completed = asyncio.run(run())
    finally:
        release_response.set()

    assert completed.status == "succeeded"
    assert completed.exit_code == 0
    assert not list(output_dir.rglob(f"{plugin.hooks[0].name}.*.pid"))


def test_owner_shutdown_stops_real_background_hook_before_bus_destroy(tmp_path: Path, httpserver: HTTPServer) -> None:
    plugin = PluginCatalog.discover()["wget"]
    stream_url, response_started, release_response = _streaming_http_response(httpserver, "/owner-shutdown")
    output_dir = tmp_path / "run"
    bus = create_bus(total_timeout=60.0, name=f"background_owner_shutdown_{tmp_path.name}")
    process_services: list[ProcessService] = []

    async def run() -> ProcessCompletedEvent:
        download_task = asyncio.create_task(
            _download(
                stream_url,
                catalog=PluginCatalog({plugin.name: plugin}),
                output_dir=output_dir,
                selected_plugins=[plugin.name],
                auto_install=True,
                emit_jsonl=False,
                interactive_tty=False,
                bus=bus,
                on_process_service_created=process_services.append,
            ),
        )
        process_event = await bus.find(ProcessEvent, past=True, future=30.0, plugin_name=plugin.name, hook_name=plugin.hooks[0].name)
        assert isinstance(process_event, ProcessEvent)
        started = await bus.find(ProcessStartedEvent, child_of=process_event, past=True, future=30.0)
        assert isinstance(started, ProcessStartedEvent)
        assert await asyncio.to_thread(response_started.wait, 30.0)
        assert _pid_is_alive(started.pid)

        await process_services[0].stop_background_hooks()
        completed = await bus.find(ProcessCompletedEvent, child_of=process_event, past=True, future=False)
        assert isinstance(completed, ProcessCompletedEvent)
        assert not _pid_is_alive(started.pid)
        release_response.set()
        await download_task
        await bus.wait_until_idle()
        await bus.destroy(clear=False)
        return completed

    try:
        completed = asyncio.run(run())
    finally:
        release_response.set()

    assert completed.cancelled is True
    assert completed.status != "succeeded"
    assert not list(output_dir.rglob(f"{plugin.hooks[0].name}.*.pid"))


def test_process_event_subprocess_starts_once_when_event_is_awaited_twice(tmp_path: Path) -> None:
    real_hook = PluginCatalog.discover()["parse_txt_urls"].hooks[0]

    output_dir = tmp_path / "run" / "start_once"
    bus = create_bus(total_timeout=10.0, name=f"process_event_start_once_{tmp_path.name}")
    ProcessService(bus, emit_jsonl=False, interactive_tty=False)

    async def run() -> tuple[list[ProcessStartedEvent], ProcessCompletedEvent | None]:
        process_event = bus.emit(
            ProcessEvent(
                plugin_name="parse_txt_urls",
                hook_name=real_hook.name,
                hook_path=str(real_hook.path),
                hook_args=["--url=https://example.com"],
                is_background=False,
                output_dir=str(output_dir),
                env=os.environ.copy(),
                timeout=5,
                event_timeout=10.0,
                event_handler_timeout=10.0,
            ),
        )
        await asyncio.gather(process_event.now(), process_event.now())
        completed = await bus.find(
            ProcessCompletedEvent,
            child_of=process_event,
            past=True,
            future=5.0,
        )
        await bus.wait_until_idle()
        started = await bus.filter(ProcessStartedEvent, child_of=process_event, past=True)
        return started, completed if isinstance(completed, ProcessCompletedEvent) else None

    started_events, completed_event = asyncio.run(run())

    assert len(started_events) == 1
    assert completed_event is not None
    assert completed_event.status == "succeeded"


def test_concurrent_process_events_for_same_hook_keep_distinct_artifacts(tmp_path: Path, httpserver: HTTPServer) -> None:
    real_hook = PluginCatalog.discover()["parse_txt_urls"].hooks[0]

    httpserver.expect_request("/document").respond_with_data("No links in this local document.", content_type="text/plain")
    output_dir = tmp_path / "run" / "same_hook"
    bus = create_bus(total_timeout=10.0, name=f"process_event_same_hook_{tmp_path.name}")
    ProcessService(bus, emit_jsonl=False, interactive_tty=False)
    started_events: list[ProcessStartedEvent] = []

    def record_started(event: ProcessStartedEvent) -> None:
        started_events.append(event)

    bus.on(ProcessStartedEvent, record_started)

    async def run() -> list[ProcessCompletedEvent]:
        events = [
            bus.emit(
                ProcessEvent(
                    plugin_name="parse_txt_urls",
                    hook_name=real_hook.name,
                    hook_path=str(real_hook.path),
                    hook_args=[f"--url={httpserver.url_for('/document')}"],
                    is_background=False,
                    output_dir=str(output_dir),
                    env=os.environ.copy(),
                    timeout=5,
                    event_timeout=10.0,
                    event_handler_timeout=10.0,
                ),
            )
            for _ in range(2)
        ]
        await asyncio.gather(*(event.now() for event in events))
        await bus.wait_until_idle()
        completed = []
        for event in events:
            found = await bus.find(ProcessCompletedEvent, child_of=event, past=True)
            assert isinstance(found, ProcessCompletedEvent)
            completed.append(found)
        return completed

    completed_events = asyncio.run(run())

    assert [event.status for event in completed_events] == ["succeeded", "succeeded"]
    assert len(started_events) == 2
    for attribute in ("stdout_file", "stderr_file", "pid_file"):
        assert len({getattr(event, attribute) for event in started_events}) == 2
    assert not list(output_dir.glob(f"{real_hook.name}.*.sh"))


@pytest.mark.parametrize("preserve_existing", [False, True])
@pytest.mark.parametrize("finder_metadata", [False, True])
def test_noresults_cleanup_removes_only_empty_plugin_directories(
    tmp_path: Path,
    httpserver: HTTPServer,
    preserve_existing: bool,
    finder_metadata: bool,
) -> None:
    httpserver.expect_request("/no-links").respond_with_data("No links here.", content_type="text/plain")
    output_dir = tmp_path / "capture"
    catalog = PluginCatalog.discover()
    plugins = [plugin.name for plugin in catalog.values() if plugin.config.x_accepts_internal_input]
    assert plugins
    for plugin in plugins:
        plugin_dir = output_dir / plugin
        if preserve_existing or finder_metadata:
            plugin_dir.mkdir(parents=True)
        if finder_metadata:
            (plugin_dir / ".DS_Store").write_bytes(b"Finder directory metadata")
        if preserve_existing:
            (plugin_dir / "previous.bin").write_bytes(b"previous capture")
    _run_download(
        httpserver.url_for("/no-links"),
        catalog,
        output_dir,
        selected_plugins=plugins,
        emit_jsonl=False,
        interactive_tty=False,
    )
    records = [json.loads(line) for line in (output_dir / "index.jsonl").read_text().splitlines()]
    assert not list(output_dir.rglob("on_*.sh"))
    for plugin in plugins:
        plugin_dir = output_dir / plugin
        result = next(record for record in reversed(records) if record.get("type") == "ArchiveResult" and record.get("plugin") == plugin)
        assert result["status"] == "noresults", result
        assert ".DS_Store" not in {output["path"] for output in result["output_files"]}
        if preserve_existing:
            assert (plugin_dir / "previous.bin").read_bytes() == b"previous capture"
            assert list(plugin_dir.iterdir()) == [plugin_dir / "previous.bin"]
        else:
            assert not plugin_dir.exists()


def test_snapshot_urls_use_final_document_on_http_error(tmp_path: Path, httpserver: HTTPServer) -> None:
    httpserver.expect_request("/removed").respond_with_data("<html><title>Removed</title></html>", status=404, content_type="text/html")
    httpserver.expect_request("/favicon.ico").respond_with_data("", status=404)
    url = httpserver.url_for("/removed")
    output_dir = tmp_path / "capture"
    bus = create_bus(total_timeout=120.0, name=f"navigation_http_error_{tmp_path.name}")
    navigation = []

    # Chrome removes its session markers during cleanup. Read the same fresh
    # document as the provider hooks while this tab is still open.
    def record_navigation(event: ProcessCompletedEvent) -> None:
        if event.hook_name == "on_Snapshot__30_chrome_navigate":
            document = json.loads((output_dir / "chrome/navigation.json").read_text())
            navigation.append((event.exit_code, document["status"], document["finalUrl"]))

    bus.on(ProcessCompletedEvent, record_navigation)
    results = _run_download(
        url,
        PluginCatalog.discover().select(["chrome", "figma"]),
        output_dir,
        config_overrides={"CHROME_HEADLESS": True},
        auto_install=True,
        emit_jsonl=False,
        bus=bus,
    )

    assert navigation == [(1, 404, url)]
    navigated = [result for result in results if result.hook_name == "on_Snapshot__30_chrome_navigate"]
    assert navigated and all(result.status == "failed" for result in navigated)
    (provider,) = (result for result in results if result.plugin == "figma")
    assert (provider.status, provider.output_str) == ("skipped", "No matching figma URL")
    records = list(map(json.loads, (output_dir / "index.jsonl").read_text().splitlines()))
    assert any(row.get("type") == "ArchiveResult" and row.get("id") == provider.id for row in records)
    assert not any(row.get("type") == "Process" and row.get("plugin") == "figma" for row in records)


def test_snapshot_urls_use_cached_page_on_connection_failure(tmp_path: Path) -> None:
    import socket

    output_dir = tmp_path / "capture"
    # A bound port with no listener makes Chrome report a real connection
    # failure without depending on external DNS, a proxy or a missing site.
    with socket.socket() as origin:
        origin.bind(("127.0.0.1", 0))
        url = f"http://127.0.0.1:{origin.getsockname()[1]}/"
        results = _run_download(
            url,
            PluginCatalog.discover().select(["chrome", "figma"]),
            output_dir,
            config_overrides={"CHROME_HEADLESS": True},
            auto_install=True,
            emit_jsonl=False,
        )

    navigated = [result for result in results if result.hook_name == "on_Snapshot__30_chrome_navigate"]
    assert navigated and all(result.status == "failed" and "net::ERR_CONNECTION_" in result.output_str for result in navigated)
    (provider,) = (result for result in results if result.plugin == "figma")
    assert (provider.status, provider.output_str) == ("skipped", "No matching figma URL")
    records = list(map(json.loads, (output_dir / "index.jsonl").read_text().splitlines()))
    assert any(row.get("type") == "ArchiveResult" and row.get("id") == provider.id for row in records)
    assert not any(row.get("type") == "Process" and row.get("plugin") == "figma" for row in records)


def test_snapshot_urls_recognize_alternate_provider_domains() -> None:
    # A short link may land on a different host. Only a definitive mismatch
    # on every candidate permits skipping the original provider hook.
    pattern = PluginCatalog.discover()["wetransfer"].config.urls
    assert pattern == ["https://*.wetransfer.com/*", "https://*.we.tl/*"]
    assert _matches_input_url("https://we.tl/", pattern) is True
    assert _matches_input_url("https://www.wetransfer.com/", pattern) is True
    assert _matches_input_url("https://news.ycombinator.com/", pattern) is False
    assert _matches_input_url("https://notwetransfer.com/", pattern) is False
    assert _matches_input_url("http://we.tl/", pattern) is False
    assert _matches_input_url("about:blank", pattern) is None


def test_snapshot_urls_match_paths_and_protect_uncertain_navigation(tmp_path: Path) -> None:
    patterns = ["https://*.bsky.app/profile/*/post/*"]
    post = "https://bsky.app/profile/archive.org/post/3n5cjjzouyh23"
    assert _matches_input_url(post, patterns) is True
    assert _matches_input_url(post.replace("://", "://www."), patterns) is True
    assert _matches_input_url("https://bsky.app/profile/bsky.app", patterns) is False
    assert _matches_input_url("https://news.ycombinator.com/?next=" + post, patterns) is False
    assert _matches_input_url("https://bsky.app./", ["https://bsky.app/*"]) is True
    assert _matches_input_url("https://www.bsky.app/", ["https://bsky.app/*"]) is False
    assert _matches_input_url("https://bsky.app:65536/", patterns) is None
    requested = "https://news.ycombinator.com/"
    marker = tmp_path / "chrome/navigation.json"
    marker.parent.mkdir()
    assert _read_input_urls(marker, requested, 0) is None
    marker.write_text(json.dumps({"url": requested, "finalUrl": requested, "pageUrl": post}))
    assert _read_input_urls(marker, requested, 0) == (requested, post)
    marker.write_text(json.dumps({"url": requested, "finalUrl": requested, "pageUrl": {}}))
    assert _read_input_urls(marker, requested, 0) is None
    marker.write_text("{")
    assert _read_input_urls(marker, requested, 0) is None


@pytest.mark.parametrize("navigation", ["fresh", "overwritten", "unknown", "retained-output"])
def test_snapshot_urls_require_new_navigation_and_no_prior_output(
    tmp_path: Path,
    httpserver: HTTPServer,
    capsys: pytest.CaptureFixture[str],
    navigation: str,
) -> None:
    url = httpserver.url_for("/document")
    output_dir = tmp_path / "capture"
    producer = tmp_path / "plugins" / "browser"
    consumer = tmp_path / "plugins" / "consumer"
    producer.mkdir(parents=True)
    consumer.mkdir()
    # The URL filter must follow the declared output even when the producer
    # directory has a different name from the installed browser plugin.
    outputs = PluginCatalog.discover()["chrome"].manifest["canonical_outputs"]
    (producer / "config.json").write_text(json.dumps({"canonical_outputs": outputs}))
    hook = "on_Snapshot__53_consume"
    reason = "No matching consumer URL"
    nav = {"url": url, "finalUrl": url} if navigation != "unknown" else {"url": url}
    produce = producer / "on_Snapshot__09_navigate.py"
    produce.write_text(f"#!{sys.executable}\nfrom pathlib import Path\nPath('navigation.json').write_text({json.dumps(nav)!r})\n")
    produce.chmod(0o755)
    (consumer / "config.json").write_text(
        json.dumps(
            {
                "required_plugins": [producer.name],
                "output_str_type": "text",
                "properties": {"CONSUMER_ENABLED": {"type": "boolean", "default": True}},
                "hooks": {"consume": {"urls": ["https://*.archivebox.io/*"]}},
            },
        ),
    )
    consume = consumer / f"{hook}.py"
    line = json.dumps({"type": "ArchiveResult", "status": "noresults", "output_str": reason})
    consume.write_text(f"#!{sys.executable}\nprint({line!r})\n")
    consume.chmod(0o755)
    if navigation == "overwritten":
        previous = output_dir / producer.name / "navigation.json"
        previous.parent.mkdir(parents=True)
        previous.write_text("{}")
    retained = output_dir / "consumer" / "previous.txt"
    if navigation == "retained-output":
        retained.parent.mkdir(parents=True)
        retained.write_text("previous capture")

    bus = create_bus(total_timeout=10.0, name=f"snapshot_urls_{tmp_path.name}")
    completed: list[SnapshotCompletedEvent] = []
    processes: list[ProcessEvent] = []
    bus.on(SnapshotCompletedEvent, lambda event: completed.append(event))
    bus.on(ProcessEvent, lambda event: processes.append(event))
    results = _run_download(
        url,
        PluginCatalog.discover(producer.parent),
        output_dir,
        auto_install=False,
        emit_jsonl=True,
        interactive_tty=False,
        bus=bus,
    )

    expected_hooks = [producer.name] if navigation == "fresh" else [producer.name, "consumer"]
    assert [event.plugin_name for event in processes if event.hook_name.startswith("on_Snapshot")] == expected_hooks
    assert len(completed) == 1 and not completed[0].error
    (result,) = (event for event in results if event.plugin == "consumer")
    assert result.snapshot_id == completed[0].snapshot_id
    # Only fresh navigation lets the runner skip the hook. Otherwise the
    # hook's own status must survive even when its message is identical.
    expected_status = "skipped" if navigation == "fresh" else "noresults"
    assert (result.hook_name, result.status, result.output_str) == (hook, expected_status, reason)
    assert [file.path for file in result.output_files] == (["previous.txt"] if navigation == "retained-output" else [])
    indexed = list(map(json.loads, (output_dir / "index.jsonl").read_text().splitlines()))
    assert any(record.get("type") == "Process" and record.get("plugin") == "consumer" for record in indexed) == (navigation != "fresh")
    (result_record,) = (record for record in indexed if record.get("type") == "ArchiveResult" and record.get("plugin") == "consumer")
    assert (result_record["id"], result_record["snapshot_id"]) == (result.id, result.snapshot_id)
    assert (result_record["hook_name"], result_record["status"], result_record["output_str"]) == (hook, expected_status, reason)
    assert [file["path"] for file in result_record["output_files"]] == [file.path for file in result.output_files]
    assert result_record in list(map(json.loads, capsys.readouterr().out.splitlines()))
    assert json.loads((output_dir / producer.name / "navigation.json").read_text()) == nav
    if navigation == "retained-output":
        assert retained.read_text() == "previous capture"
    else:
        assert not retained.parent.exists()


def test_snapshot_hook_waits_only_for_started_output_producers(tmp_path: Path, httpserver: HTTPServer) -> None:
    release_body = threading.Event()

    def send_document(_request):
        release_body.wait()
        return Response("complete document", content_type="text/plain")

    httpserver.expect_request("/document").respond_with_handler(send_document)
    plugins = tmp_path / "plugins"

    def add_hook(plugin: str, name: str, source: str, **config) -> None:
        directory = plugins / plugin
        directory.mkdir(parents=True, exist_ok=True)
        config["properties"] = {f"{plugin.upper()}_ENABLED": {"type": "boolean", "default": True}}
        (directory / "config.json").write_text(json.dumps(config))
        path = directory / f"{name}.py"
        path.write_text(f"#!{sys.executable}\n{source}")
        path.chmod(0o755)

    produce = "on_Snapshot__35_produce.bg"
    consume = "on_Snapshot__71_consume"
    late = "on_Snapshot__72_late.bg"
    add_hook(
        "producer",
        produce,
        """import sys
from pathlib import Path
from urllib.request import urlopen
print('{"type":"Process","status":"ready","output_str":"ready before the response body"}', flush=True)
with urlopen(sys.argv[1].split("=", 1)[1]) as response:
    Path("document.txt").write_bytes(response.read())
""",
    )
    add_hook(
        "observer",
        "on_Snapshot__20_observe.bg",
        """import signal
from pathlib import Path
def stop(*_):
    Path("stopped").touch()
    raise SystemExit(0)
signal.signal(signal.SIGTERM, stop)
print('{"type":"Process","status":"ready","output_str":"observer ready"}', flush=True)
signal.pause()
""",
    )
    add_hook(
        "consumer",
        consume,
        """from pathlib import Path
document = Path("../producer/document.txt").read_text()
assert not Path("../observer/stopped").exists()
Path("consumed.txt").write_text(document)
""",
        hooks={"consume": {"inputs": ["producer/document.txt", "late/**"]}},
    )
    add_hook(
        "late",
        late,
        """from pathlib import Path
assert Path("../consumer/consumed.txt").is_file()
Path("started-after-consumer").touch()
""",
    )

    output = tmp_path / "run"
    bus = create_bus(total_timeout=10.0, name=f"snapshot_output_wait_{tmp_path.name}")

    async def run() -> None:
        task = asyncio.create_task(
            execute_download(
                httpserver.url_for("/document"),
                PluginCatalog.discover(plugins),
                output,
                auto_install=False,
                bus=bus,
                emit_jsonl=False,
                interactive_tty=False,
            ),
        )
        try:
            async with asyncio.timeout(bus.event_timeout):
                ready = await bus.find(ProcessStdoutEvent, plugin_name="producer", past=True, future=True)
                assert ready is not None and "ready before the response body" in ready.line
                # Release on an actual registered wait, not on an assumed
                # scheduling delay. Stock schedules the consumer while the
                # producer is still blocked on HTTP, so the assertion fails.
                while not any(waiter.event_key == "ProcessCompletedEvent" for waiter in bus.find_waiters):
                    assert await bus.find(ProcessEvent, plugin_name="consumer", past=True, future=False) is None
                    await asyncio.sleep(0)
                assert await bus.find(ProcessCompletedEvent, plugin_name="producer", past=True, future=False) is None
                assert not (output / "observer/stopped").exists()
        finally:
            release_body.set()
            try:
                await task
            finally:
                await bus.destroy(clear=False)

    asyncio.run(run())
    assert (output / "consumer/consumed.txt").read_text() == "complete document"
    assert (output / "late/started-after-consumer").is_file()
    assert (output / "observer/stopped").is_file()


def test_process_completion_waits_for_stdout_consumers(tmp_path: Path) -> None:
    real_hook = PluginCatalog.discover()["parse_txt_urls"].hooks[0]

    output_dir = tmp_path / "run" / "stdout_order"
    bus = create_bus(total_timeout=10.0, name=f"process_stdout_order_{tmp_path.name}")
    ProcessService(bus, emit_jsonl=False, interactive_tty=False)
    consumed_stdout = asyncio.Event()
    stdout_listener_started = asyncio.Event()
    release_stdout_listener = asyncio.Event()
    event_order: list[str] = []

    async def on_ProcessStdoutEvent(event: ProcessStdoutEvent) -> None:
        if event.plugin_name != "parse_txt_urls":
            return
        stdout_listener_started.set()
        await release_stdout_listener.wait()
        event_order.append("stdout")
        consumed_stdout.set()

    async def on_ProcessCompletedEvent(event: ProcessCompletedEvent) -> None:
        if event.plugin_name != "parse_txt_urls":
            return
        event_order.append("completed")

    bus.on(ProcessStdoutEvent, on_ProcessStdoutEvent)
    bus.on(ProcessCompletedEvent, on_ProcessCompletedEvent)

    async def run() -> None:
        async def on_SnapshotEvent(snapshot_event: SnapshotEvent) -> None:
            process_event = snapshot_event.emit(
                ProcessEvent(
                    plugin_name="parse_txt_urls",
                    hook_name=real_hook.name,
                    hook_path=str(real_hook.path),
                    hook_args=["--url=https://example.com"],
                    is_background=False,
                    output_dir=str(output_dir),
                    env=os.environ.copy(),
                    timeout=5,
                    event_timeout=10.0,
                    event_handler_timeout=10.0,
                ),
            )
            await (await process_event.now()).event_results_list()
            started = await bus.find(
                ProcessStartedEvent,
                child_of=process_event,
                past=True,
                future=2.0,
            )
            assert isinstance(started, ProcessStartedEvent)
            stdout = await bus.find(
                ProcessStdoutEvent,
                child_of=process_event,
                past=True,
                future=2.0,
            )
            assert isinstance(stdout, ProcessStdoutEvent)
            completed = await bus.find(
                ProcessCompletedEvent,
                child_of=process_event,
                past=True,
                future=2.0,
            )
            assert isinstance(completed, ProcessCompletedEvent)

        bus.on(SnapshotEvent, on_SnapshotEvent)
        snapshot_event = bus.emit(
            SnapshotEvent(
                url="https://example.com",
                snapshot_id="stdout-order",
                output_dir=str(tmp_path / "run"),
            ),
        )
        snapshot_task = asyncio.create_task(snapshot_event.now())
        await asyncio.wait_for(stdout_listener_started.wait(), timeout=5.0)
        assert await bus.find(ProcessCompletedEvent, past=True, future=False, plugin_name="parse_txt_urls") is None
        # The child can exit while a stdout consumer still holds completion.
        started = await bus.find(ProcessStartedEvent, past=True, future=False, plugin_name="parse_txt_urls")
        assert isinstance(started, ProcessStartedEvent)
        await started.subprocess.wait()
        await asyncio.sleep(0.1)
        released_at = datetime.now().timestamp()
        release_stdout_listener.set()
        await (await snapshot_task).event_results_list()
        await bus.wait_until_idle()
        completed = await bus.find(ProcessCompletedEvent, past=True, future=False, plugin_name="parse_txt_urls")
        assert isinstance(completed, ProcessCompletedEvent)
        assert datetime.fromisoformat(completed.end_ts).timestamp() < released_at

    asyncio.run(run())

    assert consumed_stdout.is_set()
    assert event_order[-1] == "completed"
    assert event_order[:-1]
    assert set(event_order[:-1]) == {"stdout"}


def test_download_can_suppress_jsonl_stdout(tmp_path: Path, capsys) -> None:
    plugins = PluginCatalog.discover()
    selected = plugins.select(["wget"])
    results = _run_download(
        "https://archivebox.io/tests/",
        selected,
        tmp_path / "run",
        auto_install=True,
        emit_jsonl=False,
    )
    captured = capsys.readouterr()

    assert next(result for result in results if result.plugin == "wget").status == "succeeded"
    assert captured.out == ""


def test_parse_input_runs_only_opted_in_real_hooks_and_writes_durable_source(tmp_path: Path) -> None:
    selected = PluginCatalog.discover().select(["title", "parse_txt_urls"])
    output_dir = tmp_path / "input"

    snapshots = asyncio.run(
        parse_input(
            "First https://example.com/one then https://example.net/two\n",
            selected,
            output_dir,
        ),
    )

    assert (output_dir / "staticfile" / "stdin.txt").read_text() == ("First https://example.com/one then https://example.net/two\n")
    assert {snapshot.url for snapshot in snapshots} == {
        "https://example.com/one",
        "https://example.net/two",
    }
    assert {snapshot.depth for snapshot in snapshots} == {0}
    assert {snapshot.plugin for snapshot in snapshots} == {"parse_txt_urls"}
    manifest = (output_dir / "index.jsonl").read_text()
    assert '"type": "Snapshot"' not in manifest
    assert '"plugin": "parse_txt_urls"' in manifest
    assert '"plugin": "title"' not in manifest


def test_orchestration_rejects_reusing_a_bus(tmp_path: Path) -> None:
    async def run() -> None:
        bus = create_bus(total_timeout=60.0, name=f"single_run_bus_{tmp_path.name}")
        await execute_download(
            "https://example.com",
            PluginCatalog({}),
            tmp_path / "first",
            auto_install=False,
            emit_jsonl=False,
            interactive_tty=False,
            bus=bus,
        )
        with pytest.raises(RuntimeError, match="create a fresh EventBus"):
            await execute_download(
                "https://example.net",
                PluginCatalog({}),
                tmp_path / "second",
                auto_install=False,
                emit_jsonl=False,
                interactive_tty=False,
                bus=bus,
            )

    asyncio.run(run())


def test_parse_input_rejects_reusing_a_bus(tmp_path: Path) -> None:
    async def run() -> None:
        bus = create_bus(total_timeout=60.0, name=f"single_parse_bus_{tmp_path.name}")
        selected = PluginCatalog.discover().select(["parse_txt_urls"])
        await parse_input("https://example.com/one\n", selected, tmp_path / "first", bus=bus)
        with pytest.raises(RuntimeError, match="create a fresh EventBus"):
            await parse_input("https://example.net/two\n", selected, tmp_path / "second", bus=bus)

    asyncio.run(run())


def test_parse_input_preserves_jsonl_parser_metadata_at_depth_zero(tmp_path: Path) -> None:
    selected = PluginCatalog.discover().select(["parse_jsonl_urls"])
    source = json.dumps(
        {
            "url": "https://example.com/article",
            "title": "An imported article",
            "tags": ["reading", "archive"],
            "bookmarked_at": "2025-01-02T03:04:05+00:00",
        },
    )

    snapshots = asyncio.run(parse_input(source, selected, tmp_path / "jsonl"))

    assert len(snapshots) == 1
    snapshot = snapshots[0]
    assert snapshot.url == "https://example.com/article"
    assert snapshot.depth == 0
    assert snapshot.title == "An imported article"
    assert snapshot.tags == "reading,archive"
    assert snapshot.bookmarked_at == "2025-01-02T03:04:05+00:00"
    assert snapshot.plugin == "parse_jsonl_urls"


def test_nested_snapshot_records_emit_discovery_facts_not_snapshot_commands(tmp_path: Path) -> None:
    bus = create_bus(total_timeout=60.0, name=f"nested_snapshot_events_{tmp_path.name}")
    seen_snapshot_events: list[tuple[int, str]] = []
    seen_discoveries: list[tuple[int, str]] = []
    child_listener_started = asyncio.Event()
    release_child_listener = asyncio.Event()

    async def on_SnapshotEvent(event: SnapshotEvent) -> None:
        seen_snapshot_events.append((event.depth, event.url))

    async def on_SnapshotDiscoveredEvent(event: SnapshotDiscoveredEvent) -> None:
        seen_discoveries.append((event.snapshot.depth, event.snapshot.url))
        child_listener_started.set()
        await release_child_listener.wait()

    bus.on(SnapshotEvent, on_SnapshotEvent)
    bus.on(SnapshotDiscoveredEvent, on_SnapshotDiscoveredEvent)
    ProcessService(bus, emit_jsonl=False, interactive_tty=False)
    snapshot = Snapshot(url="https://example.com", depth=0, id="root-depth-0")
    SnapshotService(
        bus,
        url=snapshot.url,
        snapshot=snapshot,
        output_dir=tmp_path / "run",
        catalog=PluginCatalog({}),
        config=_runtime_config(CRAWL_DIR=tmp_path / "run"),
        snapshot_phase_timeout=60.0,
        snapshot_cleanup_phase_timeout=60.0,
    )

    crawl_start_event = CrawlStartEvent(
        url=snapshot.url,
        snapshot_id=snapshot.id,
        output_dir=str(tmp_path / "run"),
    )
    root_event = SnapshotEvent(
        url=snapshot.url,
        snapshot_id=snapshot.id,
        output_dir=str(tmp_path / "run"),
        depth=snapshot.depth,
        event_parent_id=crawl_start_event.event_id,
    )
    process_event = ProcessEvent(
        plugin_name="producer",
        hook_name="on_Snapshot__10_emit_nested",
        hook_path=_real_hook_path("parse_html_urls", "on_Snapshot__70_parse_html_urls"),
        hook_args=[],
        is_background=False,
        output_dir=str(tmp_path / "run" / "producer"),
        env={},
        timeout=60,
        event_parent_id=root_event.event_id,
    )
    stdout_event = ProcessStdoutEvent(
        line='{"type":"Snapshot","id":"child-depth-1","url":"https://example.com/child","depth":999}',
        plugin_name="producer",
        hook_name="on_Snapshot__10_emit_nested",
        output_dir=str(tmp_path / "run" / "producer"),
        event_parent_id=process_event.event_id,
    )

    async def run() -> None:
        await bus.emit(MachineEvent(config={"CRAWL_DIR": str(tmp_path / "run")}, config_type="user")).now()
        await bus.emit(crawl_start_event).now()
        await bus.emit(root_event).now()
        await bus.emit(process_event).now()
        stdout_task = asyncio.create_task(bus.emit(stdout_event).now())
        await asyncio.wait_for(child_listener_started.wait(), timeout=5.0)
        completed_without_waiting = False
        try:
            await asyncio.wait_for(asyncio.shield(stdout_task), timeout=1.0)
            completed_without_waiting = True
        finally:
            release_child_listener.set()
            await stdout_task
        await bus.wait_until_idle()
        assert completed_without_waiting

    asyncio.run(run())
    assert seen_snapshot_events == [(0, "https://example.com")]
    assert seen_discoveries == [(1, "https://example.com/child")]


def test_discovered_snapshot_depth_increments_from_parent_snapshot(tmp_path: Path) -> None:
    bus = create_bus(total_timeout=60.0, name=f"discovered_snapshot_depth_{tmp_path.name}")
    seen_discoveries: list[tuple[int, str]] = []

    async def on_SnapshotDiscoveredEvent(event: SnapshotDiscoveredEvent) -> None:
        seen_discoveries.append((event.snapshot.depth, event.snapshot.url))

    bus.on(SnapshotDiscoveredEvent, on_SnapshotDiscoveredEvent)
    ProcessService(bus, emit_jsonl=False, interactive_tty=False)
    snapshot = Snapshot(url="https://example.com/parent", depth=2, id="parent-depth-2")
    SnapshotService(
        bus,
        url=snapshot.url,
        snapshot=snapshot,
        output_dir=tmp_path / "run",
        catalog=PluginCatalog({}),
        config=_runtime_config(CRAWL_DIR=tmp_path / "run"),
        snapshot_phase_timeout=60.0,
        snapshot_cleanup_phase_timeout=60.0,
    )

    crawl_start_event = CrawlStartEvent(
        url=snapshot.url,
        snapshot_id=snapshot.id,
        output_dir=str(tmp_path / "run"),
    )
    root_event = SnapshotEvent(
        url=snapshot.url,
        snapshot_id=snapshot.id,
        output_dir=str(tmp_path / "run"),
        depth=snapshot.depth,
        event_parent_id=crawl_start_event.event_id,
    )
    process_event = ProcessEvent(
        plugin_name="producer",
        hook_name="on_Snapshot__10_emit_nested",
        hook_path=_real_hook_path("parse_html_urls", "on_Snapshot__70_parse_html_urls"),
        hook_args=[],
        is_background=False,
        output_dir=str(tmp_path / "run" / "producer"),
        env={},
        timeout=60,
        event_parent_id=root_event.event_id,
    )
    stdout_event = ProcessStdoutEvent(
        line='{"type":"Snapshot","id":"child-depth-3","url":"https://example.com/grandchild","depth":999}',
        plugin_name="producer",
        hook_name="on_Snapshot__10_emit_nested",
        output_dir=str(tmp_path / "run" / "producer"),
        event_parent_id=process_event.event_id,
    )

    async def run() -> None:
        await bus.emit(MachineEvent(config={"CRAWL_DIR": str(tmp_path / "run")}, config_type="user")).now()
        await bus.emit(crawl_start_event).now()
        await bus.emit(root_event).now()
        await bus.emit(process_event).now()
        await bus.emit(stdout_event).now()
        await bus.wait_until_idle()

    asyncio.run(run())
    assert seen_discoveries == [(3, "https://example.com/grandchild")]


def test_inline_archive_result_collects_current_output_files(tmp_path: Path) -> None:
    bus = create_bus(total_timeout=60.0, name=f"inline_archive_result_output_files_{tmp_path.name}")
    seen_archive_results: list[ArchiveResultEvent] = []

    async def on_ArchiveResultEvent(event: ArchiveResultEvent) -> None:
        seen_archive_results.append(event)

    bus.on(ArchiveResultEvent, on_ArchiveResultEvent)
    ProcessService(bus, emit_jsonl=False, interactive_tty=False)
    ArchiveResultService(bus, emit_jsonl=False)

    wget_hook = PluginCatalog.discover()["wget"].hooks[0]
    wget_binary = _resolve_real_wget_binary(tmp_path)
    run_dir = tmp_path / "run"
    process_env = {
        **os.environ,
        **{str(key): str(value) for key, value in wget_binary.env.items()},
        "SNAP_DIR": str(run_dir),
        "WGET_BINARY": str(wget_binary.abspath),
        "WGET_WARC_ENABLED": "false",
    }

    crawl_start_event = CrawlStartEvent(
        url="https://archivebox.io/tests/",
        snapshot_id="snap-inline-output-files",
        output_dir=str(tmp_path / "run"),
    )
    snapshot_event = SnapshotEvent(
        url="https://archivebox.io/tests/",
        snapshot_id="snap-inline-output-files",
        output_dir=str(tmp_path / "run"),
        event_parent_id=crawl_start_event.event_id,
    )
    process_event = ProcessEvent(
        plugin_name="wget",
        hook_name=wget_hook.name,
        hook_path=str(wget_hook.path),
        hook_args=["--url=https://archivebox.io/tests/"],
        is_background=False,
        output_dir=str(run_dir / "wget"),
        env=process_env,
        timeout=60,
        event_parent_id=snapshot_event.event_id,
    )

    async def run() -> None:
        await bus.emit(crawl_start_event).now()
        await bus.emit(snapshot_event).now()
        await bus.emit(process_event).now()
        await bus.wait_until_idle()

    asyncio.run(run())

    assert len(seen_archive_results) == 1
    assert seen_archive_results[0].status == "succeeded"
    assert "archivebox.io/tests/index.html" in [output_file.path for output_file in seen_archive_results[0].output_files]
    assert (run_dir / "wget" / "archivebox.io" / "tests" / "index.html").is_file()


def test_git_recapture_keeps_unchanged_checkout_files_in_result(tmp_path: Path) -> None:
    """Fetching the same commit retains files that still belong to the capture."""
    output_dir = tmp_path / "run"
    catalog = PluginCatalog.discover()
    for _attempt in range(2):
        results = _run_download(
            "https://github.com/ArchiveBox/abxpkg",
            catalog,
            output_dir,
            selected_plugins=["git"],
            emit_jsonl=False,
            interactive_tty=False,
        )
        result = next(result for result in reversed(results) if result.plugin == "git")
        assert result.status == "succeeded", result.error
        readme = output_dir / "git" / "README.md"
        assert readme.is_file()
        files = {output_file.path: output_file for output_file in result.output_files}
        assert "README.md" in files
        assert files["README.md"].size == readme.stat().st_size


def test_offline_article_parsers_release_browser_before_parsing_saved_html(tmp_path: Path) -> None:
    """Saved-HTML parsing must not compete with a live renderer for memory."""
    parsers = ("defuddle", "mercury", "htmltotext", "trafilatura")
    output_dir = tmp_path / "capture"
    bus = create_bus(total_timeout=120.0, name=f"offline_article_cleanup_{tmp_path.name}")
    lifecycle: list[tuple[str, str, str]] = []
    source_hashes: list[str] = []

    async def on_ProcessStartedEvent(event: ProcessStartedEvent) -> None:
        lifecycle.append(("started", event.plugin_name, event.hook_name))
        if event.plugin_name in parsers:
            source_hashes.append(hashlib.sha256((output_dir / "dom/output.html").read_bytes()).hexdigest())

    async def on_ProcessCompletedEvent(event: ProcessCompletedEvent) -> None:
        lifecycle.append(("completed", event.plugin_name, event.hook_name))

    bus.on(ProcessStartedEvent, on_ProcessStartedEvent)
    bus.on(ProcessCompletedEvent, on_ProcessCompletedEvent)
    text = "Saved article consumers retain every paragraph after the browser releases its live document."
    with HTTPServer(threaded=True) as server:
        server.expect_request("/").respond_with_data(
            "<!doctype html><title>Offline article memory lifecycle</title><article>"
            "<h1>Offline article memory lifecycle</h1>" + f"<p>{text}</p>" * 12 + '<a href="/related">Related article</a></article>',
            content_type="text/html",
        )
        results = _run_download(
            server.url_for("/"),
            PluginCatalog.discover(),
            output_dir,
            selected_plugins=["dom", "screenshot", "parse_dom_outlinks", *parsers],
            config_overrides={"TIMEOUT": 30},
            bus=bus,
            emit_jsonl=False,
            interactive_tty=False,
        )
    for plugin in ("dom", "screenshot", "parse_dom_outlinks", *parsers):
        assert next(result for result in results if result.plugin == plugin).status == "succeeded"
    assert (output_dir / "screenshot/screenshot.png").read_bytes().startswith(b"\x89PNG\r\n\x1a\n")
    assert "/related" in (output_dir / "parse_dom_outlinks/urls.jsonl").read_text()
    source_hash = hashlib.sha256((output_dir / "dom/output.html").read_bytes()).hexdigest()
    assert source_hashes == [source_hash] * len(parsers)
    tab_completed = next(i for i, row in enumerate(lifecycle) if row[0] == "completed" and row[2].startswith("on_Snapshot__01_chrome_tab"))
    outlinks_completed = next(i for i, row in enumerate(lifecycle) if row[:2] == ("completed", "parse_dom_outlinks"))
    for plugin in parsers:
        content = (
            output_dir
            / plugin
            / ("htmltotext.txt" if plugin == "htmltotext" else "content.html" if plugin in {"defuddle", "mercury"} else "content.txt")
        )
        assert text in content.read_text()
        started = next(i for i, row in enumerate(lifecycle) if row[:2] == ("started", plugin))
        assert outlinks_completed < started
        assert tab_completed < started


def test_managed_launcher_does_not_pin_later_discovery(tmp_path: Path) -> None:
    from abxpkg import UvProvider

    plugin = PluginCatalog.discover()["gallerydl"]
    lib_dir = Path(os.environ["ABXPKG_LIB_DIR"])
    installed = UvProvider(install_root=lib_dir / "uv", min_release_age=0).install("gallery-dl")
    assert installed and installed.loaded_abspath
    launcher = installed.loaded_abspath
    assert launcher.is_file()

    def request_name(path: Path) -> str:
        return get_required_binary_requests(
            plugin,
            plugin.config.required_binaries,
            overrides={**get_initial_env(), "GALLERYDL_BINARY": str(path)},
        )[0]["name"]

    # ArchiveBox persists resolved launchers. A newly available host package
    # must be considered on the next install, even when the old file exists.
    assert request_name(launcher) == "gallery-dl"
    explicit = tmp_path / "gallery-dl"
    explicit.symlink_to(launcher)
    assert request_name(explicit) == str(explicit)
    os.environ["GALLERYDL_BINARY"] = str(launcher)
    assert request_name(launcher) == str(launcher)


def test_warm_hook_uses_cached_interpreter(tmp_path):
    hook = PluginCatalog.discover()["parse_txt_urls"].filter_hooks("Snapshot")[0]
    source = tmp_path / "bookmarks.txt"
    source.write_text("https://archivebox.io/\n")
    # Import timing distinguishes the extra abxpkg launcher from the Python
    # interpreter running the parser, without depending on wall-clock speed.
    env = {**os.environ, "ABXPKG_LIB_DIR": str(tmp_path / "lib"), "PYTHONPROFILEIMPORTTIME": "1"}
    for run in ("cold", "warm"):
        snapshot = tmp_path / run
        result = asyncio.run(
            execute_hook(
                hook,
                output_dir=snapshot / hook.plugin_name,
                env={**env, "SNAP_DIR": str(snapshot)},
                arguments={"url": source.as_uri()},
            ),
        )
        assert result.exit_code == 0, result.stderr
        assert "https://archivebox.io/" in (snapshot / hook.plugin_name / "urls.jsonl").read_text()
        assert "import time:" in result.stderr
        assert ("abxpkg.cli" in result.stderr) == (run == "cold")


def test_each_consumes_each_published_path_once(tmp_path: Path) -> None:
    source = tmp_path / "links.html"
    source.write_text('<a href="https://archivebox.io/">https://archivebox.io/</a>')
    output_dir = tmp_path / "run"
    selected = PluginCatalog.discover().select(["parse_txt_urls", "parse_html_urls", "hashes"])
    rule = selected["hashes"].config.hooks["hashes"]
    rule.inputs = ["parse_*/urls.jsonl"]
    rule.run = "each"
    bus = create_bus(total_timeout=120.0, name=f"published_files_{tmp_path.name}")
    sources = []

    async def on_ProcessEvent(event: ProcessEvent) -> None:
        if event.plugin_name == "hashes":
            sources.extend(Path(arg.removeprefix("--source=")) for arg in event.hook_args if arg.startswith("--source="))

    bus.on(ProcessEvent, on_ProcessEvent)
    results = _run_download(source.as_uri(), selected, output_dir, auto_install=False, bus=bus)
    expected = [output_dir / name / "urls.jsonl" for name in ("parse_html_urls", "parse_txt_urls")]
    assert all(path.is_file() for path in expected), [(r.plugin, r.status, r.output_str) for r in results]
    assert sorted(sources) == expected
    manifest = json.loads((output_dir / "hashes/hashes.json").read_text())
    hashes = {item["path"]: item["hash"] for item in manifest["files"]}
    for path in expected:
        assert hashes[str(path.relative_to(output_dir))] == hashlib.sha256(path.read_bytes()).hexdigest()
