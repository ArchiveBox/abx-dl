import asyncio
import importlib.metadata
import json
import os
from pathlib import Path

import pytest

from abx_dl.config import get_initial_env, get_required_binary_requests
from abx_dl.events import InstallEvent, MachineEvent
from abx_dl.catalog import PluginCatalog, PluginConfigResolver
from abx_dl.models import Plugin, PluginConfig, RequiredBinary, Snapshot
from abx_dl.orchestrator import compute_install_phase_timeout, create_bus, get_install_plugins, publish_config_events, run_install_event
from abx_dl.services.binary_service import PluginBinariesService, PluginBinaryEnvService
from abxpkg.binary_service import BinaryEvent, BinaryRequestEvent, BinaryService


def test_install_phase_timeout_uses_largest_sequential_binary_lane_budget() -> None:
    plugins = PluginCatalog.discover()
    selected = [plugins["chrome"], plugins["claudecode"], plugins["ytdlp"]]

    assert (
        compute_install_phase_timeout(
            selected,
            {
                "CHROME_TIMEOUT": 420,
                "CLAUDECODE_TIMEOUT": 540,
                "YTDLP_TIMEOUT": 700,
            },
        )
        == 1660.0
    )


def test_install_event_resolves_plugin_binaries_through_abxpkg(tmp_path: Path) -> None:
    plugins = PluginCatalog.discover()
    selected = {name: plugins[name] for name in ("git", "wget")}
    snapshot = Snapshot(url="")
    run_dir = tmp_path / "run"
    managed_lib_dir = tmp_path / "lib"
    bus = create_bus(total_timeout=60.0, name=f"install_phase_concurrent_binaries_{tmp_path.name}")
    PluginBinariesService(
        bus,
        catalog=PluginCatalog(selected),
        auto_install=True,
        install_plugins=list(selected.values()),
        output_dir=run_dir,
        snapshot=snapshot,
    )
    PluginBinaryEnvService(bus, catalog=PluginCatalog(selected))
    BinaryService(bus, auto_install=False)
    request_events: list[BinaryRequestEvent] = []
    binary_events: list[BinaryEvent] = []
    machine_events: list[MachineEvent] = []

    async def on_BinaryRequestEvent(event: BinaryRequestEvent) -> None:
        request_events.append(event)

    async def on_MachineEvent(event: MachineEvent) -> None:
        machine_events.append(event)

    async def on_BinaryEvent(event: BinaryEvent) -> None:
        binary_events.append(event)

    bus.on(BinaryRequestEvent, on_BinaryRequestEvent)
    bus.on(BinaryEvent, on_BinaryEvent)
    bus.on(MachineEvent, on_MachineEvent)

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
        await run_install_event(bus, snapshot, run_dir, 60.0)
        assert [event.extra_context["plugin_name"] for event in request_events] == list(selected)
        assert all(event.auto_install for event in request_events)
        assert len(await bus.filter(InstallEvent, past=True, future=False)) == 1
        await bus.wait_until_idle()

    asyncio.run(run())

    for name, config_key in (("git", "GIT_BINARY"), ("wget", "WGET_BINARY")):
        assert any(event.extra_context.get("plugin_name") == name and event.name == name for event in request_events)
        binary_event = next(event for event in reversed(binary_events) if event.name == name)
        assert binary_event.version
        assert binary_event.binprovider == "env"
        assert Path(binary_event.abspath) == managed_lib_dir / "env" / "bin" / name
        assert Path(binary_event.abspath).is_file()
        assert any(
            event.config_type == "derived"
            and event.method == "update"
            and event.key == f"config/{config_key}"
            and event.value == binary_event.abspath
            for event in machine_events
        )


def test_install_event_resolves_plugin_binaries_in_config_order(tmp_path: Path) -> None:
    plugin_dir = tmp_path / "ordered"
    plugin_dir.mkdir()
    (plugin_dir / "config.json").write_text(
        '{"type": "object", "properties": {}}\n',
    )
    plugin = Plugin(
        name="ordered",
        path=plugin_dir,
        config=PluginConfig(
            required_binaries=[
                RequiredBinary(name="bash"),
                RequiredBinary(name="sh", binproviders="env"),
            ],
        ),
    )
    request_records = get_required_binary_requests(
        plugin,
        plugin.config.required_binaries,
        overrides=get_initial_env(),
        derived_overrides={},
        run_output_dir=tmp_path / "run",
    )
    assert "binproviders" not in request_records[0]
    assert request_records[1]["binproviders"] == "env"
    plugins = {plugin.name: plugin}
    snapshot = Snapshot(url="")
    run_dir = tmp_path / "run"
    managed_lib_dir = tmp_path / "lib"
    bus = create_bus(total_timeout=60.0, name=f"install_phase_ordered_binaries_{tmp_path.name}")
    PluginBinariesService(
        bus,
        catalog=PluginCatalog(plugins),
        auto_install=True,
        install_plugins=[plugin],
        output_dir=run_dir,
        snapshot=snapshot,
    )
    PluginBinaryEnvService(bus, catalog=PluginCatalog(plugins))
    BinaryService(bus, auto_install=False)
    events_seen: list[tuple[str, str]] = []

    async def on_BinaryRequestEvent(event: BinaryRequestEvent) -> None:
        events_seen.append(("request", event.name))

    async def on_BinaryEvent(event: BinaryEvent) -> None:
        events_seen.append(("binary", event.name))

    bus.on(BinaryRequestEvent, on_BinaryRequestEvent)
    bus.on(BinaryEvent, on_BinaryEvent)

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
        await bus.emit(
            InstallEvent(
                url="",
                snapshot_id=snapshot.id,
                output_dir=str(run_dir),
            ),
        ).now()
        await bus.wait_until_idle()

    asyncio.run(run())

    assert events_seen.index(("binary", "bash")) < events_seen.index(("request", "sh"))


def test_install_event_does_not_feed_derived_binary_paths_back_into_requests(tmp_path: Path) -> None:
    plugin_dir = tmp_path / "derived_order"
    plugin_dir.mkdir()
    properties = {
        "DERIVED_ORDER_ENABLED": {"type": "boolean", "default": True},
        "BASH_BINARY": {"type": "string", "default": "bash"},
    }
    (plugin_dir / "config.json").write_text(
        json.dumps({"type": "object", "properties": properties}) + "\n",
    )
    plugin = Plugin(
        name="derived_order",
        path=plugin_dir,
        config=PluginConfig(
            properties=properties,
            required_binaries=[
                RequiredBinary(name="{BASH_BINARY}", binproviders="env"),
                RequiredBinary(name="{BASH_BINARY}", binproviders="env"),
            ],
        ),
    )
    snapshot = Snapshot(url="")
    run_dir = tmp_path / "run"
    managed_lib_dir = tmp_path / "lib"
    bus = create_bus(total_timeout=60.0, name=f"install_phase_derived_order_{tmp_path.name}")
    PluginBinariesService(
        bus,
        catalog=PluginCatalog({plugin.name: plugin}),
        auto_install=True,
        install_plugins=[plugin],
        output_dir=run_dir,
        snapshot=snapshot,
    )
    PluginBinaryEnvService(bus, catalog=PluginCatalog({plugin.name: plugin}))
    BinaryService(bus, auto_install=False)
    request_events: list[BinaryRequestEvent] = []

    async def on_BinaryRequestEvent(event: BinaryRequestEvent) -> None:
        request_events.append(event)

    bus.on(BinaryRequestEvent, on_BinaryRequestEvent)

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
        await bus.emit(
            InstallEvent(
                url="",
                snapshot_id=snapshot.id,
                output_dir=str(run_dir),
            ),
        ).now()
        await bus.wait_until_idle()

    asyncio.run(run())

    assert len(request_events) == 2
    assert request_events[0].base_env is not None
    assert request_events[1].base_env is not None
    assert request_events[0].base_env["BASH_BINARY"] == "bash"
    assert request_events[1].base_env["BASH_BINARY"] == "bash"


def test_install_event_preserves_binary_overrides_and_plugin_context(tmp_path: Path) -> None:
    plugins = PluginCatalog.discover()
    selected = {name: plugins[name] for name in ("chrome", "ytdlp", "opendataloader", "archivewebpage")}
    snapshot = Snapshot(url="")
    run_dir = tmp_path / "run"
    managed_lib_dir = tmp_path / "lib"

    async def collect_requests(*, no_cache: bool) -> list[BinaryRequestEvent]:
        bus = create_bus(
            total_timeout=60.0,
            name=f"install_phase_chrome_abxbus_{tmp_path.name}_{no_cache}",
        )
        PluginBinariesService(
            bus,
            catalog=PluginCatalog(selected),
            auto_install=False,
            install_plugins=list(selected.values()),
            output_dir=run_dir,
            snapshot=snapshot,
        )
        request_events: list[BinaryRequestEvent] = []

        async def on_BinaryRequestEvent(event: BinaryRequestEvent) -> None:
            request_events.append(event)

        bus.on(BinaryRequestEvent, on_BinaryRequestEvent)
        config = {
            **get_initial_env(),
            "ABXPKG_LIB_DIR": str(managed_lib_dir),
            "OPENDATALOADER_ENABLED": "true",
            "ARCHIVEWEBPAGE_ENABLED": "true",
        }
        if no_cache:
            config["ABXPKG_NO_CACHE"] = "1"
        await bus.emit(
            MachineEvent(
                config=config,
                config_type="user",
            ),
        ).now()
        await bus.emit(
            MachineEvent(
                config={},
                config_type="derived",
            ),
        ).now()
        await bus.emit(
            InstallEvent(
                url="",
                snapshot_id=snapshot.id,
                output_dir=str(run_dir),
            ),
        ).now()
        await bus.wait_until_idle()
        return request_events

    request_events = asyncio.run(collect_requests(no_cache=False))
    abxbus_request = next(event for event in request_events if event.name == "abxbus")
    assert abxbus_request.no_cache is None
    # The uv install pin must not impose an upper bound on an existing OpenDataLoader.
    opendataloader_request = next(event for event in request_events if event.name == "opendataloader-pdf")
    opendataloader_binary = next(
        binary for binary in selected["opendataloader"].config.required_binaries if binary.name == "{OPENDATALOADER_BINARY}"
    )
    assert opendataloader_binary.min_version
    assert opendataloader_binary.max_version is None
    assert opendataloader_request.min_version == opendataloader_binary.min_version
    assert opendataloader_request.max_version == opendataloader_binary.max_version
    assert opendataloader_request.overrides is not None
    assert opendataloader_request.overrides["uv"]["install_args"] == opendataloader_binary.overrides["uv"]["install_args"]
    # The extension requires an exact version for its checksummed archive.
    extension = next(binary for binary in selected["archivewebpage"].config.required_binaries if binary.name == "archivewebpage")
    extension_request = next(event for event in request_events if event.name == "archivewebpage")
    assert extension.min_version
    assert extension.max_version == extension.min_version
    assert extension_request.min_version == extension.min_version
    assert extension_request.max_version == extension.max_version
    assert abxbus_request.binproviders == "env,pnpm"
    abxbus_version = importlib.metadata.version("abxbus")
    assert abxbus_request.min_version == abxbus_version
    assert abxbus_request.min_release_age == 0
    assert abxbus_request.overrides == {
        "env": {"library_names": ["abxbus"]},
        "pnpm": {
            "install_root": str(managed_lib_dir / "pnpm" / "packages" / "abxbus"),
            "min_release_age": 0,
            "install_args": [f"abxbus@{abxbus_version}"],
            "abspath": str(managed_lib_dir / "pnpm" / "packages" / "abxbus" / "node_modules" / "abxbus" / "dist" / "cjs" / "index.js"),
            "version": abxbus_version,
            "postinstall_scripts": True,
        },
    }
    no_cache_request = next(event for event in asyncio.run(collect_requests(no_cache=True)) if event.name == "abxbus")
    assert no_cache_request.no_cache is True
    node_requests = [event for event in request_events if event.name == "node"]
    assert {event.extra_context.get("plugin_name") for event in node_requests} == {"chrome", "ytdlp"}


def test_install_event_excludes_opencode_when_route_is_disabled(tmp_path: Path) -> None:
    plugins = PluginCatalog.discover(runtime="archivebox")
    plugin = plugins["opencode"]
    snapshot = Snapshot(url="")
    run_dir = tmp_path / "run"
    managed_lib_dir = tmp_path / "lib"
    bus = create_bus(total_timeout=60.0, name=f"install_phase_opencode_disabled_{tmp_path.name}")
    PluginBinariesService(
        bus,
        catalog=PluginCatalog({"opencode": plugin}),
        auto_install=False,
        install_plugins=[plugin],
        output_dir=run_dir,
        snapshot=snapshot,
    )
    request_events: list[BinaryRequestEvent] = []

    async def on_BinaryRequestEvent(event: BinaryRequestEvent) -> None:
        request_events.append(event)

    bus.on(BinaryRequestEvent, on_BinaryRequestEvent)

    async def run() -> None:
        await bus.emit(
            MachineEvent(
                config={
                    **get_initial_env(),
                    "ABXPKG_LIB_DIR": str(managed_lib_dir),
                    "OPENCODE_ENABLED": False,
                },
                config_type="user",
            ),
        ).now()
        await bus.emit(
            MachineEvent(
                config={},
                config_type="derived",
            ),
        ).now()
        await bus.emit(
            InstallEvent(
                url="",
                snapshot_id=snapshot.id,
                output_dir=str(run_dir),
            ),
        ).now()
        await bus.wait_until_idle()

    asyncio.run(run())

    assert not [event for event in request_events if event.extra_context.get("plugin_name") == "opencode" and event.name == "opencode"]


@pytest.mark.parametrize("enabled", [True, False])
def test_install_event_respects_capture_dependencies_with_disabled_server(tmp_path: Path, enabled: bool) -> None:
    from abx_dl.cli import _count_install_requests

    catalog = PluginCatalog.discover(runtime="archivebox")
    # Exercise a real capture that relies entirely on another plugin's binaries.
    capture, dependency = next(
        (plugin, catalog[name])
        for plugin in catalog.values()
        if plugin.filter_hooks("Snapshot") and not plugin.config.required_binaries
        for name in plugin.config.required_plugins
        if catalog[name].config.properties.get(catalog[name].enabled_key, {}).get("x-scope") == "server"
        and catalog[name].config.required_binaries
    )
    selected = catalog.select([capture.name])
    config = {capture.enabled_key: enabled, dependency.enabled_key: False}
    snapshot = Snapshot(url="")
    bus = create_bus(total_timeout=60.0, name=f"install_dependency_{tmp_path.name}")
    PluginBinariesService(
        bus,
        catalog=selected,
        auto_install=True,
        install_plugins=get_install_plugins(selected),
        output_dir=tmp_path,
        snapshot=snapshot,
    )

    async def run() -> None:
        await publish_config_events(bus, config)
        await run_install_event(bus, snapshot, tmp_path, 60.0)
        requests = await bus.filter(BinaryRequestEvent, past=True, future=False)
        binaries = [event for event in requests if event.extra_context["plugin_name"] == dependency.name]
        assert len(binaries) == (len(dependency.config.required_binaries) if enabled else 0)
        for event in binaries:
            assert event.auto_install
            assert event.base_env is not None
            assert event.base_env[dependency.enabled_key] == "False"
        await bus.wait_until_idle()

    asyncio.run(run())
    resolver = PluginConfigResolver(selected)
    for names in (resolver.enabled_plugin_names_from_flat(config), resolver.enabled_plugin_names(user_config=config)):
        assert (capture.name in names) is enabled
        assert (dependency.name in names) is enabled
    # The CLI progress total uses the caller's environment before a bus exists.
    os.environ.update({key: str(value) for key, value in config.items()})
    assert _count_install_requests(selected) == (len(dependency.config.required_binaries) if enabled else 0)


def test_install_event_revalidates_derived_binary_requests_for_persistence(tmp_path: Path) -> None:
    plugin = PluginCatalog.discover()["wget"]
    snapshot = Snapshot(url="")
    run_dir = tmp_path / "run"
    managed_lib_dir = tmp_path / "lib"
    bus = create_bus(total_timeout=60.0, name=f"install_phase_cached_persist_{tmp_path.name}")
    PluginBinariesService(
        bus,
        catalog=PluginCatalog({"wget": plugin}),
        auto_install=False,
        install_plugins=[plugin],
        output_dir=run_dir,
        snapshot=snapshot,
    )
    PluginBinaryEnvService(bus, catalog=PluginCatalog({"wget": plugin}))
    BinaryService(bus, auto_install=False)
    request_events: list[BinaryRequestEvent] = []
    binary_events: list[BinaryEvent] = []

    async def on_BinaryRequestEvent(event: BinaryRequestEvent) -> None:
        request_events.append(event)

    async def on_BinaryEvent(event: BinaryEvent) -> None:
        binary_events.append(event)

    bus.on(BinaryRequestEvent, on_BinaryRequestEvent)
    bus.on(BinaryEvent, on_BinaryEvent)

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
        await bus.emit(
            BinaryRequestEvent(
                name="wget",
                binproviders="env,apt,brew",
                extra_context={
                    "plugin_name": "wget",
                    "hook_name": "",
                    "output_dir": str(run_dir / "wget"),
                    "binary_id": "initial-wget-resolution",
                    "machine_id": "",
                },
            ),
        ).now()
        await bus.wait_until_idle()
        resolved_wget = next(event for event in reversed(binary_events) if event.name == "wget")
        assert Path(resolved_wget.abspath).is_file()
        await bus.emit(
            InstallEvent(
                url="",
                snapshot_id=snapshot.id,
                output_dir=str(run_dir),
            ),
        ).now()
        await bus.wait_until_idle()

    asyncio.run(run())

    wget_requests = [event for event in request_events if event.extra_context.get("plugin_name") == "wget" and event.name == "wget"]
    wget_events = [event for event in binary_events if event.name == "wget"]
    assert len(wget_requests) >= 2
    assert len(wget_events) >= 2
    assert wget_events[-1].version
    assert wget_events[-1].binprovider == "env"
    assert Path(wget_events[-1].abspath) == managed_lib_dir / "env" / "bin" / "wget"
    assert Path(wget_events[-1].abspath).resolve() == Path(wget_events[0].abspath).resolve()


def test_install_event_resolves_real_plugin_override_paths(tmp_path: Path) -> None:
    plugin = PluginCatalog.discover()["parse_rss_urls"]
    snapshot = Snapshot(url="")
    run_dir = tmp_path / "run"
    managed_lib_dir = tmp_path / "lib"
    bus = create_bus(total_timeout=60.0, name=f"install_phase_override_metadata_{tmp_path.name}")
    PluginBinariesService(
        bus,
        catalog=PluginCatalog({plugin.name: plugin}),
        auto_install=False,
        install_plugins=[plugin],
        output_dir=run_dir,
        snapshot=snapshot,
    )
    request_events: list[BinaryRequestEvent] = []

    async def on_BinaryRequestEvent(event: BinaryRequestEvent) -> None:
        request_events.append(event)

    bus.on(BinaryRequestEvent, on_BinaryRequestEvent)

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
        await bus.emit(
            InstallEvent(
                url="",
                snapshot_id=snapshot.id,
                output_dir=str(run_dir),
            ),
        ).now()
        await bus.wait_until_idle()

    asyncio.run(run())

    request = next(event for event in request_events if event.name == "feedparser")
    required_binary = next(binary for binary in plugin.config.required_binaries if binary.name == "feedparser")
    expected_uv_overrides = dict(required_binary.overrides["uv"])
    expected_uv_overrides["install_root"] = str(managed_lib_dir / "uv" / "packages" / "parse_rss_urls-6.0.14")
    assert request.binproviders == "env,uv"
    assert request.overrides == {
        "env": {"library_names": ["feedparser"]},
        "uv": expected_uv_overrides,
    }
    assert "provider_metadata" not in request.extra_context
    assert "raw_overrides" not in request.extra_context


def test_chromewebstore_install_preflight_uses_shared_cache_without_persona_duplicate(tmp_path: Path) -> None:
    plugins = PluginCatalog.discover()
    plugin = plugins["archivewebpage"]
    snapshot = Snapshot(url="")
    run_dir = tmp_path / "run"
    managed_lib_dir = tmp_path / "lib"
    personas_dir = tmp_path / "personas"
    extensions_dir = managed_lib_dir / "chromewebstore" / "extensions"

    bus = create_bus(total_timeout=60.0, name=f"chromewebstore_shared_cache_{tmp_path.name}")
    PluginBinariesService(
        bus,
        catalog=PluginCatalog({"archivewebpage": plugin}),
        auto_install=True,
        install_plugins=[plugin],
        output_dir=run_dir,
        snapshot=snapshot,
    )
    PluginBinaryEnvService(bus, catalog=PluginCatalog({"archivewebpage": plugin}))
    BinaryService(bus, auto_install=False)
    binary_events: list[BinaryEvent] = []

    async def on_BinaryEvent(event: BinaryEvent) -> None:
        binary_events.append(event)

    bus.on(BinaryEvent, on_BinaryEvent)

    async def run() -> None:
        await bus.emit(
            MachineEvent(
                config={
                    **get_initial_env(),
                    "ABXPKG_LIB_DIR": str(managed_lib_dir),
                    "PERSONAS_DIR": str(personas_dir),
                    "ARCHIVEWEBPAGE_ENABLED": "true",
                },
                config_type="user",
            ),
        ).now()
        await bus.emit(
            InstallEvent(
                url="",
                snapshot_id=snapshot.id,
                output_dir=str(run_dir),
            ),
        ).now()
        await bus.wait_until_idle()

    asyncio.run(run())

    cache_record_path = extensions_dir / "archivewebpage.extension.json"
    archivewebpage_events = [event for event in binary_events if event.name == "archivewebpage"]
    assert archivewebpage_events
    assert archivewebpage_events[-1].abspath == str(cache_record_path)
    assert archivewebpage_events[-1].env["CHROMEWEBSTORE_EXTENSIONS_DIR"] == str(extensions_dir)
    metadata = json.loads(cache_record_path.read_text())
    assert metadata["webstore_id"] == "fpeoodllldobpkbkabpblcfaogecpndd"
    manifest_path = Path(metadata["unpacked_path"]) / "manifest.json"
    assert manifest_path.exists()
    assert json.loads(manifest_path.read_text())["version"] == archivewebpage_events[-1].version
    assert not (personas_dir / "Default" / "chrome_extensions").exists()


@pytest.mark.parametrize("auto_install", [True, False])
def test_download_resolves_dependencies_once_during_setup(httpserver, tmp_path: Path, auto_install: bool) -> None:
    from abx_dl.events import CrawlEvent, CrawlSetupEvent, CrawlStartEvent, ProcessEvent
    from abx_dl.orchestrator import download

    httpserver.expect_request("/").respond_with_data("<title>ArchiveBox</title>", content_type="text/html")
    url = httpserver.url_for("/")
    catalog = PluginCatalog.discover().select(["wget"])
    bus = create_bus(name=f"download_setup_{tmp_path.name}")
    output_dir = tmp_path / "run"
    asyncio.run(download(url, catalog, output_dir, bus=bus, auto_install=auto_install, emit_jsonl=False))

    history = list(bus.event_history.values())
    [crawl] = [event for event in history if isinstance(event, CrawlEvent)]
    [setup] = [event for event in history if isinstance(event, CrawlSetupEvent)]
    installs = [event for event in history if isinstance(event, InstallEvent)]
    [start] = [event for event in history if isinstance(event, CrawlStartEvent)]
    assert setup.event_parent_id == start.event_parent_id == crawl.event_id
    if auto_install:
        [install] = installs
        assert install.event_parent_id == setup.event_id
    else:
        assert not installs
    parent = installs[0] if auto_install else setup
    requests = [event for event in history if isinstance(event, BinaryRequestEvent)]
    assert any(event.name == "wget" for event in requests)
    assert all(event.event_parent_id == parent.event_id and event.auto_install is auto_install for event in requests)
    hooks = [event for event in history if isinstance(event, ProcessEvent)]
    assert hooks and history.index(parent) < history.index(requests[0]) < history.index(start) < history.index(hooks[0])
    assert any(path.read_bytes().startswith(b"<title>ArchiveBox</title>") for path in (output_dir / "wget").rglob("*.html"))
